// Package push ships probe results from a prober to the viewer.
//
// The queue is a bounded FIFO of results, so a viewer outage costs the oldest
// samples rather than unbounded memory. Delivery is at-least-once: a batch stays
// queued until the viewer accepts it, and the viewer's ingest is idempotent on
// (prober, target, at), so a retry stores nothing twice.
package push

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"net/url"
	"sync"
	"time"

	"pulse/internal/model"
)

// Observer receives queue and delivery counters. metrics.Metrics satisfies it.
type Observer interface {
	PushQueued(n int)
	// PushDropped counts one result evicted because the queue was full.
	PushDropped()
	// PushInvalid counts one result discarded because it was individually
	// unstorable: never a duplicate, a 4xx or a transport error.
	PushInvalid()
	PushSucceeded(t time.Time)
	PushFailed()
}

// Config is the client's static configuration.
type Config struct {
	// URL is the full ingest endpoint, e.g. https://pulse.example.com/api/v1/ingest.
	URL string
	// Token is the bearer token. Empty disables pushing (callers decide).
	Token string
	// Interval is the batch cadence. State changes flush immediately.
	Interval time.Duration
	// Timeout bounds one HTTP request.
	Timeout time.Duration
	// QueueSize bounds the number of pending results.
	QueueSize int
	// MinBackoff and MaxBackoff bound retry delay. Defaults 1s / 60s.
	MinBackoff time.Duration
	MaxBackoff time.Duration
	// MaxBatch caps results per request.
	MaxBatch int
	// InsecureSkipVerify disables TLS verification (self-signed viewers).
	InsecureSkipVerify bool

	ProberName    string
	ProberVersion string
	Labels        map[string]string
	// Inventory snapshots the accepted targets and config hash together.
	Inventory func() ([]model.TargetSpec, string)
	// Logger receives bounded, redacted diagnostics. Defaults to slog.Default().
	Logger *slog.Logger
}

type entry struct {
	seq uint64
	r   model.Result
}

// Client queues results and pushes them.
type Client struct {
	cfg Config
	obs Observer
	hc  *http.Client

	mu      sync.Mutex
	queue   []entry
	nextSeq uint64
	dropped uint64

	notify chan struct{}

	// Only delivery takes inventory snapshots, and the caller serializes it: the
	// run loop and Drain never overlap, so neither needs a lock here.
	lastInventoryRevision int64
	windowSupport         bool

	// now is injectable for tests.
	now func() time.Time
}

// New validates the configuration and builds a client.
func New(cfg Config, obs Observer) (*Client, error) {
	if cfg.URL == "" {
		return nil, errors.New("viewer URL is required")
	}
	parsed, err := url.Parse(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("viewer URL: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("viewer URL must be http or https, got %q", parsed.Scheme)
	}
	if cfg.Token == "" {
		return nil, errors.New("viewer token is empty")
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 10 * time.Second
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 10000
	}
	if cfg.MinBackoff <= 0 {
		cfg.MinBackoff = time.Second
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 60 * time.Second
	}
	if cfg.MaxBatch <= 0 {
		cfg.MaxBatch = 500
	}
	if obs == nil {
		obs = nopObserver{}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	if cfg.InsecureSkipVerify {
		transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // opt-in for self-signed viewers
	}

	return &Client{
		cfg:    cfg,
		obs:    obs,
		hc:     &http.Client{Timeout: cfg.Timeout, Transport: transport},
		notify: make(chan struct{}, 1),
		now:    time.Now,
	}, nil
}

// Enqueue adds a result, dropping the oldest when the queue is full: the newest
// samples are what the UI shows as current, so they are the ones worth keeping.
func (c *Client) Enqueue(r model.Result) {
	c.mu.Lock()
	c.nextSeq++
	c.queue = append(c.queue, entry{seq: c.nextSeq, r: r})
	droppedNow := 0
	for len(c.queue) > c.cfg.QueueSize {
		c.queue = c.queue[1:]
		c.dropped++
		droppedNow++
	}
	queued := len(c.queue)
	c.mu.Unlock()

	// Report outside the lock: observers touch Prometheus, not our state.
	for i := 0; i < droppedNow; i++ {
		c.obs.PushDropped()
	}
	c.obs.PushQueued(queued)
}

// Dropped reports how many results were discarded because the queue was full.
func (c *Client) Dropped() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dropped
}

// Queued reports the current queue depth.
func (c *Client) Queued() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.queue)
}

// FlushNow asks the run loop to push as soon as possible. Safe to call from any
// goroutine; coalesces bursts (a reload or a flap storm) into one early flush.
func (c *Client) FlushNow() {
	select {
	case c.notify <- struct{}{}:
	default:
	}
}

// Run pushes on the configured cadence until ctx is cancelled, then stops the
// loop and returns once any in-flight request has been acknowledged or
// cancelled by ctx. It never drains: the caller owns the shutdown budget and
// calls Drain.
func (c *Client) Run(ctx context.Context) {
	timer := time.NewTimer(c.cfg.Interval)
	defer timer.Stop()

	backoff := time.Duration(0)

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.notify:
		case <-timer.C:
		}

		// ctx and the notify channel can be ready at once: a cancelled run must
		// not start another delivery of its own.
		if ctx.Err() != nil {
			return
		}

		err := c.flush(ctx)
		if err != nil {
			if ctx.Err() != nil {
				// The request was cancelled by the run context. Whatever it did
				// not acknowledge is still queued for the caller's drain.
				return
			}
			backoff = nextBackoff(backoff, c.cfg.MinBackoff, c.cfg.MaxBackoff)
			resetTimer(timer, backoff)
			continue
		}

		backoff = 0
		if c.Queued() > 0 {
			// A backlog larger than MaxBatch drains immediately instead of one
			// batch per interval.
			resetTimer(timer, 0)
			continue
		}
		resetTimer(timer, c.cfg.Interval)
	}
}

func resetTimer(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	t.Reset(d)
}

// Timeout reports the effective per-request timeout this client was built with,
// so a caller can derive the shutdown budget without repeating New's defaults.
func (c *Client) Timeout() time.Duration {
	return c.cfg.Timeout
}

// Report is the outcome of a shutdown drain.
type Report struct {
	Delivered  int    // entries acknowledged by a 2xx response during this drain
	Remaining  int    // Client.Queued() at the instant the drain stopped
	Incomplete bool   // true when the queue was not emptied
	Reason     string // bounded class, never a raw error, body, URL or credential
}

// Drain delivers queued results and reports exactly what was left. It loops
// while entries remain, sending one batch attempt per iteration, and retries
// every delivery failure with the configured backoff progression while time
// remains. One deadline governs every attempt, wait and request group: the
// caller's ctx deadline is never extended after a request, a retry or a batch,
// and no request is issued once it has passed.
func (c *Client) Drain(ctx context.Context) Report {
	report := Report{}
	backoff := time.Duration(0)

	for {
		if c.Queued() == 0 {
			report.Remaining = 0
			report.Incomplete = false
			report.Reason = reasonQueueEmpty
			return report
		}
		if err := ctx.Err(); err != nil {
			return c.stopDrain(report, err)
		}

		delivered, err := c.flushAttempt(ctx)
		report.Delivered += delivered
		if err == nil {
			// A split batch or a capped one can leave a backlog behind: drain it
			// instead of backing off.
			backoff = 0
			continue
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			// The deadline expired (or the caller cancelled) while the request
			// was in flight; its unacknowledged entries stay queued.
			return c.stopDrain(report, ctxErr)
		}

		backoff = nextBackoff(backoff, c.cfg.MinBackoff, c.cfg.MaxBackoff)
		if !waitForRetry(ctx, backoff) {
			return c.stopDrain(report, ctx.Err())
		}
	}
}

// waitForRetry waits out a backoff delay, reporting false as soon as ctx ends
// so no sleep outlives the deadline.
func waitForRetry(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// stopDrain fills in the report for a drain that ended with entries still
// queued: Remaining is the queue depth at that instant and Reason is the
// bounded class of what ended the drain.
func (c *Client) stopDrain(report Report, cause error) Report {
	report.Remaining = c.Queued()
	if report.Remaining == 0 {
		report.Incomplete = false
		report.Reason = reasonQueueEmpty
		return report
	}
	report.Incomplete = true
	report.Reason = drainReason(cause)
	return report
}

// flush sends one batch attempt and reports only its error. See flushAttempt.
func (c *Client) flush(ctx context.Context) error {
	_, err := c.flushAttempt(ctx)
	return err
}

// flushAttempt sends at most MaxBatch queued results, one request per group of
// entries that share no (target, at) key, and acknowledges each group only
// after its own request succeeds. A failure leaves that group and the unsent
// tail queued for the next attempt. Individually unstorable entries are
// discarded first. It returns how many entries the viewer acknowledged with a
// 2xx response during this attempt.
func (c *Client) flushAttempt(ctx context.Context) (int, error) {
	acked := 0
	c.mu.Lock()
	n := len(c.queue)
	if n > c.cfg.MaxBatch {
		n = c.cfg.MaxBatch
	}
	if n == 0 && c.cfg.Inventory == nil {
		c.mu.Unlock()
		return acked, nil
	}
	snapshot := make([]entry, n)
	copy(snapshot, c.queue[:n])
	c.mu.Unlock()

	groups := splitBatch(c.discardInvalid(snapshot))

	var targets []model.TargetSpec
	var configHash string
	if c.cfg.Inventory != nil {
		targets, configHash = c.cfg.Inventory()
	}
	if len(groups) == 0 {
		if targets == nil {
			return acked, nil
		}
		// The inventory-only heartbeat: a declaration with no results.
		groups = [][]entry{nil}
	}

	for _, group := range groups {
		if err := c.post(ctx, c.payloadFor(group, targets, configHash)); err != nil {
			c.obs.PushFailed()
			c.logPushFailed(err)
			return acked, err
		}
		// Acknowledge exactly what this request carried. Entries added while it
		// was in flight, and entries of later groups, are kept in order.
		if len(group) > 0 {
			acked += c.ack(seqsOf(group))
			c.obs.PushQueued(c.Queued())
		}
		c.obs.PushSucceeded(c.now())
	}
	return acked, nil
}

// splitBatch cuts the snapshot into consecutive request groups in queue order,
// starting a new group at the entry whose model.Result.Key() already appears in
// the current group. Entries are never dropped, coalesced or reordered.
func splitBatch(snapshot []entry) [][]entry {
	if len(snapshot) == 0 {
		return nil
	}
	groups := [][]entry{{}}
	seen := make(map[model.ResultKey]struct{}, len(snapshot))
	for _, e := range snapshot {
		key := e.r.Key()
		if _, dup := seen[key]; dup {
			groups = append(groups, []entry{})
			seen = make(map[model.ResultKey]struct{}, 1)
		}
		seen[key] = struct{}{}
		last := len(groups) - 1
		groups[last] = append(groups[last], e)
	}
	return groups
}

// ack removes exactly the given sequence numbers from the queue, preserving the
// order of the remaining entries, and returns how many were still present.
// Entries sharing a model key are independent identities.
func (c *Client) ack(seqs []uint64) int {
	if len(seqs) == 0 {
		return 0
	}
	acknowledged := make(map[uint64]struct{}, len(seqs))
	for _, seq := range seqs {
		acknowledged[seq] = struct{}{}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	kept := c.queue[:0]
	removed := 0
	for _, e := range c.queue {
		if _, ok := acknowledged[e.seq]; ok {
			removed++
			continue
		}
		kept = append(kept, e)
	}
	c.queue = kept
	return removed
}

// seqsOf lists the queue identities a request group carries.
func seqsOf(group []entry) []uint64 {
	seqs := make([]uint64, 0, len(group))
	for _, e := range group {
		seqs = append(seqs, e.seq)
	}
	return seqs
}

// payloadFor builds the wire batch for one request group. The inventory
// declaration, when present, is stamped with a fresh revision: every request is
// its own declaration. The declaration is not the queued measurements, so after
// a reload a fresh target list can travel with hours-old samples. Wall time
// orders snapshots across restarts; the floor handles clock steps and repeated
// timestamps while this sender is running.
func (c *Client) payloadFor(group []entry, targets []model.TargetSpec, configHash string) model.Batch {
	payload := model.Batch{
		Prober: model.ProberInfo{
			Name:    c.cfg.ProberName,
			Version: c.cfg.ProberVersion,
			Labels:  c.cfg.Labels,
		},
		ConfigHash: configHash,
		Targets:    targets,
		Results:    make([]model.Result, 0, len(group)),
	}
	if targets != nil {
		revision := c.now().UnixNano()
		if revision <= c.lastInventoryRevision {
			revision = c.lastInventoryRevision + 1
		}
		payload.InventoryRevision = revision
		c.lastInventoryRevision = revision
	}
	for _, e := range group {
		payload.Results = append(payload.Results, e.r)
	}
	return payload
}

func (c *Client) post(ctx context.Context, batch model.Batch) error {
	if !c.windowSupport && batch.Targets != nil {
		targets := make([]model.TargetSpec, len(batch.Targets))
		copy(targets, batch.Targets)
		for i := range targets {
			targets[i].MaintenanceWindows = nil
		}
		batch.Targets = targets
	}
	body, err := json.Marshal(batch)
	if err != nil {
		return &pushError{class: classEncode, cause: err}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.URL, bytes.NewReader(body))
	if err != nil {
		return &pushError{class: classRequest, cause: err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
	req.Header.Set("User-Agent", "pulse-prober/"+c.cfg.ProberVersion)

	resp, err := c.hc.Do(req)
	if err != nil {
		return &pushError{class: transportClass(err), cause: err}
	}
	defer func() { _ = resp.Body.Close() }()
	// Drain a bounded prefix and discard it: the body is untrusted, unbounded and
	// may carry credentials, so it never reaches an error, a log line or a wait.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		if resp.StatusCode == http.StatusBadRequest {
			c.windowSupport = false
		}
		return &pushError{class: fmt.Sprintf("viewer returned %d", resp.StatusCode), status: resp.StatusCode}
	}
	c.windowSupport = resp.Header.Get(model.InventoryFeatureHeader) == model.WindowFeature
	return nil
}

// nextBackoff doubles the delay up to max, then adds up to 20% jitter so a fleet
// of probers does not retry in lockstep.
func nextBackoff(current, min, max time.Duration) time.Duration {
	next := current * 2
	if next < min {
		next = min
	}
	if next > max {
		next = max
	}
	if next <= 0 {
		return min
	}
	return next + time.Duration(rand.Int63n(int64(next)/5+1))
}

type nopObserver struct{}

func (nopObserver) PushQueued(int)          {}
func (nopObserver) PushDropped()            {}
func (nopObserver) PushInvalid()            {}
func (nopObserver) PushSucceeded(time.Time) {}
func (nopObserver) PushFailed()             {}
