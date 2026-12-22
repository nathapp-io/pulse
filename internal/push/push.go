// Package push ships probe results from a prober to the viewer.
//
// The queue is a bounded FIFO of results, so a viewer outage costs the oldest
// samples rather than unbounded memory. Delivery is at-least-once: a batch stays
// queued until the viewer accepts it, and the viewer's ingest is idempotent on
// (prober, target, at), so a retry stores nothing twice.
package push

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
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
