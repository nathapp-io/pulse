package push

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"pulse/internal/model"
)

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
