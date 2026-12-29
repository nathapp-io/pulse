package push

import (
	"time"
	"unicode/utf8"

	"pulse/internal/model"
)

// discardInvalid removes every snapshotted entry that fails
// model.Result.Validate() and returns the snapshot entries still worth sending,
// in order.
//
// Removal and counting happen in the same critical section that inspects queue
// membership, so an entry the overflow loop in Enqueue already evicted is absent
// and is never counted twice. A duplicate (target, at) inside the snapshot or a
// delivery error is never classified here: neither makes a single result
// unstorable, so neither is a reason to count an entry invalid.
func (c *Client) discardInvalid(snapshot []entry) []entry {
	invalid := make(map[uint64]string)
	for _, e := range snapshot {
		if err := e.r.Validate(); err != nil {
			invalid[e.seq] = err.Error()
		}
	}
	if len(invalid) == 0 {
		return snapshot
	}

	c.mu.Lock()
	kept := c.queue[:0]
	var discarded []entry
	for _, e := range c.queue {
		if _, bad := invalid[e.seq]; bad {
			discarded = append(discarded, e)
			continue
		}
		kept = append(kept, e)
	}
	c.queue = kept
	queued := len(c.queue)
	c.mu.Unlock()

	// Report outside the lock: observers touch Prometheus, the log is a blocking
	// sink, and an observer that re-enters the client must not deadlock.
	for _, e := range discarded {
		c.logDiscarded(e.r, invalid[e.seq])
		c.obs.PushInvalid()
	}
	if len(discarded) > 0 {
		c.obs.PushQueued(queued)
	}

	sendable := make([]entry, 0, len(snapshot))
	for _, e := range snapshot {
		if _, bad := invalid[e.seq]; bad {
			continue
		}
		sendable = append(sendable, e)
	}
	return sendable
}

// maxLoggedTargetBytes bounds the target name written to the log: a target comes
// from configuration and can be arbitrarily long.
const maxLoggedTargetBytes = 128

// logDiscarded reports one discarded result with only the fields that are safe
// and bounded: the target and its instant. The bearer token, the serialized
// payload, the queue contents and any response body are never logged.
func (c *Client) logDiscarded(r model.Result, reason string) {
	c.cfg.Logger.Warn("discarding unstorable result",
		"target", truncate(r.Target, maxLoggedTargetBytes),
		"at", r.At.UTC().Format(time.RFC3339Nano),
		"reason", reason,
	)
}

// truncate bounds s to at most n bytes without splitting a UTF-8 rune.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := n
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
