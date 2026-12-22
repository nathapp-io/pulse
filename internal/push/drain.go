package push

import (
	"context"
	"time"
)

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
