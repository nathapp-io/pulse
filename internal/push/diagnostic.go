package push

import (
	"context"
	"errors"
)

// Fixed reason classes for a delivery failure. Together with an HTTP status code
// they are the only text a failure ever carries: the response body, the request
// payload, the bearer token and the endpoint URL stay out of errors and logs.
const (
	classTransport = "transport failure"
	classCancelled = "request cancelled"
	classTimeout   = "request timed out"
	classEncode    = "encode batch"
	classRequest   = "build request"
)

// Bounded Report.Reason values. A shutdown report carries one of these and
// nothing else: never an error's text, a response body, a URL or a credential.
const (
	reasonQueueEmpty = "queue empty"
	reasonDeadline   = "deadline expired"
	reasonViewer4xx  = "viewer returned 4xx"
	reasonViewer5xx  = "viewer returned 5xx"
	reasonTransport  = "transport failure"
	reasonCancelled  = "request cancelled"
)

// pushError is a delivery failure whose text is bounded and redacted: a fixed
// reason class or the HTTP status code. The cause stays reachable for errors.Is
// and errors.As, but it is never rendered - a *url.Error, for one, spells out
// the endpoint URL and the whole transport failure.
type pushError struct {
	class string
	// status is the viewer's HTTP status when it answered, zero otherwise.
	status int
	cause  error
}

func (e *pushError) Error() string { return "push: " + e.class }

func (e *pushError) Unwrap() error { return e.cause }

// drainReason maps what ended a drain to one of the bounded Report reasons. A
// deadline is "deadline expired" and the caller's own cancellation is "request
// cancelled", whatever the last delivery did; anything else is classified from
// the failure itself.
func drainReason(cause error) string {
	switch {
	case errors.Is(cause, context.DeadlineExceeded):
		return reasonDeadline
	case errors.Is(cause, context.Canceled):
		return reasonCancelled
	default:
		return boundedReason(cause)
	}
}

// boundedReason classifies a delivery failure into the bounded Report set. It
// reports the status family rather than the exact code, and it never renders
// the failure: a credential in the response body or the endpoint URL cannot
// reach a report.
func boundedReason(err error) string {
	var pe *pushError
	if !errors.As(err, &pe) {
		return reasonTransport
	}
	switch {
	case pe.status >= 400 && pe.status <= 499:
		return reasonViewer4xx
	case pe.status >= 500 && pe.status <= 599:
		return reasonViewer5xx
	case pe.class == classCancelled:
		return reasonCancelled
	default:
		// A timeout of the viewer's own making, an encode failure or a transport
		// failure: the viewer never acknowledged the batch.
		return reasonTransport
	}
}

// transportClass maps a failed request to a fixed reason class, so a cancelled
// or timed-out push is still distinguishable without the error text.
func transportClass(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return classCancelled
	case timedOut(err):
		return classTimeout
	default:
		return classTransport
	}
}

// timedOut reports whether a transport failure was a deadline, whether from the
// request context or from the HTTP client's own timeout.
func timedOut(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var timeout interface{ Timeout() bool }
	return errors.As(err, &timeout) && timeout.Timeout()
}

// logPushFailed reports one failed request at warn level with only bounded
// fields: the same reason class the error carries and how many entries the
// client still holds. Nothing from the viewer's response, the payload, the
// token or the URL is logged.
func (c *Client) logPushFailed(err error) {
	c.cfg.Logger.Warn("push failed", "reason", err.Error(), "retained", c.Queued())
}
