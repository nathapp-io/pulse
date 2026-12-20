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

// pushError is a delivery failure whose text is bounded and redacted: a fixed
// reason class or the HTTP status code. The cause stays reachable for errors.Is
// and errors.As, but it is never rendered - a *url.Error, for one, spells out
// the endpoint URL and the whole transport failure.
type pushError struct {
	class string
	cause error
}

func (e *pushError) Error() string { return "push: " + e.class }

func (e *pushError) Unwrap() error { return e.cause }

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
