package push

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// AC-10: whatever ends a drain, the reason is one of the bounded classes and
// never carries the token, the endpoint URL or the viewer's response body.
func TestDrainReportReasonIsAlwaysABoundedClass(t *testing.T) {
	// The viewer's body deliberately carries a credential, and the client's URL
	// a host: none of it may appear in a report.
	const leakyBody = "boom bearer secret-token at http://viewer.internal/api/v1/ingest"

	cases := []struct {
		name   string
		status int
		queued int
		// drive runs one drain against a client that talks to srv.
		drive func(t *testing.T, c *Client) Report
	}{
		{
			name: "accepted by the viewer",
			drive: func(t *testing.T, c *Client) Report {
				c.Enqueue(testResult("api", time.Now().UTC()))
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				return c.Drain(ctx)
			},
		},
		{
			name: "nothing queued",
			drive: func(t *testing.T, c *Client) Report {
				return c.Drain(context.Background())
			},
		},
		{
			name:   "viewer rejects with 5xx",
			status: http.StatusInternalServerError,
			queued: 1,
			drive: func(t *testing.T, c *Client) Report {
				c.Enqueue(testResult("api", time.Now().UTC()))
				ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
				defer cancel()
				return c.Drain(ctx)
			},
		},
		{
			name:   "viewer rejects with 4xx",
			status: http.StatusBadRequest,
			queued: 1,
			drive: func(t *testing.T, c *Client) Report {
				c.Enqueue(testResult("api", time.Now().UTC()))
				ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
				defer cancel()
				return c.Drain(ctx)
			},
		},
		{
			name:   "deadline already expired",
			queued: 1,
			drive: func(t *testing.T, c *Client) Report {
				c.Enqueue(testResult("api", time.Now().UTC()))
				ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
				defer cancel()
				return c.Drain(ctx)
			},
		},
		{
			name:   "cancelled by the caller",
			queued: 1,
			drive: func(t *testing.T, c *Client) Report {
				c.Enqueue(testResult("api", time.Now().UTC()))
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return c.Drain(ctx)
			},
		},
	}

	bounded := []string{
		"queue empty",
		"deadline expired",
		"viewer returned 4xx",
		"viewer returned 5xx",
		"transport failure",
		"request cancelled",
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			answer := tc.status
			if answer == 0 {
				answer = http.StatusInternalServerError
			}
			v := &scriptedViewer{answer: func(n int, w http.ResponseWriter) bool {
				if tc.status == 0 {
					return true
				}
				return rejectAlways(answer, leakyBody)(n, w)
			}}
			srv := httptest.NewServer(v.handler())
			defer srv.Close()

			const token = "secret-token"
			c := newClient(t, srv.URL+"/api/v1/ingest", &fakeObserver{}, func(cfg *Config) {
				cfg.Token = token
				cfg.MinBackoff = 10 * time.Millisecond
				cfg.MaxBackoff = 20 * time.Millisecond
			})
			rep := tc.drive(t, c)

			known := false
			for _, want := range bounded {
				if rep.Reason == want {
					known = true
				}
			}
			if !known {
				t.Fatalf("Reason = %q, want one of %v", rep.Reason, bounded)
			}
			for _, leak := range []string{token, "secret", "boom", "viewer.internal", srv.URL, "http", "ingest", "Post"} {
				if strings.Contains(rep.Reason, leak) {
					t.Fatalf("Reason = %q leaks %q", rep.Reason, leak)
				}
			}
			if rep.Incomplete != (rep.Remaining > 0) {
				t.Fatalf("Incomplete = %v with Remaining = %d", rep.Incomplete, rep.Remaining)
			}
			if rep.Remaining != tc.queued {
				t.Fatalf("Remaining = %d, want %d", rep.Remaining, tc.queued)
			}
			if rep.Reason == "queue empty" && rep.Incomplete {
				t.Fatalf("an empty queue must not report Incomplete: %+v", rep)
			}
		})
	}

	// The cancelled caller gets the cancellation class, not a delivery class.
	t.Run("cancelled class", func(t *testing.T) {
		v := &scriptedViewer{}
		srv := httptest.NewServer(v.handler())
		defer srv.Close()
		c := newClient(t, srv.URL, &fakeObserver{}, nil)
		c.Enqueue(testResult("api", time.Now().UTC()))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if rep := c.Drain(ctx); rep.Reason != "request cancelled" {
			t.Fatalf("Reason = %q, want %q", rep.Reason, "request cancelled")
		}
	})
}

// AC-11: Timeout reports the effective per-request timeout, so a caller can
// derive the shutdown budget without repeating New's defaults.
func TestTimeoutReportsTheEffectiveRequestTimeout(t *testing.T) {
	defaulted := newClient(t, "http://127.0.0.1:1", nil, func(cfg *Config) { cfg.Timeout = 0 })
	if got := defaulted.Timeout(); got != 5*time.Second {
		t.Fatalf("Timeout() = %s on a client built with a zero timeout, want 5s", got)
	}
	if got := defaulted.hc.Timeout; got != defaulted.Timeout() {
		t.Fatalf("http client timeout = %s, Timeout() = %s: they must be the same value", got, defaulted.Timeout())
	}

	explicit := newClient(t, "http://127.0.0.1:1", nil, func(cfg *Config) { cfg.Timeout = 750 * time.Millisecond })
	if got := explicit.Timeout(); got != 750*time.Millisecond {
		t.Fatalf("Timeout() = %s on a client built with an explicit timeout, want 750ms", got)
	}
}

// AC-10: a delivery failure is classified into the bounded Report set - the
// status family or a fixed class - and never renders the status text, the
// response body, the endpoint URL or the token.
func TestBoundedReasonClassifiesDeliveryFailures(t *testing.T) {
	const (
		token     = "secret-token"
		leakyBody = "boom bearer " + token + " at http://viewer.internal/api/v1/ingest"
	)
	cases := []struct {
		name    string
		status  int
		deadEnd bool
		cancel  bool
		slow    bool
		want    string
	}{
		{name: "4xx", status: http.StatusNotFound, want: "viewer returned 4xx"},
		{name: "5xx", status: http.StatusServiceUnavailable, want: "viewer returned 5xx"},
		{name: "no viewer", deadEnd: true, want: "transport failure"},
		{name: "caller cancelled", cancel: true, want: "request cancelled"},
		{name: "viewer too slow", slow: true, want: "transport failure"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var target string
			if tc.deadEnd {
				dead := &scriptedViewer{}
				closed := httptest.NewServer(dead.handler())
				target = closed.URL + "/api/v1/ingest"
				closed.Close()
			} else {
				answer := rejectAlways(tc.status, leakyBody)
				if tc.slow {
					answer = func(_ int, w http.ResponseWriter) bool {
						time.Sleep(300 * time.Millisecond)
						w.WriteHeader(http.StatusNoContent)
						return false
					}
				}
				v := &scriptedViewer{answer: answer}
				srv := httptest.NewServer(v.handler())
				defer srv.Close()
				target = srv.URL + "/api/v1/ingest"
			}

			c := newClient(t, target, &fakeObserver{}, func(cfg *Config) {
				cfg.Token = token
				if tc.slow {
					cfg.Timeout = 40 * time.Millisecond
				}
			})
			c.Enqueue(testResult("api", time.Now().UTC()))

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if tc.cancel {
				ctx, cancel = context.WithCancel(context.Background())
				cancel()
			}
			err := c.flush(ctx)
			if err == nil {
				t.Fatal("flush succeeded, want a delivery failure")
			}

			reason := boundedReason(err)
			if reason != tc.want {
				t.Fatalf("boundedReason = %q, want %q (from %q)", reason, tc.want, err.Error())
			}
			for _, leak := range []string{token, "secret", "boom", "viewer.internal", "http", "ingest", "Not Found", "Service Unavailable", "127.0.0.1"} {
				if strings.Contains(reason, leak) {
					t.Fatalf("boundedReason = %q leaks %q", reason, leak)
				}
			}
		})
	}
}
