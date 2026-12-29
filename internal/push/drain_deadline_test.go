package push

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"pulse/internal/model"
)

// rejectAlways answers every request with the given status and body.
func rejectAlways(status int, body string) func(int, http.ResponseWriter) bool {
	return func(_ int, w http.ResponseWriter) bool {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
		return false
	}
}

// AC-3: when every attempt keeps failing, the drain returns only at the
// deadline, with the exact queue depth at that instant and the deadline class.
func TestDrainReportsDeadlineExpiryAndRemainingQueue(t *testing.T) {
	v := &scriptedViewer{answer: rejectAlways(http.StatusInternalServerError, "boom")}
	srv := httptest.NewServer(v.handler())
	defer srv.Close()

	obs := &fakeObserver{}
	c := newClient(t, srv.URL, obs, func(cfg *Config) {
		cfg.MinBackoff = 10 * time.Millisecond
		cfg.MaxBackoff = 20 * time.Millisecond
	})

	base := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", base))
	c.Enqueue(model.Result{Target: "api", At: base.Add(time.Second), State: "DOWN"})

	const budget = 150 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()

	start := time.Now()
	rep := c.Drain(ctx)
	elapsed := time.Since(start)

	if !rep.Incomplete {
		t.Fatalf("Incomplete = false, want true: the queue was never emptied")
	}
	if rep.Reason != "deadline expired" {
		t.Fatalf("Reason = %q, want %q", rep.Reason, "deadline expired")
	}
	if rep.Delivered != 0 {
		t.Fatalf("Delivered = %d, want 0: no attempt was ever acknowledged", rep.Delivered)
	}
	if rep.Remaining != c.Queued() {
		t.Fatalf("Remaining = %d but Queued() = %d: Remaining must be the depth at the instant the drain stopped", rep.Remaining, c.Queued())
	}
	if rep.Remaining != 2 {
		t.Fatalf("Remaining = %d, want 2: every entry is still queued", rep.Remaining)
	}
	if elapsed < budget-10*time.Millisecond {
		t.Fatalf("drain returned after %s, want it to keep retrying until the %s deadline", elapsed, budget)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("drain returned %s after the deadline: it slept past it", elapsed-budget)
	}
	attempts := v.attempts()
	if attempts < 2 {
		t.Fatalf("attempts = %d, want at least 2: a failing attempt must be retried while time remains", attempts)
	}
	if _, _, _, failed := obs.snapshot(); failed < 2 {
		t.Fatalf("PushFailed = %d, want at least 2", failed)
	}

	// No request may be issued once the deadline has passed.
	time.Sleep(150 * time.Millisecond)
	if got := v.attempts(); got != attempts {
		t.Fatalf("attempts after the drain returned = %d, want %d: no request may follow an expired deadline", got, attempts)
	}
}

// AC-4: a backoff wait is cut short by the deadline: the drain returns at the
// deadline instead of sleeping past it, and issues no further request.
func TestDrainDoesNotSleepPastTheDeadlineDuringBackoff(t *testing.T) {
	v := &scriptedViewer{answer: rejectAlways(http.StatusInternalServerError, "boom")}
	srv := httptest.NewServer(v.handler())
	defer srv.Close()

	c := newClient(t, srv.URL, nil, func(cfg *Config) {
		// A backoff far longer than the deadline: only a ctx-aware wait can
		// return in time.
		cfg.MinBackoff = 10 * time.Second
		cfg.MaxBackoff = 10 * time.Second
	})
	c.Enqueue(testResult("api", time.Now().UTC()))

	const budget = 120 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()

	start := time.Now()
	rep := c.Drain(ctx)
	elapsed := time.Since(start)

	if elapsed > time.Second {
		t.Fatalf("drain returned after %s: a backoff wait outlived the %s deadline", elapsed, budget)
	}
	if elapsed < budget-10*time.Millisecond {
		t.Fatalf("drain returned after %s, before the %s deadline: only the deadline may end a failing drain", elapsed, budget)
	}
	if !rep.Incomplete || rep.Reason != "deadline expired" || rep.Remaining != 1 || rep.Delivered != 0 {
		t.Fatalf("report = %+v, want Remaining 1, Delivered 0, Incomplete true, Reason %q", rep, "deadline expired")
	}
	if got := v.attempts(); got != 1 {
		t.Fatalf("attempts = %d, want 1: the backoff wait ended the drain, so no request followed it", got)
	}
	time.Sleep(150 * time.Millisecond)
	if got := v.attempts(); got != 1 {
		t.Fatalf("attempts = %d, want 1: no request may be issued after the deadline", got)
	}
}

// AC-5: an already expired context issues no request at all.
func TestDrainWithAnExpiredDeadlineIssuesNoRequest(t *testing.T) {
	v := &scriptedViewer{}
	srv := httptest.NewServer(v.handler())
	defer srv.Close()

	c := newClient(t, srv.URL, &fakeObserver{}, nil)
	base := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", base))
	c.Enqueue(testResult("api", base.Add(time.Second)))

	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	rep := c.Drain(ctx)

	if got := v.attempts(); got != 0 {
		t.Fatalf("requests = %d, want 0: an expired deadline must issue no request", got)
	}
	if !rep.Incomplete || rep.Reason != "deadline expired" || rep.Remaining != 2 || rep.Delivered != 0 {
		t.Fatalf("report = %+v, want Remaining 2, Delivered 0, Incomplete true, Reason %q", rep, "deadline expired")
	}
	if got := c.Queued(); got != 2 {
		t.Fatalf("queued = %d, want 2: the entries stay queued", got)
	}
}

// deadlineRecorder wraps the client's transport and records the deadline of
// every outgoing request context. A viewer never sees the client's deadline, so
// this is where an extension would show.
type deadlineRecorder struct {
	base      http.RoundTripper
	mu        sync.Mutex
	deadlines []time.Time
	missing   int
}

func (d *deadlineRecorder) RoundTrip(req *http.Request) (*http.Response, error) {
	deadline, ok := req.Context().Deadline()
	d.mu.Lock()
	if ok {
		d.deadlines = append(d.deadlines, deadline)
	} else {
		d.missing++
	}
	d.mu.Unlock()
	return d.base.RoundTrip(req)
}

func (d *deadlineRecorder) seen() (deadlines []time.Time, missing int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]time.Time(nil), d.deadlines...), d.missing
}

// AC-6: every request the drain issues carries the caller's original deadline.
// A split, a failed attempt and its retry must not extend it.
func TestDrainNeverExtendsTheDeadline(t *testing.T) {
	v := &scriptedViewer{answer: func(n int, w http.ResponseWriter) bool {
		if n == 2 {
			// The second split group fails once, forcing a retry.
			http.Error(w, "boom", http.StatusInternalServerError)
			return false
		}
		return true
	}}
	srv := httptest.NewServer(v.handler())
	defer srv.Close()

	c := newClient(t, srv.URL, nil, func(cfg *Config) {
		cfg.Timeout = 30 * time.Second
		cfg.MinBackoff = 5 * time.Millisecond
		cfg.MaxBackoff = 10 * time.Millisecond
	})
	recorder := &deadlineRecorder{base: c.hc.Transport}
	c.hc.Transport = recorder

	at := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", at))
	c.Enqueue(testResult("api", at.Add(time.Second)))
	c.Enqueue(model.Result{Target: "api", At: at.Add(time.Second), State: "DOWN", ErrorClass: "timeout"})
	c.Enqueue(testResult("api", at.Add(2*time.Second)))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	callerDeadline, ok := ctx.Deadline()
	if !ok {
		t.Fatal("the test context has no deadline")
	}
	rep := c.Drain(ctx)

	if rep.Incomplete || rep.Remaining != 0 || rep.Reason != "queue empty" || rep.Delivered != 4 {
		t.Fatalf("report = %+v, want Delivered 4, Remaining 0, Incomplete false, Reason %q", rep, "queue empty")
	}
	deadlines, missing := recorder.seen()
	if missing != 0 {
		t.Fatalf("%d requests carried no deadline, want every request bounded by the caller's", missing)
	}
	if len(deadlines) < 3 {
		t.Fatalf("requests = %d, want at least 3: a split, a failure and its retry", len(deadlines))
	}
	for i, d := range deadlines {
		if !d.Equal(callerDeadline) {
			t.Fatalf("request %d deadline = %s, want the caller's %s: the drain must never extend it", i, d, callerDeadline)
		}
	}
}
