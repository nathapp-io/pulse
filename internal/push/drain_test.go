package push

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"pulse/internal/model"
)

// TestRunReturnsWithoutDrainingOnCancel replaces the pre-US-004
// TestShutdownFlushesQueuedResults: Run no longer owns a shutdown drain, so a
// cancelled run delivers nothing of its own and leaves the queue to the caller.
func TestRunReturnsWithoutDrainingOnCancel(t *testing.T) {
	v := &scriptedViewer{}
	srv := httptest.NewServer(v.handler())
	defer srv.Close()

	// Interval far longer than the test: only a drain could deliver anything.
	c := newClient(t, srv.URL, nil, func(cfg *Config) { cfg.Interval = time.Hour })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); c.Run(ctx) }()

	c.Enqueue(testResult("api", time.Now().UTC()))
	cancel()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
	if got := len(v.accepted()); got != 0 {
		t.Fatalf("batches after cancel = %d, want 0: Run must not drain, the caller owns the shutdown budget", got)
	}
	if got := c.Queued(); got != 1 {
		t.Fatalf("queued after cancel = %d, want 1: the entry is the drain's to deliver", got)
	}
}

// AC-7: cancelling the run while a request is in flight cancels that request,
// leaves its unacknowledged entries queued, and Run returns without performing
// any delivery of its own.
func TestRunLeavesInFlightEntriesQueuedWhenCancelled(t *testing.T) {
	reached := make(chan struct{})
	requestCancelled := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }

	var mu sync.Mutex
	requests, accepted := 0, 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		// Read the body first: only then does the server watch the connection, so
		// a client that cancels its request shows up as a cancelled request ctx.
		_, _ = io.Copy(io.Discard, req.Body)
		mu.Lock()
		requests++
		n := requests
		mu.Unlock()
		if n > 1 {
			mu.Lock()
			accepted++
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
			return
		}
		close(reached)
		select {
		case <-req.Context().Done():
			close(requestCancelled)
		case <-release:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()
	// Registered after srv.Close so a failed assertion unblocks the gated
	// handler before the server waits for it.
	defer releaseAll()

	obs := &fakeObserver{}
	c := newClient(t, srv.URL, obs, func(cfg *Config) { cfg.Interval = time.Hour })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); c.Run(ctx) }()

	c.Enqueue(testResult("api", time.Now().UTC()))
	c.FlushNow()
	<-reached // the request carrying the entry is in flight

	cancel()
	select {
	case <-requestCancelled:
	case <-time.After(10 * time.Second):
		t.Fatal("the in-flight request's context was not cancelled by the run context")
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after cancel")
	}

	if got := c.Queued(); got != 1 {
		t.Fatalf("queued = %d, want 1: an unacknowledged entry stays queued for the drain", got)
	}
	releaseAll()
	time.Sleep(150 * time.Millisecond)

	mu.Lock()
	gotRequests, gotAccepted := requests, accepted
	mu.Unlock()
	if gotRequests != 1 {
		t.Fatalf("requests = %d, want 1: Run must not issue a delivery of its own after cancel", gotRequests)
	}
	if gotAccepted != 0 {
		t.Fatalf("accepted batches = %d, want 0", gotAccepted)
	}
	if _, _, succeeded, _ := obs.snapshot(); succeeded != 0 {
		t.Fatalf("PushSucceeded = %d, want 0: nothing was acknowledged", succeeded)
	}
}

// AC-1: a drain with queued results the viewer accepts reports what it
// delivered and why it stopped; an empty queue is nothing to drain, and not even
// the inventory heartbeat a normal flush sends.
func TestDrainReportsDeliveredEntriesAndAnEmptyQueue(t *testing.T) {
	v := &scriptedViewer{}
	srv := httptest.NewServer(v.handler())
	defer srv.Close()

	c := newClient(t, srv.URL, &fakeObserver{}, nil)

	if rep := c.Drain(context.Background()); rep != (Report{Reason: "queue empty"}) {
		t.Fatalf("report = %+v, want the zero report with reason %q", rep, "queue empty")
	}
	if got := len(v.accepted()); got != 0 {
		t.Fatalf("requests on an empty queue = %d, want 0", got)
	}

	base := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", base))
	c.Enqueue(testResult("api", base.Add(time.Second)))
	c.Enqueue(testResult("api", base.Add(2*time.Second)))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rep := c.Drain(ctx)

	if rep.Delivered != 3 || rep.Remaining != 0 || rep.Incomplete || rep.Reason != "queue empty" {
		t.Fatalf("report = %+v, want Delivered 3, Remaining 0, Incomplete false, Reason %q", rep, "queue empty")
	}
	if got := v.deliveredResults(); got != 3 {
		t.Fatalf("delivered results = %d, want 3", got)
	}
	if got := c.Queued(); got != 0 {
		t.Fatalf("queued = %d, want 0", got)
	}
}

// AC-2: a transient failure followed by success before the deadline is retried
// with the configured backoff and the drain continues to an empty queue.
func TestDrainRetriesATransientFailureUntilTheQueueIsEmpty(t *testing.T) {
	var mu sync.Mutex
	var attempts []time.Time
	v := &scriptedViewer{answer: func(n int, w http.ResponseWriter) bool {
		mu.Lock()
		attempts = append(attempts, time.Now())
		mu.Unlock()
		if n == 1 {
			http.Error(w, "boom", http.StatusInternalServerError)
			return false
		}
		return true
	}}
	srv := httptest.NewServer(v.handler())
	defer srv.Close()

	const minBackoff = 20 * time.Millisecond
	obs := &fakeObserver{}
	c := newClient(t, srv.URL, obs, func(cfg *Config) {
		cfg.MinBackoff = minBackoff
		cfg.MaxBackoff = 40 * time.Millisecond
	})

	base := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", base))
	c.Enqueue(testResult("api", base.Add(time.Second)))
	c.Enqueue(testResult("api", base.Add(2*time.Second)))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rep := c.Drain(ctx)

	if rep.Incomplete || rep.Remaining != 0 || rep.Reason != "queue empty" || rep.Delivered != 3 {
		t.Fatalf("report = %+v, want Delivered 3, Remaining 0, Incomplete false, Reason %q", rep, "queue empty")
	}
	if got := v.deliveredResults(); got != 3 {
		t.Fatalf("delivered results = %d, want 3", got)
	}
	if _, _, _, failed := obs.snapshot(); failed < 1 {
		t.Fatalf("PushFailed = %d, want at least 1 failed attempt before the retry succeeded", failed)
	}
	mu.Lock()
	times := append([]time.Time(nil), attempts...)
	mu.Unlock()
	if len(times) < 2 {
		t.Fatalf("attempts = %d, want at least 2: the failed delivery must be retried", len(times))
	}
	if gap := times[1].Sub(times[0]); gap < minBackoff {
		t.Fatalf("retry gap = %s, want at least the configured minimum backoff %s", gap, minBackoff)
	}
}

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

// AC-8: an entry whose request is blocked and whose deadline expires stays
// queued and is excluded from Delivered; a later 2xx counts it exactly once.
func TestDrainExcludesUnacknowledgedEntryAndCountsAckOnce(t *testing.T) {
	blocked := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }

	v := &scriptedViewer{
		// Request 2 is the blocked drain attempt: it never accepts.
		answer: func(n int, w http.ResponseWriter) bool {
			if n == 2 {
				http.Error(w, "stalled", http.StatusInternalServerError)
				return false
			}
			return true
		},
		gate: func(n int) {
			if n == 2 {
				close(blocked)
				<-release
			}
		},
	}
	srv := httptest.NewServer(v.handler())
	defer srv.Close()
	defer releaseAll()

	obs := &fakeObserver{}
	c := newClient(t, srv.URL, obs, func(cfg *Config) {
		cfg.Interval = 20 * time.Millisecond
		cfg.Inventory = nil // no idle heartbeats: request numbers are only deliveries
	})

	// The normal push delivers one entry and goes quiescent.
	runCtx, cancelRun := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() { defer close(runDone); c.Run(runCtx) }()

	base := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", base))
	waitFor(t, "the normal push to deliver", func() bool { return v.deliveredResults() == 1 })
	waitFor(t, "the normal push to go quiescent", func() bool { return c.Queued() == 0 })
	cancelRun()
	<-runDone

	// Now the drain: the viewer blocks before answering and the deadline expires.
	c.Enqueue(testResult("api", base.Add(time.Second)))
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancelDrain()

	start := time.Now()
	rep := c.Drain(drainCtx)
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("drain returned after %s: the deadline must bound the blocked request", elapsed)
	}
	if !rep.Incomplete || rep.Remaining != 1 || rep.Delivered != 0 || rep.Reason != "deadline expired" {
		t.Fatalf("report = %+v, want Remaining 1, Delivered 0, Incomplete true, Reason %q", rep, "deadline expired")
	}
	if got := c.Queued(); got != 1 {
		t.Fatalf("queued = %d, want 1: the unacknowledged entry stays queued", got)
	}
	releaseAll()

	// A second drain with time left: the retained entry is acknowledged once.
	next, cancelNext := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelNext()
	rep = c.Drain(next)
	if rep.Delivered != 1 || rep.Remaining != 0 || rep.Incomplete || rep.Reason != "queue empty" {
		t.Fatalf("report = %+v, want Delivered 1, Remaining 0, Incomplete false, Reason %q", rep, "queue empty")
	}
	if got := v.deliveredResults(); got != 2 {
		t.Fatalf("results the viewer accepted = %d, want exactly 2: one per entry, counted once", got)
	}
	if got := c.Queued(); got != 0 {
		t.Fatalf("queued = %d, want 0", got)
	}
}

// AC-9: inside a drain an invalid entry is discarded once and a duplicate-key
// pair goes out in separate requests, exactly as during a normal push.
func TestDrainDiscardsInvalidAndSplitsDuplicateKeys(t *testing.T) {
	v := &scriptedViewer{}
	srv := httptest.NewServer(v.handler())
	defer srv.Close()

	obs := &fakeObserver{}
	c := newClient(t, srv.URL, obs, nil)

	at := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", at))                 // valid
	c.Enqueue(model.Result{At: at.Add(time.Second)}) // invalid: no target
	c.Enqueue(testResult("api", at.Add(2*time.Second)))
	c.Enqueue(model.Result{Target: "api", At: at.Add(2 * time.Second), State: "DOWN", ErrorClass: "timeout"})
	c.Enqueue(testResult("api", at.Add(3*time.Second)))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rep := c.Drain(ctx)

	if got := obs.invalidCount(); got != 1 {
		t.Fatalf("PushInvalid = %d, want exactly 1: the unstorable entry is discarded once", got)
	}
	batches := v.accepted()
	if len(batches) != 2 {
		t.Fatalf("requests = %d, want 2: the duplicate-key pair must travel in separate requests", len(batches))
	}
	assertNoRepeatedKey(t, batches)
	for i, b := range batches {
		for _, r := range b.Results {
			if err := r.Validate(); err != nil {
				t.Fatalf("request %d carried an unstorable result %+v: %v", i, r, err)
			}
		}
	}
	if got := v.deliveredResults(); got != 4 {
		t.Fatalf("delivered results = %d, want 4: the invalid entry is never sent", got)
	}
	if rep.Delivered != 4 || rep.Remaining != 0 || rep.Incomplete || rep.Reason != "queue empty" {
		t.Fatalf("report = %+v, want Delivered 4, Remaining 0, Incomplete false, Reason %q", rep, "queue empty")
	}
	if got := c.Queued(); got != 0 {
		t.Fatalf("queued = %d, want 0", got)
	}
}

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
