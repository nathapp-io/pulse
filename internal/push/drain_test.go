package push

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"pulse/internal/model"
)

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
