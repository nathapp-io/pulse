package push

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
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
