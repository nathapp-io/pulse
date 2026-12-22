package push

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"
)

// AC-6: overflow while a request is in flight evicts oldest-first and is counted
// exactly; after the request succeeds the survivors are the queue minus only the
// evicted entries and the entries that request acknowledged - including an
// independent entry whose model key equals an acknowledged one.
func TestOverflowDuringInFlightRequestKeepsExactSurvivors(t *testing.T) {
	reached := make(chan struct{})
	release := make(chan struct{})
	v := &scriptedViewer{gate: func(n int) {
		if n == 1 {
			close(reached)
			<-release
		}
	}}
	srv := httptest.NewServer(v.handler())
	defer srv.Close()

	obs := &fakeObserver{}
	c := newClient(t, srv.URL, obs, func(cfg *Config) {
		cfg.QueueSize = 4
		cfg.Timeout = 5 * time.Second
	})

	base := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", base))                    // seq 1
	c.Enqueue(testResult("api", base.Add(time.Second)))   // seq 2
	c.Enqueue(testResult("api", base.Add(2*time.Second))) // seq 3

	done := make(chan error, 1)
	go func() { done <- c.flush(context.Background()) }()

	<-reached // the request carrying seq 1..3 is in flight

	// Three more entries overflow a queue of 4: seq 1 and seq 2 go, oldest first.
	c.Enqueue(testResult("api", base.Add(time.Second)))   // seq 4: same key as seq 2
	c.Enqueue(testResult("api", base.Add(3*time.Second))) // seq 5
	c.Enqueue(testResult("api", base.Add(4*time.Second))) // seq 6

	if got := c.Dropped(); got != 2 {
		t.Fatalf("Dropped() = %d, want exactly 2 overflow evictions", got)
	}
	if got := obs.droppedCount(); got != 2 {
		t.Fatalf("observer dropped = %d, want exactly 2", got)
	}
	if got := c.Queued(); got != 4 {
		t.Fatalf("queued = %d, want 4", got)
	}
	// Oldest-first: the evicted entries are the two oldest, so the head of the
	// queue is the third snapshotted entry.
	if head := atsOf(snapshotQueue(c)); !head[0].Equal(base.Add(2 * time.Second)) {
		t.Fatalf("queue head = %v, want the third snapshotted entry: overflow must evict oldest first", head[0])
	}

	close(release)
	if err := <-done; err != nil {
		t.Fatalf("flush: %v", err)
	}

	got := atsOf(snapshotQueue(c))
	want := []time.Time{
		base.Add(time.Second), // seq 4, the survivor sharing seq 2's model key
		base.Add(3 * time.Second),
		base.Add(4 * time.Second),
	}
	if len(got) != len(want) {
		t.Fatalf("survivors = %v, want %v: only evicted and acknowledged entries may be gone", got, want)
	}
	for i := range want {
		if !got[i].Equal(want[i]) {
			t.Fatalf("survivors = %v, want %v in that order", got, want)
		}
	}
	if got := c.Queued(); got != 3 {
		t.Fatalf("queued = %d, want 3", got)
	}
	if got := obs.droppedCount(); got != 2 {
		t.Fatalf("observer dropped = %d, want 2: acknowledgement must not count a drop", got)
	}
	if got := obs.invalidCount(); got != 0 {
		t.Fatalf("invalid = %d, want 0", got)
	}
}
