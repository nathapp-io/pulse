package push

import (
	"context"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"pulse/internal/model"
)

// snapshotQueue copies the queue as a flush would see it. Taking it in the test
// lets a test order an overflowing Enqueue against the classification
// deterministically instead of hoping for a scheduling accident.
func snapshotQueue(c *Client) []entry {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]entry(nil), c.queue...)
}

// AC-5: when the overflow loop in Enqueue evicts an entry a snapshot would have
// classified as invalid, only the overflow counts it.
func TestOverflowEvictingSnapshottedInvalidEntryCountsOnlyDropped(t *testing.T) {
	obs := &fakeObserver{}
	c := newClient(t, "http://127.0.0.1:1", obs, func(cfg *Config) { cfg.QueueSize = 1 })

	c.Enqueue(model.Result{Target: "api"}) // invalid: no instant
	snapshot := snapshotQueue(c)

	base := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", base)) // overflow: evicts the invalid entry

	if got := obs.droppedCount(); got != 1 {
		t.Fatalf("dropped = %d, want 1 for the overflow eviction", got)
	}

	kept := c.discardInvalid(snapshot)
	if len(kept) != 0 {
		t.Fatalf("kept = %d snapshot entries, want 0: the only snapshotted entry was invalid", len(kept))
	}
	if got := obs.invalidCount(); got != 0 {
		t.Fatalf("invalid = %d, want 0: the overflow loop already removed that entry", got)
	}
	if got := c.Queued(); got != 1 {
		t.Fatalf("queued = %d, want the 1 valid result to survive", got)
	}
	if got := c.Dropped(); got != 1 {
		t.Fatalf("Dropped() = %d, want 1", got)
	}
}

// AC-6: when invalid removal wins, the entry is counted invalid and never
// dropped, and a later overflow is counted only for the entry it evicts.
func TestInvalidDiscardWinningFirstIsNotCountedDropped(t *testing.T) {
	obs := &fakeObserver{}
	c := newClient(t, "http://127.0.0.1:1", obs, func(cfg *Config) { cfg.QueueSize = 1 })

	c.Enqueue(model.Result{Target: "api"}) // invalid: no instant
	snapshot := snapshotQueue(c)

	if kept := c.discardInvalid(snapshot); len(kept) != 0 {
		t.Fatalf("kept = %d snapshot entries, want 0", len(kept))
	}
	if got := obs.invalidCount(); got != 1 {
		t.Fatalf("invalid = %d, want 1", got)
	}
	if got := obs.droppedCount(); got != 0 {
		t.Fatalf("dropped = %d, want 0: the invalid removal happened before any overflow", got)
	}
	if got := c.Queued(); got != 0 {
		t.Fatalf("queued = %d, want 0 after the invalid entry was removed", got)
	}

	base := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", base))
	c.Enqueue(testResult("api", base.Add(time.Second))) // evicts the previously queued valid result

	if got := obs.droppedCount(); got != 1 {
		t.Fatalf("dropped = %d, want 1 for the later eviction only", got)
	}
	if got := obs.invalidCount(); got != 1 {
		t.Fatalf("invalid = %d, want 1", got)
	}
}

// AC-7: with overflow and invalid classification racing over the same entries,
// every enqueued entry is accounted for exactly once.
func TestConcurrentOverflowAndInvalidDiscardCountEachEntryOnce(t *testing.T) {
	rec := &recorder{failFor: 1 << 30} // the viewer never accepts, so nothing is acknowledged
	srv := httptest.NewServer(rec.handler())
	defer srv.Close()

	obs := &fakeObserver{}
	const queueSize = 4
	c := newClient(t, srv.URL, obs, func(cfg *Config) {
		cfg.QueueSize = queueSize
		cfg.Interval = 2 * time.Millisecond
		cfg.MinBackoff = 2 * time.Millisecond
		cfg.MaxBackoff = 5 * time.Millisecond
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); c.Run(ctx) }()

	// Producers pace themselves so flushes keep interleaving with the enqueues:
	// overflow and invalid classification really do run against each other.
	const (
		producers = 6
		rounds    = 6
		perRound  = 20
	)
	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				for i := 0; i < perRound; i++ {
					n := p*perRound + i
					if i%3 == 0 {
						c.Enqueue(model.Result{At: time.Now().UTC()}) // invalid: no target
						continue
					}
					c.Enqueue(testResult("api", time.Unix(0, int64(r*producers*perRound+n))))
				}
				// Leave an invalid entry at the tail of each round, so the flushes
				// that run during the pause have one to classify.
				c.Enqueue(model.Result{At: time.Now().UTC()})
				time.Sleep(2 * time.Millisecond)
			}
		}(p)
	}
	wg.Wait()

	// The last enqueue is invalid, so the final flush classifies at least one
	// entry: the test cannot pass by never running the discard path.
	c.Enqueue(model.Result{At: time.Now().UTC()})
	cancel()
	<-done

	total := producers*rounds*(perRound+1) + 1
	_, dropped, _, _ := obs.snapshot()
	invalid := obs.invalidCount()
	queued := c.Queued()

	if invalid == 0 {
		t.Fatal("no entry was classified invalid: the discard path never ran")
	}
	if sum := dropped + invalid + queued; sum != total {
		t.Fatalf("dropped(%d) + invalid(%d) + queued(%d) = %d, want exactly %d enqueued: an entry was counted twice or lost",
			dropped, invalid, queued, sum, total)
	}
	if got := c.Dropped(); got != uint64(dropped) {
		t.Fatalf("Dropped() = %d, want %d to match the observer", got, dropped)
	}
	if got := obs.peakQueued(); got == 0 || got > queueSize {
		t.Fatalf("peak reported queue depth = %d, want it observed and bounded by the queue size %d", got, queueSize)
	}
}

// reentrantObserver calls back into the client from every hook. Running a hook
// while Client.mu is held would deadlock.
type reentrantObserver struct {
	mu      sync.Mutex
	client  *Client
	calls   int
	invalid int
}

func (o *reentrantObserver) reenter() {
	_ = o.client.Queued()
	_ = o.client.Dropped()
	o.client.FlushNow()
	o.mu.Lock()
	o.calls++
	o.mu.Unlock()
}

func (o *reentrantObserver) PushQueued(int)          { o.reenter() }
func (o *reentrantObserver) PushDropped()            { o.reenter() }
func (o *reentrantObserver) PushSucceeded(time.Time) { o.reenter() }
func (o *reentrantObserver) PushFailed()             { o.reenter() }

func (o *reentrantObserver) PushInvalid() {
	o.reenter()
	o.mu.Lock()
	o.invalid++
	o.mu.Unlock()
}

func (o *reentrantObserver) counts() (calls, invalid int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.calls, o.invalid
}

// AC-8: the observer calls for a removal happen after Client.mu is released, so
// an observer that re-enters the client cannot deadlock.
func TestObserverIsCalledOutsideTheQueueLock(t *testing.T) {
	rec := &recorder{}
	srv := httptest.NewServer(rec.handler())
	defer srv.Close()

	obs := &reentrantObserver{}
	c := newClient(t, srv.URL, obs, func(cfg *Config) { cfg.QueueSize = 2 })
	obs.client = c

	base := time.Now().UTC().Truncate(time.Second)
	done := make(chan error, 1)
	go func() {
		c.Enqueue(testResult("api", base))
		c.Enqueue(model.Result{Target: "api"})              // invalid: no instant
		c.Enqueue(testResult("api", base.Add(time.Second))) // overflow: evicts the first
		done <- c.flush(context.Background())
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("flush: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("an observer hook blocked: Client.mu was held while calling the observer")
	}

	calls, invalid := obs.counts()
	if invalid != 1 {
		t.Fatalf("invalid = %d, want 1: the discard hook must have run", invalid)
	}
	if calls == 0 {
		t.Fatal("the observer was never called")
	}
}
