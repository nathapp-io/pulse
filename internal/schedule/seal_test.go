package schedule

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"pulse/internal/probe"
)

// AC-3: Seal cancels the current worker set's context without waiting for the
// workers to return.
func TestSealCancelsWorkerContextWithoutWaiting(t *testing.T) {
	release := newGate()
	defer release.open()

	entered := make(chan context.Context, 1)
	finished := make(chan struct{})
	p := &stubProber{name: "a", fn: func(ctx context.Context, _ int) probe.Result {
		entered <- ctx
		release.wait()
		close(finished)
		return probe.Result{Target: "a", At: time.Now(), OK: true}
	}}

	r := New(1)
	sink := &sink{}
	if err := r.Start(context.Background(),
		[]Target{{Name: "a", Prober: p, Interval: time.Millisecond}}, sink.handle); err != nil {
		t.Fatalf("Start: %v", err)
	}

	var workerCtx context.Context
	select {
	case workerCtx = <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not enter its probe")
	}

	sealed := make(chan struct{})
	go func() {
		r.Seal()
		close(sealed)
	}()
	select {
	case <-sealed:
	case <-time.After(2 * time.Second):
		t.Fatal("Seal blocked while a worker was still inside Probe")
	}

	if err := workerCtx.Err(); !errors.Is(err, context.Canceled) {
		t.Errorf("worker context after Seal: got %v, want context.Canceled", err)
	}
	select {
	case <-finished:
		t.Error("Seal waited for the worker to return")
	default:
	}

	// The join still completes once the blocked worker is let go.
	release.open()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if !r.Wait(ctx) {
		t.Error("Wait did not complete after the worker was released")
	}
}

// AC-4: Wait returns true when every worker returns before ctx ends.
func TestWaitReturnsTrueWhenWorkersReturn(t *testing.T) {
	sink := &sink{}
	var targets []Target
	for _, name := range []string{"a", "b"} {
		targets = append(targets, Target{
			Name:     name,
			Prober:   &stubProber{name: name},
			Interval: time.Millisecond,
		})
	}

	r := New(4)
	if err := r.Start(context.Background(), targets, sink.handle); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, "one result per target", func() bool { return sink.len() >= len(targets) })

	r.Seal()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if !r.Wait(ctx) {
		t.Fatal("Wait(ctx) = false, want true: every worker had returned before ctx ended")
	}
}

// AC-5: when a worker is blocked in Probe and ctx ends first, Wait returns false
// without waiting for that worker.
func TestWaitReturnsFalseWhenContextEndsFirst(t *testing.T) {
	release := newGate()
	defer release.open()

	entered := make(chan struct{}, 1)
	finished := make(chan struct{})
	p := &stubProber{name: "a", fn: func(_ context.Context, _ int) probe.Result {
		select {
		case entered <- struct{}{}:
		default:
		}
		release.wait()
		close(finished)
		return probe.Result{Target: "a", At: time.Now(), OK: true}
	}}

	r := New(1)
	sink := &sink{}
	if err := r.Start(context.Background(),
		[]Target{{Name: "a", Prober: p, Interval: time.Millisecond}}, sink.handle); err != nil {
		t.Fatalf("Start: %v", err)
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not enter its probe")
	}

	r.Seal()

	verdict := make(chan bool, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		verdict <- r.Wait(ctx)
	}()
	select {
	case ok := <-verdict:
		if ok {
			t.Fatal("Wait(ctx) = true while a worker was still blocked in Probe, want false")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Wait(ctx) did not return when ctx ended before the worker")
	}
	select {
	case <-finished:
		t.Fatal("Wait waited for the blocked worker instead of honouring ctx")
	default:
	}
}

// AC-6: a probe that returns after its worker's context was cancelled does not
// reach the handler.
func TestCancelledProbeResultIsNotDelivered(t *testing.T) {
	release := newGate()
	defer release.open()

	entered := make(chan struct{}, 1)
	returned := make(chan probe.Result, 1)
	p := &stubProber{name: "a", fn: func(_ context.Context, call int) probe.Result {
		if call == 1 {
			select {
			case entered <- struct{}{}:
			default:
			}
			release.wait()
			res := probe.Result{Target: "a", At: time.Now(), OK: true}
			returned <- res
			return res
		}
		return probe.Result{Target: "a", At: time.Now(), OK: true}
	}}

	r := New(1)
	sink := &sink{}
	if err := r.Start(context.Background(),
		[]Target{{Name: "a", Prober: p, Interval: time.Millisecond}}, sink.handle); err != nil {
		t.Fatalf("Start: %v", err)
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not enter its probe")
	}

	r.Seal()
	release.open()

	select {
	case res := <-returned:
		if !res.OK {
			t.Fatal("test bug: the released probe must return a successful result")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the probe did not return after being released")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if !r.Wait(ctx) {
		t.Fatal("Wait(ctx) = false, want true once the probe returned")
	}
	if got := sink.len(); got != 0 {
		t.Errorf("handler received %d result(s) from a cancelled worker, want 0", got)
	}
}

// AC-7: Start racing with Wait on a sealed runner returns ErrSealed and the run
// completes without a sync.WaitGroup race (run with -race).
func TestStartConcurrentWithWaitOnSealedRunner(t *testing.T) {
	const (
		starters = 8
		rounds   = 20
	)

	for round := 0; round < rounds; round++ {
		release := newGate()
		entered := make(chan struct{}, 1)
		running := &stubProber{name: "a", fn: func(_ context.Context, _ int) probe.Result {
			select {
			case entered <- struct{}{}:
			default:
			}
			release.wait()
			return probe.Result{Target: "a", At: time.Now(), OK: true}
		}}

		r := New(2)
		sink := &sink{}
		if err := r.Start(context.Background(),
			[]Target{{Name: "a", Prober: running, Interval: time.Millisecond}}, sink.handle); err != nil {
			t.Fatalf("round %d: Start: %v", round, err)
		}
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatalf("round %d: worker did not enter its probe", round)
		}

		r.Seal()

		var (
			waiters  sync.WaitGroup
			verdicts = make(chan bool, 1)
		)
		waiters.Add(starters)
		startErrs := make(chan error, starters)
		for i := 0; i < starters; i++ {
			go func() {
				defer waiters.Done()
				startErrs <- r.Start(context.Background(),
					[]Target{{Name: "b", Prober: &stubProber{name: "b"}, Interval: time.Millisecond}},
					sink.handle)
			}()
		}
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			verdicts <- r.Wait(ctx)
		}()

		release.open()
		waiters.Wait()
		close(startErrs)

		for err := range startErrs {
			if !errors.Is(err, ErrSealed) {
				t.Fatalf("round %d: concurrent Start: got %v, want ErrSealed", round, err)
			}
		}
		if ok := <-verdicts; !ok {
			t.Fatalf("round %d: Wait(ctx) = false, want true", round)
		}
	}
}
