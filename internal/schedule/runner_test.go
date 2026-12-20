package schedule

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"pulse/internal/probe"
)

// stubProber is a Target.Prober whose behaviour and call count a test controls.
type stubProber struct {
	name string

	mu    sync.Mutex
	calls int
	fn    func(ctx context.Context, call int) probe.Result
}

func (s *stubProber) Probe(ctx context.Context) probe.Result {
	s.mu.Lock()
	s.calls++
	call := s.calls
	s.mu.Unlock()

	if s.fn != nil {
		return s.fn(ctx, call)
	}
	return probe.Result{Target: s.name, At: time.Now(), OK: true}
}

func (s *stubProber) Target() string { return s.name }

func (s *stubProber) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// sink is a Handler that records every result handed to it.
type sink struct {
	mu  sync.Mutex
	got []probe.Result
}

func (s *sink) handle(res probe.Result) {
	s.mu.Lock()
	s.got = append(s.got, res)
	s.mu.Unlock()
}

func (s *sink) len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.got)
}

func (s *sink) results() []probe.Result {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]probe.Result, len(s.got))
	copy(out, s.got)
	return out
}

// waitFor polls cond until it holds or the deadline passes.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// gate releases a blocked probe exactly once, whichever goroutine gets there first.
type gate struct {
	ch   chan struct{}
	once sync.Once
}

func newGate() *gate { return &gate{ch: make(chan struct{})} }

func (g *gate) open() { g.once.Do(func() { close(g.ch) }) }
func (g *gate) wait() { <-g.ch }

// AC-1: Start on an unsealed runner returns nil and launches one worker per
// target that hands results to the handler.
func TestStartLaunchesOneWorkerPerTarget(t *testing.T) {
	release := newGate()
	defer release.open()

	entered := make(chan string, 8)
	var probers []*stubProber
	var targets []Target
	for _, name := range []string{"a", "b", "c"} {
		name := name
		p := &stubProber{name: name}
		p.fn = func(_ context.Context, call int) probe.Result {
			if call == 1 {
				entered <- name
				release.wait()
			}
			return probe.Result{Target: name, At: time.Now(), OK: true}
		}
		probers = append(probers, p)
		targets = append(targets, Target{Name: name, Prober: p, Interval: time.Millisecond})
	}

	sink := &sink{}
	r := New(4)
	if err := r.Start(context.Background(), targets, sink.handle); err != nil {
		t.Fatalf("Start on an unsealed runner: %v", err)
	}
	defer r.Stop()

	for i := range targets {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d of %d targets started a worker", i, len(targets))
		}
	}

	// Every worker is parked in its first probe, so a target that had been given
	// two workers would show a second call.
	for _, p := range probers {
		if got := p.callCount(); got != 1 {
			t.Errorf("target %q ran %d probes, want 1 worker per target", p.name, got)
		}
	}

	release.open()
	waitFor(t, "a result for every target", func() bool { return sink.len() >= len(targets) })

	seen := map[string]bool{}
	for _, res := range sink.results() {
		seen[res.Target] = true
	}
	for _, target := range targets {
		if !seen[target.Name] {
			t.Errorf("handler never received a result for target %q", target.Name)
		}
	}
}

// AC-2: once Seal has been called, Start returns ErrSealed and starts no worker.
func TestStartAfterSealReturnsErrSealed(t *testing.T) {
	r := New(2)
	r.Seal()

	p := &stubProber{name: "a"}
	sink := &sink{}
	err := r.Start(context.Background(),
		[]Target{{Name: "a", Prober: p, Interval: time.Millisecond}}, sink.handle)
	if !errors.Is(err, ErrSealed) {
		t.Fatalf("Start after Seal: got %v, want ErrSealed", err)
	}

	// The interval is 1ms: a worker started anyway would have probed long ago.
	time.Sleep(50 * time.Millisecond)
	if got := p.callCount(); got != 0 {
		t.Errorf("sealed runner ran %d probe(s), want 0", got)
	}
	if got := sink.len(); got != 0 {
		t.Errorf("sealed runner delivered %d result(s), want 0", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if !r.Wait(ctx) {
		t.Error("Wait on a sealed runner with no workers did not complete")
	}
}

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

// AC-8: Stop cancels the running workers and returns only after every one of
// them has returned.
func TestStopCancelsAndWaitsForWorkers(t *testing.T) {
	const workers = 3

	entered := make(chan struct{}, workers)
	var returned atomic.Int32
	var targets []Target
	for _, name := range []string{"a", "b", "c"} {
		name := name
		targets = append(targets, Target{
			Name: name,
			Prober: &stubProber{name: name, fn: func(ctx context.Context, _ int) probe.Result {
				select {
				case entered <- struct{}{}:
				default:
				}
				<-ctx.Done()
				// A worker that is slow to notice the cancellation must still be
				// joined before Stop returns.
				time.Sleep(20 * time.Millisecond)
				returned.Add(1)
				return probe.Result{Target: name, At: time.Now(), OK: true}
			}},
			Interval: time.Millisecond,
		})
	}

	r := New(4)
	sink := &sink{}
	if err := r.Start(context.Background(), targets, sink.handle); err != nil {
		t.Fatalf("Start: %v", err)
	}
	for i := range targets {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d of %d workers started", i, len(targets))
		}
	}

	stopped := make(chan struct{})
	go func() {
		r.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return")
	}

	if got, want := returned.Load(), int32(len(targets)); got != want {
		t.Errorf("%d worker(s) had returned when Stop returned, want all %d joined", got, want)
	}
}

// Stop then Start again is how a reload is applied: the new target set runs and
// the previous one is gone.
func TestStopThenStartRunsTheNewTargetSet(t *testing.T) {
	r := New(2)
	first := &sink{}
	if err := r.Start(context.Background(),
		[]Target{{Name: "a", Prober: &stubProber{name: "a"}, Interval: time.Millisecond}},
		first.handle); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, "a result from the first target set", func() bool { return first.len() >= 1 })

	r.Stop()

	second := &sink{}
	if err := r.Start(context.Background(),
		[]Target{{Name: "b", Prober: &stubProber{name: "b"}, Interval: time.Millisecond}},
		second.handle); err != nil {
		t.Fatalf("Start after Stop: %v", err)
	}
	defer r.Stop()
	waitFor(t, "a result from the reloaded target set", func() bool { return second.len() >= 1 })

	before := first.len()
	time.Sleep(20 * time.Millisecond)
	if after := first.len(); after != before {
		t.Errorf("the previous target set still delivers after Stop: %d -> %d", before, after)
	}
}
