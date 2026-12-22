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
