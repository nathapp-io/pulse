package main

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"pulse/internal/probe"
	"pulse/internal/schedule"
)

// AC-11: a reload paused at a barrier finishes before the definitive producer
// stop and join; no worker may start afterwards.
func TestShutdownBarrierPausedReloadOrdersProducerStopAfterReload(t *testing.T) {
	gate := &reloadGate{}
	if !gate.begin() {
		t.Fatal("a fresh gate must allow a reload")
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	entered := make(chan struct{})
	probeCancelled := make(chan struct{})
	var enterOnce, cancelOnce sync.Once
	runner := schedule.New(1)
	err := runner.Start(ctx, []schedule.Target{{
		Name: "a",
		Prober: proberFunc(func(c context.Context) probe.Result {
			enterOnce.Do(func() { close(entered) })
			<-c.Done()
			cancelOnce.Do(func() { close(probeCancelled) })
			return probe.Result{Target: "a", OK: true, At: time.Now()}
		}),
		Interval: time.Millisecond,
	}}, func(probe.Result) {})
	if err != nil {
		t.Fatalf("runner.Start: %v", err)
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("probe never reached the barrier")
	}

	srv, _ := startIdleServer(t)
	done := make(chan shutdownReport, 1)
	go func() {
		done <- shutdown(shutdownDeps{
			deadline:  time.Now().Add(3 * time.Second),
			cancelRun: cancel,
			runner:    runner,
			server:    srv,
			gate:      gate,
			logger:    quietLogger(),
		})
	}()
	waitFor(t, "shutdown to close the reload gate", func() bool {
		gate.mu.Lock()
		defer gate.mu.Unlock()
		return gate.closed
	})
	if gate.begin() {
		t.Fatal("no reload may begin once shutdown closed the gate")
	}
	select {
	case <-probeCancelled:
		t.Fatal("producers were stopped while the in-flight reload still held the gate")
	case <-done:
		t.Fatal("shutdown returned while the reload was still in flight")
	case <-time.After(100 * time.Millisecond):
	}

	gate.end()
	select {
	case report := <-done:
		if !report.Complete || report.Phase != "" || report.Queued != 0 {
			t.Fatalf("report = %+v, want a complete empty shutdown", report)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown did not finish after the reload completed")
	}
	select {
	case <-probeCancelled:
	case <-time.After(time.Second):
		t.Fatal("sealing the runner did not cancel the running producers")
	}
	if err := runner.Start(context.Background(), nil, func(probe.Result) {}); !errors.Is(err, schedule.ErrSealed) {
		t.Fatalf("a reload could start a worker after shutdown: %v", err)
	}
}

// AC-11: stuck reload and stuck producer barriers are released during cleanup
// while shutdown exits bounded with the right phase and a zero queue count.
func TestShutdownStuckReloadAndProducersExitBoundedWithEmptyQueue(t *testing.T) {
	t.Run("stuck reload", func(t *testing.T) {
		gate := &reloadGate{}
		if !gate.begin() {
			t.Fatal("a fresh gate must allow a reload")
		}
		t.Cleanup(gate.end)
		srv, _ := startIdleServer(t)
		start := time.Now()
		report := shutdown(shutdownDeps{
			deadline: start.Add(120 * time.Millisecond),
			runner:   schedule.New(1),
			server:   srv,
			gate:     gate,
			logger:   quietLogger(),
		})
		if report.Phase != "reload" || report.Complete || report.Queued != 0 || report.Reason != testReasonDeadline {
			t.Fatalf("report = %+v, want bounded reload report with queue 0", report)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("shutdown waited %v, want bounded by the 120ms deadline", elapsed)
		}
	})
	t.Run("stuck producers", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		var enterOnce, releaseOnce sync.Once
		t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
		runner := schedule.New(1)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		err := runner.Start(ctx, []schedule.Target{{
			Name: "a",
			Prober: proberFunc(func(context.Context) probe.Result {
				enterOnce.Do(func() { close(entered) })
				<-release
				return probe.Result{Target: "a", OK: true, At: time.Now()}
			}),
			Interval: time.Millisecond,
		}}, func(probe.Result) {})
		if err != nil {
			t.Fatalf("runner.Start: %v", err)
		}
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("probe never started")
		}
		srv, _ := startIdleServer(t)
		start := time.Now()
		report := shutdown(shutdownDeps{
			deadline: start.Add(120 * time.Millisecond),
			runner:   runner,
			server:   srv,
			gate:     &reloadGate{},
			logger:   quietLogger(),
		})
		if report.Phase != "producers" || report.Complete || report.Queued != 0 || report.Reason != testReasonDeadline {
			t.Fatalf("report = %+v, want bounded producers report with queue 0", report)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("shutdown waited %v, want bounded by the 120ms deadline", elapsed)
		}
	})
}
