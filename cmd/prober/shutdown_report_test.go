package main

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"pulse/internal/probe"
	"pulse/internal/push"
	"pulse/internal/schedule"
)

// AC-7: a metrics server still shutting down at the deadline reports the
// metrics-server phase, incomplete, with the exact queue count.
func TestShutdownReportsMetricsServerPhaseWhenStopExceedsDeadline(t *testing.T) {
	b := newBlockedServer(t)
	pusher, requests := testPusher(t, 2*time.Second, 2)
	start := time.Now()
	report := shutdown(shutdownDeps{
		deadline: start.Add(200 * time.Millisecond),
		pusher:   pusher,
		pushDone: closedPushDone(),
		runner:   schedule.New(1),
		server:   b.srv,
		gate:     &reloadGate{},
		logger:   quietLogger(),
	})
	elapsed := time.Since(start)
	if report.Phase != "metrics-server" || report.Complete {
		t.Fatalf("report = %+v, want an incomplete metrics-server report", report)
	}
	if report.Queued != 0 || report.Reason != testReasonDeadline {
		t.Fatalf("report = %+v, want drained queue 0 and the bounded deadline reason", report)
	}
	if elapsed < 150*time.Millisecond || elapsed > time.Second {
		t.Fatalf("shutdown took %v, want bounded by the 200ms deadline", elapsed)
	}
	if requests.Load() != 1 {
		t.Fatalf("viewer received %d requests, want one drain before metrics stop", requests.Load())
	}
	b.unblock()
}

// AC-8: the metrics server gets the one absolute deadline, not a fresh five
// second timeout, even after the reload phase consumed part of the budget.
func TestMetricsServerStopUsesTheAbsoluteDeadline(t *testing.T) {
	b := newBlockedServer(t)
	gate := &reloadGate{}
	if !gate.begin() {
		t.Fatal("a fresh gate must allow a reload")
	}
	t.Cleanup(gate.end)
	start := time.Now()
	go func() {
		time.Sleep(250 * time.Millisecond)
		gate.end()
	}()
	report := shutdown(shutdownDeps{
		deadline: start.Add(500 * time.Millisecond),
		runner:   schedule.New(1),
		server:   b.srv,
		gate:     gate,
		logger:   quietLogger(),
	})
	elapsed := time.Since(start)
	if report.Phase != "metrics-server" || report.Complete {
		t.Fatalf("report = %+v, want the blocked metrics-server phase", report)
	}
	if elapsed < 450*time.Millisecond || elapsed > time.Second {
		t.Fatalf("shutdown took %v, want the original 500ms deadline rather than a fresh 5s timeout", elapsed)
	}
	b.unblock()
}

// AC-9: without a push client shutdown still runs under the five-second budget,
// performs no push work and reports complete with queue count zero.
func TestShutdownWithoutPusherCompletesWithinFiveSecondBudget(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	probed := make(chan struct{}, 1)
	runner := schedule.New(1)
	err := runner.Start(ctx, []schedule.Target{{
		Name: "a",
		Prober: proberFunc(func(context.Context) probe.Result {
			select {
			case probed <- struct{}{}:
			default:
			}
			return probe.Result{Target: "a", OK: true, At: time.Now()}
		}),
		Interval: time.Millisecond,
	}}, func(probe.Result) {})
	if err != nil {
		t.Fatalf("runner.Start: %v", err)
	}
	select {
	case <-probed:
	case <-time.After(2 * time.Second):
		t.Fatal("worker never probed")
	}

	srv, url := startIdleServer(t)
	start := time.Now()
	report := shutdown(shutdownDeps{
		deadline:  time.Now().Add(shutdownBudget(nil)),
		cancelRun: cancel,
		runner:    runner,
		server:    srv,
		gate:      &reloadGate{},
		logger:    quietLogger(),
	})
	if report.Complete != true || report.Phase != "" || report.Reason != "" || report.Queued != 0 {
		t.Fatalf("report = %+v, want complete with phase, reason and queue empty", report)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("shutdown took %v, want well inside the 5s budget", elapsed)
	}
	client := &http.Client{Timeout: 500 * time.Millisecond}
	if resp, err := client.Get(url); err == nil {
		_ = resp.Body.Close()
		t.Fatal("metrics server still serving after shutdown")
	}
}

// AC-10: an expired phase logs exactly one record carrying the phase, the
// bounded reason and the exact queue count, and shutdown returns immediately.
func TestShutdownLogsOneBoundedRecordWhenBlocked(t *testing.T) {
	gate := &reloadGate{}
	if !gate.begin() {
		t.Fatal("a fresh gate must allow a reload")
	}
	t.Cleanup(gate.end)
	pusher, _ := testPusher(t, 2*time.Second, 2)
	srv, _ := startIdleServer(t)
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	start := time.Now()
	report := shutdown(shutdownDeps{
		deadline: start.Add(120 * time.Millisecond),
		pusher:   pusher,
		runner:   schedule.New(1),
		server:   srv,
		gate:     gate,
		logger:   logger,
	})
	if report.Phase != "reload" || report.Complete {
		t.Fatalf("report = %+v, want the blocked reload phase", report)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("shutdown waited %v after reporting", elapsed)
	}
	logged := strings.TrimSpace(buf.String())
	if lines := strings.Count(logged, "\n") + 1; logged == "" || lines != 1 {
		t.Fatalf("logged %d record(s), want exactly 1:\n%s", lines, logged)
	}
	for _, want := range []string{"level=WARN", "phase=reload", testReasonDeadline, "queued=2"} {
		if !strings.Contains(logged, want) {
			t.Fatalf("log record %q missing %q", logged, want)
		}
	}
	if strings.Contains(logged, testToken) || strings.Contains(logged, "http://") {
		t.Fatalf("log record leaked unbounded data: %s", logged)
	}
}

// AC-6: a producer join that outlives the deadline reports the producers phase
// with the exact queue count at that instant.
func TestShutdownReportsProducersPhaseWhenJoinBlocksPastDeadline(t *testing.T) {
	for _, tc := range []struct {
		name      string
		queued    int
		wantCount int
	}{
		{"with queued results", 3, 3},
		{"without a push client", -1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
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

			var pusher *push.Client
			var requests *atomic.Int32
			if tc.queued >= 0 {
				pusher, requests = testPusher(t, 2*time.Second, tc.queued)
			}
			srv, url := startIdleServer(t)
			start := time.Now()
			report := shutdown(shutdownDeps{
				deadline: start.Add(150 * time.Millisecond),
				pusher:   pusher,
				runner:   runner,
				server:   srv,
				gate:     &reloadGate{},
				logger:   quietLogger(),
			})
			elapsed := time.Since(start)
			if report.Phase != "producers" || report.Complete {
				t.Fatalf("report = %+v, want an incomplete producers report", report)
			}
			if report.Reason != testReasonDeadline {
				t.Fatalf("Reason = %q, want %q", report.Reason, testReasonDeadline)
			}
			if report.Queued != tc.wantCount {
				t.Fatalf("Queued = %d, want %d at the deadline", report.Queued, tc.wantCount)
			}
			if elapsed < 100*time.Millisecond || elapsed > time.Second {
				t.Fatalf("shutdown blocked for %v, want bounded by the 150ms deadline", elapsed)
			}
			client := &http.Client{Timeout: time.Second}
			resp, err := client.Get(url)
			if err != nil {
				t.Fatalf("metrics server was stopped after a producer-timeout report: %v", err)
			}
			_ = resp.Body.Close()
			if requests != nil && requests.Load() != 0 {
				t.Fatalf("viewer received %d request(s), want no drain", requests.Load())
			}
		})
	}
}
