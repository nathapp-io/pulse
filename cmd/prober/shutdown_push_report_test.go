package main

import (
	"bytes"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"pulse/internal/probe"
)

// AC-5: an unfinished Run outcome cannot be raced by a second delivery, even
// when entries are enqueued while waiting.
func TestShutdownPushReportsNormalPushDeadlineWithoutDrain(t *testing.T) {
	p, requests := testPusher(t, time.Second, 1)
	cancelled := make(chan struct{})
	var once sync.Once
	done := make(chan shutdownReport, 1)
	start := time.Now()
	go func() {
		done <- shutdown(shutdownDeps{deadline: start.Add(120 * time.Millisecond), pusher: p,
			pushDone: make(chan struct{}), logger: quietLogger(),
			cancelRun: func() { once.Do(func() { close(cancelled) }) }})
	}()
	awaitSignal(t, cancelled)
	queueResult(p, "during-wait")
	rep := awaitShutdown(t, done)
	if rep.Phase != "normal-push" || rep.Complete || rep.Reason != testReasonDeadline || rep.Queued != 2 {
		t.Fatalf("report=%+v, want normal-push deadline with exact queue 2", rep)
	}
	if requests.Load() != 0 || time.Since(start) > time.Second {
		t.Fatalf("requests=%d elapsed=%v, want bounded wait and no drain", requests.Load(), time.Since(start))
	}
}

// AC-6: ready pushDone does not grant a new budget. An empty queue needs no
// drain even at an expired deadline.
func TestShutdownPushSkipsDrainWhenDeadlineAlreadyExpired(t *testing.T) {
	for _, n := range []int{0, 2} {
		t.Run(string(rune('0'+n)), func(t *testing.T) {
			p, requests := testPusher(t, time.Second, n)
			rep := shutdown(shutdownDeps{deadline: time.Now().Add(-time.Second), pusher: p,
				pushDone: closedPushDone(), logger: quietLogger()})
			if rep.Queued != n || rep.Complete != (n == 0) || requests.Load() != 0 {
				t.Fatalf("report=%+v requests=%d, want exact queue and no drain", rep, requests.Load())
			}
			if n > 0 && (rep.Phase != "drain" || rep.Reason != testReasonDeadline) {
				t.Fatalf("report=%+v, want incomplete drain deadline", rep)
			}
		})
	}
}

// AC-7: a persistent viewer rejection makes Drain return its bounded reason
// and Remaining. Raw response content must not escape through shutdown.
func TestShutdownPushMapsIncompleteDrainReport(t *testing.T) {
	var attempts atomic.Int32
	p := transportPusher(t, func(*http.Request) (*http.Response, error) {
		attempts.Add(1)
		return &http.Response{StatusCode: http.StatusForbidden, Header: make(http.Header),
			Body: http.NoBody}, nil
	}, time.Hour)
	queueResult(p, "one")
	queueResult(p, "two")
	rep := shutdown(shutdownDeps{deadline: time.Now().Add(80 * time.Millisecond), pusher: p,
		pushDone: closedPushDone(), logger: quietLogger()})
	if rep.Phase != "drain" || rep.Complete || rep.Reason != "deadline expired" || rep.Queued != 2 || rep.Queued != p.Queued() {
		t.Fatalf("report=%+v, want incomplete Drain report with Remaining=2", rep)
	}
	if attempts.Load() < 2 {
		t.Fatalf("attempts=%d, Drain retry path was not exercised", attempts.Load())
	}
}

// AC-8 (D-1): success requires both the drained queue AND the metrics stop.
func TestShutdownPushCompleteRequiresDrainedQueueAndMetricsStop(t *testing.T) {
	for _, blocked := range []bool{false, true} {
		name := "metrics-stopped"
		if blocked {
			name = "metrics-blocked"
		}
		t.Run(name, func(t *testing.T) {
			p, requests := testPusher(t, time.Second, 2)
			server, _ := startIdleServer(t)
			if blocked {
				server = newBlockedServer(t).srv
			}
			rep := shutdown(shutdownDeps{deadline: time.Now().Add(150 * time.Millisecond), pusher: p,
				pushDone: closedPushDone(), server: server, logger: quietLogger()})
			if rep.Queued != 0 || p.Queued() != 0 || requests.Load() != 1 {
				t.Fatalf("report=%+v requests=%d queue=%d, want queue drained before metrics stop", rep, requests.Load(), p.Queued())
			}
			if blocked {
				if rep.Complete || rep.Phase != "metrics-server" || rep.Reason != testReasonDeadline {
					t.Fatalf("report=%+v, want metrics-server deadline even with zero queued", rep)
				}
			} else if !rep.Complete || rep.Phase != "" || rep.Reason != "" {
				t.Fatalf("report=%+v, want complete with empty blocked phase", rep)
			}
		})
	}
}

// AC-9: only enqueued entries count, not callbacks. A joined callback leaves
// exactly one entry at drain expiry; an unfinished callback prevents drain and
// contributes nothing to the queue count.
func TestShutdownPushReportsOnlyEnqueuedResultsNotCallbacks(t *testing.T) {
	for _, finish := range []bool{false, true} {
		name := "unfinished"
		if finish {
			name = "joined-before-drain"
		}
		t.Run(name, func(t *testing.T) {
			p := transportPusher(t, func(r *http.Request) (*http.Response, error) {
				<-r.Context().Done()
				return nil, r.Context().Err()
			}, time.Hour)
			queueResult(p, "already-queued")
			entered, release := make(chan struct{}), make(chan struct{})
			var once, releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			runner := startCallbackRunner(t, func(probe.Result) {
				once.Do(func() { close(entered) })
				<-release // deliberately has not enqueued another result
			})
			defer unblock()
			awaitSignal(t, entered)
			if finish {
				unblock()
			}
			rep := shutdown(shutdownDeps{deadline: time.Now().Add(80 * time.Millisecond), pusher: p,
				pushDone: closedPushDone(), runner: runner, logger: quietLogger()})
			phase := "producers"
			if finish {
				phase = "drain"
			}
			if rep.Complete || rep.Phase != phase || rep.Queued != 1 || rep.Queued != p.Queued() {
				t.Fatalf("report=%+v, want phase=%s with only 1 actually queued", rep, phase)
			}
		})
	}
}

// AC-10: cancellation reaches the active request, logging is bounded, and
// shutdown does not attempt anything else (including metrics shutdown).
func TestShutdownPushDrainDeadlineCancelsLogsAndReturnsWithoutFurtherWork(t *testing.T) {
	var requests atomic.Int32
	cancelled := make(chan struct{})
	p := transportPusher(t, func(r *http.Request) (*http.Response, error) {
		requests.Add(1)
		<-r.Context().Done()
		close(cancelled)
		return nil, r.Context().Err()
	}, time.Hour)
	queueResult(p, "one")
	server, url := startIdleServer(t)
	var buf bytes.Buffer
	start := time.Now()
	rep := shutdown(shutdownDeps{deadline: start.Add(100 * time.Millisecond), pusher: p,
		pushDone: closedPushDone(), server: server, logger: slog.New(slog.NewTextHandler(&buf, nil))})
	if rep.Phase != "drain" || rep.Complete || rep.Queued != 1 || rep.Reason != testReasonDeadline {
		t.Fatalf("report=%+v, want incomplete drain", rep)
	}
	awaitSignal(t, cancelled)
	if requests.Load() != 1 || time.Since(start) > time.Second {
		t.Fatalf("requests=%d elapsed=%v, want one cancelled attempt and bounded return", requests.Load(), time.Since(start))
	}
	logged := strings.TrimSpace(buf.String())
	if strings.Count(logged, "\n") != 0 {
		t.Fatalf("multiple log records: %s", logged)
	}
	for _, want := range []string{"level=WARN", "phase=drain", "reason=\"deadline expired\"", "queued=1"} {
		if !strings.Contains(logged, want) {
			t.Fatalf("log %q missing %q", logged, want)
		}
	}
	if strings.Contains(logged, testToken) || strings.Contains(logged, "http://") {
		t.Fatalf("unsafe log: %s", logged)
	}
	client := &http.Client{Timeout: time.Second}
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("metrics stop attempted after incomplete drain: %v", err)
	}
	_ = resp.Body.Close()
}
