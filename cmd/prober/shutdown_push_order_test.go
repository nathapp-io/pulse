package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"pulse/internal/model"
	"pulse/internal/probe"
	"pulse/internal/push"
	"pulse/internal/schedule"
)

type shutdownTransport func(*http.Request) (*http.Response, error)

// Exercise the real HTTP client against a controlled local viewer.
func transportPusher(t *testing.T, transport shutdownTransport, interval time.Duration) *push.Client {
	t.Helper()
	viewer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Consume the request so net/http can detect disconnects and cancel
		// r.Context while a controlled viewer is stalled before responding.
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		resp, err := transport(r)
		if err != nil {
			return
		}
		defer func() { _ = resp.Body.Close() }()
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(viewer.Close)
	p, err := push.New(push.Config{
		URL: viewer.URL, Token: testToken, Timeout: 3 * time.Second,
		Interval: interval, QueueSize: 100, Logger: quietLogger(),
		MinBackoff: time.Millisecond, MaxBackoff: time.Millisecond,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func acceptedResponse() *http.Response {
	return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}
}

func queueResult(p *push.Client, name string) {
	p.Enqueue(model.Result{Target: name, At: time.Unix(1, 0).UTC(), OK: true})
}

func closedPushDone() <-chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}

func awaitSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("barrier was not reached")
	}
}

func awaitShutdown(t *testing.T, done <-chan shutdownReport) shutdownReport {
	t.Helper()
	select {
	case report := <-done:
		return report
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown did not return within its budget")
		return shutdownReport{}
	}
}

func gateClosed(g *reloadGate) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closed
}

// AC-1: cancellation precedes even the reload wait. Both notification and
// interval triggers remain harmless while the reload is still held.
func TestShutdownPushCancelsBeforeReloadWaitAndBlocksFlushes(t *testing.T) {
	var requests atomic.Int32
	p := transportPusher(t, func(*http.Request) (*http.Response, error) {
		requests.Add(1)
		return acceptedResponse(), nil
	}, time.Nanosecond)
	queueResult(p, "pending")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pushDone := make(chan struct{})
	// Park scheduling until cancellation, making the interval and FlushNow
	// triggers ready together with ctx.Done without allowing pre-shutdown I/O.
	go func() { <-ctx.Done(); p.FlushNow(); p.Run(ctx); close(pushDone) }()
	gate := &reloadGate{}
	gate.begin()
	defer gate.end()
	done := make(chan shutdownReport, 1)
	go func() {
		done <- shutdown(shutdownDeps{deadline: time.Now().Add(time.Second), pusher: p,
			pushDone: pushDone, cancelRun: cancel, gate: gate, logger: quietLogger()})
	}()
	waitFor(t, "closed gate", func() bool { return gateClosed(gate) })
	select {
	case <-ctx.Done():
	case <-time.After(100 * time.Millisecond):
		t.Fatal("normal push was not cancelled before waiting for reload")
	}
	p.FlushNow()
	awaitSignal(t, pushDone)
	if requests.Load() != 0 {
		t.Fatal("FlushNow issued a normal request after cancellation")
	}
	gate.end()
	if rep := awaitShutdown(t, done); !rep.Complete || requests.Load() != 1 {
		t.Fatalf("report=%+v requests=%d, want only the final drain", rep, requests.Load())
	}
}

func startCallbackRunner(t *testing.T, callback func(probe.Result)) *schedule.Runner {
	t.Helper()
	runner := schedule.New(1)
	if err := runner.Start(context.Background(), []schedule.Target{{Name: "late", Interval: time.Millisecond,
		Prober: proberFunc(func(context.Context) probe.Result {
			return probe.Result{Target: "late", At: time.Unix(1, 0).UTC(), OK: true}
		})}}, callback); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runner.Stop)
	return runner
}

// AC-2: hold each phase independently; a ready push outcome must not authorize
// drain until reload and callbacks are joined, nor may a joined producer bypass
// a pending normal-push outcome.
func TestShutdownPushOrdersReloadProducersNormalPushThenDrain(t *testing.T) {
	p, requests := testPusher(t, time.Second, 1)
	entered, release := make(chan struct{}), make(chan struct{})
	var once, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	runner := startCallbackRunner(t, func(probe.Result) { once.Do(func() { close(entered) }); <-release })
	defer unblock()
	awaitSignal(t, entered)
	gate := &reloadGate{}
	gate.begin()
	defer gate.end()
	pushDone := make(chan struct{})
	done := make(chan shutdownReport, 1)
	go func() {
		done <- shutdown(shutdownDeps{deadline: time.Now().Add(time.Second), pusher: p,
			pushDone: pushDone, runner: runner, gate: gate, logger: quietLogger()})
	}()
	waitFor(t, "closed gate", func() bool { return gateClosed(gate) })
	assertNoDrain := func() {
		t.Helper()
		select {
		case rep := <-done:
			t.Fatalf("shutdown returned before quiescence: %+v", rep)
		case <-time.After(20 * time.Millisecond):
		}
		if requests.Load() != 0 {
			t.Fatal("drain started before quiescence")
		}
	}
	assertNoDrain()
	gate.end()
	assertNoDrain()
	unblock()
	assertNoDrain()
	close(pushDone)
	if rep := awaitShutdown(t, done); !rep.Complete || requests.Load() != 1 {
		t.Fatalf("report=%+v requests=%d, want drain after all joins", rep, requests.Load())
	}
}

// AC-4: the handler is already running when shutdown begins. Seal does not
// discard its late enqueue, and the drain must deliver it before returning.
func TestShutdownPushDrainsCallbackReleasedAfterShutdown(t *testing.T) {
	var delivered []string
	p := transportPusher(t, func(r *http.Request) (*http.Response, error) {
		var batch model.Batch
		if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
			return nil, err
		}
		for _, res := range batch.Results {
			delivered = append(delivered, res.Target)
		}
		return acceptedResponse(), nil
	}, time.Hour)
	entered, release := make(chan struct{}), make(chan struct{})
	var once, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	runner := startCallbackRunner(t, func(probe.Result) {
		once.Do(func() { close(entered) })
		<-release
		queueResult(p, "late")
	})
	defer unblock()
	awaitSignal(t, entered)
	cancelled := make(chan struct{})
	var cancelOnce sync.Once
	done := make(chan shutdownReport, 1)
	go func() {
		done <- shutdown(shutdownDeps{deadline: time.Now().Add(time.Second), pusher: p,
			pushDone: closedPushDone(), runner: runner, logger: quietLogger(),
			cancelRun: func() { cancelOnce.Do(func() { close(cancelled) }) }})
	}()
	awaitSignal(t, cancelled)
	unblock()
	rep := awaitShutdown(t, done)
	if !rep.Complete || rep.Queued != 0 || len(delivered) != 1 || delivered[0] != "late" {
		t.Fatalf("report=%+v delivered=%v, want late callback delivered before exit", rep, delivered)
	}
}
