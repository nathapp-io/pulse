package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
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

const (
	testReasonDeadline = "deadline expired"
	testToken          = "super-secret-viewer-token"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// testPusher builds a push client holding queued results and counts every HTTP
// request the client ever makes, so a test can assert no drain was attempted.
func testPusher(t *testing.T, timeout time.Duration, queued int) (*push.Client, *atomic.Int32) {
	t.Helper()
	var requests atomic.Int32
	viewer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(viewer.Close)
	client, err := push.New(push.Config{
		URL:       viewer.URL + "/ingest",
		Token:     testToken,
		Timeout:   timeout,
		QueueSize: 100,
		Logger:    quietLogger(),
	}, nil)
	if err != nil {
		t.Fatalf("push.New: %v", err)
	}
	for i := 0; i < queued; i++ {
		client.Enqueue(model.Result{Target: "a", At: time.Unix(int64(i+1), 0).UTC(), OK: true})
	}
	return client, &requests
}

type proberFunc func(context.Context) probe.Result

func (f proberFunc) Probe(ctx context.Context) probe.Result { return f(ctx) }
func (f proberFunc) Target() string                         { return "a" }

func startIdleServer(t *testing.T) (*http.Server, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return srv, "http://" + ln.Addr().String()
}

// blockedServer runs a server with one request parked inside its handler, so
// http.Server.Shutdown cannot finish until the handler is released or its
// context deadline passes.
type blockedServer struct {
	srv     *http.Server
	release chan struct{}
	once    sync.Once
}

func newBlockedServer(t *testing.T) *blockedServer {
	t.Helper()
	entered := make(chan struct{})
	b := &blockedServer{release: make(chan struct{})}
	var enterOnce sync.Once
	b.srv = &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		enterOnce.Do(func() { close(entered) })
		<-b.release
		w.WriteHeader(http.StatusOK)
	})}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = b.srv.Serve(ln) }()
	t.Cleanup(func() {
		b.unblock()
		_ = b.srv.Close()
	})
	go func() {
		resp, err := http.Get("http://" + ln.Addr().String() + "/")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("request never reached the blocked metrics handler")
	}
	return b
}

func (b *blockedServer) unblock() { b.once.Do(func() { close(b.release) }) }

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

// AC-2: main computes exactly one absolute deadline at the moment shutdown is
// requested, before any reload wait or producer join, and never grants a phase
// a fresh timeout.
func TestMainComputesOneShutdownDeadlineUpFront(t *testing.T) {
	src, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatalf("read main.go: %v", err)
	}
	text := string(src)
	const expr = "time.Now().Add(shutdownBudget(pusher))"
	if n := strings.Count(text, expr); n != 1 {
		t.Fatalf("main.go computes the shutdown deadline with %q %d times, want exactly once", expr, n)
	}
	deadlineAt := strings.Index(text, expr)
	shutdownAt := strings.Index(text, "shutdown(shutdownDeps{")
	if shutdownAt < 0 || deadlineAt > shutdownAt {
		t.Fatal("main.go must compute the shutdown deadline before calling shutdown")
	}
	call := text[shutdownAt:]
	end := strings.Index(call, "})")
	if end < 0 || !strings.Contains(call[:end], "deadline:") {
		t.Fatal("main.go must pass the computed deadline into shutdownDeps")
	}
	if strings.Contains(text, "context.WithTimeout") {
		t.Fatal("main.go must not grant shutdown a fresh timeout")
	}
}

// AC-1: the shutdown budget is the effective push timeout in push mode and the
// five-second server budget without a push client.
func TestShutdownBudgetUsesPusherTimeoutOrFiveSeconds(t *testing.T) {
	pusher, _ := testPusher(t, 2500*time.Millisecond, 0)
	if got := shutdownBudget(pusher); got != pusher.Timeout() || got != 2500*time.Millisecond {
		t.Fatalf("shutdownBudget(pusher) = %v, want pusher.Timeout() = %v", got, pusher.Timeout())
	}
	if got := shutdownBudget(nil); got != 5*time.Second {
		t.Fatalf("shutdownBudget(nil) = %v, want 5s", got)
	}
}

// AC-2: the deadline computed once at shutdown request is shared by every
// phase; a reload that consumes part of it does not refill the producer join.
func TestShutdownReusesOneDeadlineAcrossReloadAndProducerJoin(t *testing.T) {
	gate := &reloadGate{}
	if !gate.begin() {
		t.Fatal("a fresh gate must allow a reload")
	}
	t.Cleanup(gate.end)
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	var enterOnce sync.Once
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
	done := make(chan shutdownReport, 1)
	go func() {
		done <- shutdown(shutdownDeps{
			deadline: start.Add(800 * time.Millisecond),
			runner:   runner,
			server:   srv,
			gate:     gate,
			logger:   quietLogger(),
		})
	}()
	time.Sleep(300 * time.Millisecond)
	gate.end()

	var report shutdownReport
	select {
	case report = <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown did not return")
	}
	elapsed := time.Since(start)
	if report.Phase != "producers" || report.Complete {
		t.Fatalf("report = %+v, want the blocked producer join", report)
	}
	if elapsed < 700*time.Millisecond || elapsed > 1000*time.Millisecond {
		t.Fatalf("shutdown returned after %v, want the single 800ms deadline from the request instant", elapsed)
	}
}

// AC-3: shutdown closes the gate, waits for an in-flight reload within the same
// deadline before sealing the runner, and no reload may begin afterwards.
func TestShutdownWaitsForInFlightReloadBeforeSealingRunner(t *testing.T) {
	gate := &reloadGate{}
	if !gate.begin() {
		t.Fatal("a fresh gate must allow a reload")
	}
	runner := schedule.New(1)
	srv, _ := startIdleServer(t)
	done := make(chan shutdownReport, 1)
	go func() {
		done <- shutdown(shutdownDeps{
			deadline: time.Now().Add(2 * time.Second),
			runner:   runner,
			server:   srv,
			gate:     gate,
			logger:   quietLogger(),
		})
	}()
	waitFor(t, "shutdown to close the reload gate", func() bool {
		gate.mu.Lock()
		defer gate.mu.Unlock()
		return gate.closed
	})
	if gate.begin() {
		t.Fatal("begin must return false once shutdown closed the gate")
	}
	select {
	case <-done:
		t.Fatal("shutdown returned while the reload still held the gate")
	case <-time.After(50 * time.Millisecond):
	}
	err := runner.Start(context.Background(), []schedule.Target{{
		Name: "a",
		Prober: proberFunc(func(context.Context) probe.Result {
			return probe.Result{Target: "a", OK: true, At: time.Now()}
		}),
		Interval: time.Hour,
	}}, func(probe.Result) {})
	if err != nil {
		t.Fatalf("runner was sealed before the in-flight reload finished: %v", err)
	}
	gate.end()
	select {
	case report := <-done:
		if !report.Complete || report.Phase != "" {
			t.Fatalf("report after the reload finished = %+v, want complete", report)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown did not finish after the reload released the gate")
	}
	if err := runner.Start(context.Background(), nil, func(probe.Result) {}); !errors.Is(err, schedule.ErrSealed) {
		t.Fatalf("Start after shutdown = %v, want ErrSealed", err)
	}
	if gate.begin() {
		t.Fatal("begin must stay false after shutdown")
	}
}

// AC-5: a reload still holding the gate at the deadline yields a bounded
// reload report with the exact queue count, without stopping the server or
// draining.
func TestShutdownReportsReloadPhaseWhenGateHeldPastDeadline(t *testing.T) {
	gate := &reloadGate{}
	if !gate.begin() {
		t.Fatal("a fresh gate must allow a reload")
	}
	t.Cleanup(gate.end)
	pusher, requests := testPusher(t, 2*time.Second, 2)
	srv, url := startIdleServer(t)
	start := time.Now()
	report := shutdown(shutdownDeps{
		deadline: start.Add(150 * time.Millisecond),
		pusher:   pusher,
		runner:   schedule.New(1),
		server:   srv,
		gate:     gate,
		logger:   quietLogger(),
	})
	elapsed := time.Since(start)
	if report.Phase != "reload" || report.Complete {
		t.Fatalf("report = %+v, want an incomplete reload report", report)
	}
	if report.Reason != testReasonDeadline {
		t.Fatalf("Reason = %q, want the bounded %q", report.Reason, testReasonDeadline)
	}
	if report.Queued != pusher.Queued() || report.Queued != 2 {
		t.Fatalf("Queued = %d, want the exact %d queued at the deadline", report.Queued, pusher.Queued())
	}
	if elapsed < 100*time.Millisecond || elapsed > time.Second {
		t.Fatalf("shutdown blocked for %v, want bounded by the 150ms deadline", elapsed)
	}
	client := &http.Client{Timeout: time.Second}
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("metrics server was stopped after a reload-timeout report: %v", err)
	}
	_ = resp.Body.Close()
	if n := requests.Load(); n != 0 {
		t.Fatalf("viewer received %d request(s), want no drain", n)
	}
}
