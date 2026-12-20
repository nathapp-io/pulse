package main

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"pulse/internal/push"
	"pulse/internal/schedule"
)

// serverShutdownBudget is the whole shutdown budget when no push client
// exists, matching the previous five-second metrics-server stop.
const serverShutdownBudget = 5 * time.Second

// shutdownReasonDeadline is the bounded reason reported when a shutdown phase
// is still blocked at the shared deadline. It never carries a raw error, a
// response body, a URL or a credential.
const shutdownReasonDeadline = "deadline expired"

// shutdownBudget returns the single budget every shutdown phase shares: the
// effective push request timeout in push mode, otherwise the five-second server
// shutdown budget.
func shutdownBudget(pusher *push.Client) time.Duration {
	if pusher == nil {
		return serverShutdownBudget
	}
	return pusher.Timeout()
}

// reloadGate serializes config reloads with shutdown. A reload that already
// holds the gate finishes before shutdown proceeds; no reload starts once the
// gate is closed.
type reloadGate struct {
	mu     sync.Mutex
	closed bool
	// done is non-nil while a reload holds the gate and closed when that
	// reload ends. A nil done means no reload is in flight.
	done chan struct{}
}

// begin claims the gate for one reload. A second reload waits for the one in
// flight; begin returns false as soon as the gate is closed.
func (g *reloadGate) begin() bool {
	for {
		g.mu.Lock()
		if g.closed {
			g.mu.Unlock()
			return false
		}
		if g.done == nil {
			g.done = make(chan struct{})
			g.mu.Unlock()
			return true
		}
		wait := g.done
		g.mu.Unlock()
		<-wait
	}
}

// end releases the gate after the reload finished touching the runner.
func (g *reloadGate) end() {
	g.mu.Lock()
	if g.done != nil {
		close(g.done)
		g.done = nil
	}
	g.mu.Unlock()
}

// close stops any reload from beginning; a reload already holding the gate is
// left to finish.
func (g *reloadGate) close() {
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
}

// wait reports whether the gate went quiet before ctx ended.
func (g *reloadGate) wait(ctx context.Context) bool {
	for {
		g.mu.Lock()
		done := g.done
		g.mu.Unlock()
		if done == nil {
			return true
		}
		select {
		case <-done:
		case <-ctx.Done():
			return false
		}
	}
}

// shutdownReport describes the outcome of one ordered shutdown.
type shutdownReport struct {
	Phase    string // "reload" | "producers" | "normal-push" | "drain" | "metrics-server" | ""
	Reason   string // bounded, safe reason; never a raw error, body, URL or credential
	Queued   int    // exact queue count at the reporting instant (0 without a push client)
	Complete bool
}

// shutdownDeps is everything the ordered shutdown needs. Every wait inside uses
// the one absolute deadline in Deadline and nothing else.
type shutdownDeps struct {
	deadline  time.Time
	pusher    *push.Client    // nil when viewer.url is unset
	pushDone  <-chan struct{} // closes when Client.Run returns
	cancelRun context.CancelFunc
	runner    *schedule.Runner
	server    *http.Server
	gate      *reloadGate
	logger    *slog.Logger
}

// shutdown runs the ordered shutdown inside one absolute deadline and never
// blocks past it. It logs the report at warn level when shutdown is incomplete.
func shutdown(d shutdownDeps) shutdownReport {
	if d.logger == nil {
		d.logger = slog.Default()
	}
	// One context carrying the single absolute deadline: no phase is ever
	// handed a fresh or extended budget.
	ctx, cancel := context.WithDeadline(context.Background(), d.deadline)
	defer cancel()

	// Stop new reloads first, then let an in-flight reload finish, bounded by
	// the same deadline, before the runner is sealed.
	if d.gate != nil {
		d.gate.close()
		if !d.gate.wait(ctx) {
			return d.blocked("reload")
		}
	}

	// The gate is quiet and closed: cancel the runtime and join the producers.
	if d.cancelRun != nil {
		d.cancelRun()
	}
	if d.runner != nil {
		d.runner.Seal()
		if !d.runner.Wait(ctx) {
			return d.blocked("producers")
		}
	}

	// US-007 continues here: block normal flushes, join the push run loop
	// (d.pushDone) inside this same deadline, apply its outcome and run the
	// final drain before the metrics server stops. US-006 stops at the
	// producer join.
	_ = d.pushDone

	// The metrics server gets the same absolute deadline, never a fresh one.
	if d.server != nil {
		if err := d.server.Shutdown(ctx); err != nil {
			return d.blocked("metrics-server")
		}
	}

	return shutdownReport{Queued: queued(d.pusher), Complete: true}
}

// blocked records and returns an incomplete report for the phase that outlived
// the shared deadline.
func (d shutdownDeps) blocked(phase string) shutdownReport {
	if d.cancelRun != nil {
		// Cancel outstanding work on expiry but never wait on it.
		d.cancelRun()
	}
	report := shutdownReport{
		Phase:    phase,
		Reason:   shutdownReasonDeadline,
		Queued:   queued(d.pusher),
		Complete: false,
	}
	d.logger.Warn("shutdown incomplete",
		"phase", report.Phase,
		"reason", report.Reason,
		"queued", report.Queued,
	)
	return report
}

// queued reports the exact queue depth at the instant it is called, or zero
// when no push client exists.
func queued(pusher *push.Client) int {
	if pusher == nil {
		return 0
	}
	return pusher.Queued()
}
