// Package schedule runs one worker goroutine per target.
//
// Each worker waits a jittered interval, takes a slot from a global semaphore,
// runs the probe, and hands the result to the caller. A worker never runs two
// probes concurrently, so a slow target cannot pile up goroutines.
package schedule

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"time"

	"pulse/internal/probe"
)

// ErrSealed is returned by Start after Seal has been called.
var ErrSealed = errors.New("schedule: runner sealed for shutdown")

// Target is one scheduled probe.
type Target struct {
	Name     string
	Prober   probe.Prober
	Interval time.Duration
}

// Handler receives every probe result, in completion order.
type Handler func(probe.Result)

// Runner owns the workers and the concurrency limit.
//
// The workers of one Start are a generation: they share a context and a wait
// group, and the wait group is published under mu. Start publishes a fresh wait
// group instead of adding to the running one, so a wait never overlaps an add.
type Runner struct {
	sem chan struct{}

	mu     sync.Mutex
	sealed bool
	cancel context.CancelFunc
	wg     *sync.WaitGroup
}

// New returns a runner that allows at most maxConcurrent probes in flight.
func New(maxConcurrent int) *Runner {
	if maxConcurrent < 1 {
		maxConcurrent = 1
	}
	return &Runner{
		sem: make(chan struct{}, maxConcurrent),
		wg:  new(sync.WaitGroup),
	}
}

// Start launches one worker per target. It is safe to call Stop then Start again
// with a new target set, which is how a config reload is applied. It returns
// ErrSealed once Seal has been called, so a reload can never start workers
// during or after shutdown.
func (r *Runner) Start(parent context.Context, targets []Target, handle Handler) error {
	ctx, cancel := context.WithCancel(parent)

	// The sealed check and the adds happen under one acquisition of mu, so no
	// worker can join a generation after a wait on it has begun.
	r.mu.Lock()
	if r.sealed {
		r.mu.Unlock()
		cancel()
		return ErrSealed
	}
	wg := new(sync.WaitGroup)
	wg.Add(len(targets))
	r.cancel = cancel
	r.wg = wg
	r.mu.Unlock()

	for _, t := range targets {
		go r.worker(wg, ctx, t, handle)
	}
	return nil
}

// Stop cancels every worker and waits for them to return.
func (r *Runner) Stop() {
	r.mu.Lock()
	cancel := r.cancel
	r.cancel = nil
	wg := r.wg
	r.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	wg.Wait()
}

// Seal blocks future Start calls and cancels the current worker set without
// waiting, so the caller can bound the join with its own deadline.
func (r *Runner) Seal() {
	r.mu.Lock()
	r.sealed = true
	cancel := r.cancel
	r.cancel = nil
	r.mu.Unlock()

	if cancel != nil {
		cancel()
	}
}

// Wait blocks until every worker has returned, or until ctx ends. It reports
// whether the join completed: false means workers are still running and the
// caller decides how to report the blocked join.
func (r *Runner) Wait(ctx context.Context) bool {
	r.mu.Lock()
	wg := r.wg
	r.mu.Unlock()

	// sync.WaitGroup is not context-aware, so the join runs on its own goroutine
	// and is abandoned (not cancelled) when ctx ends first.
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
}

func (r *Runner) worker(wg *sync.WaitGroup, ctx context.Context, t Target, handle Handler) {
	defer wg.Done()

	interval := t.Interval
	if interval <= 0 {
		interval = 30 * time.Second
	}

	// Stagger the first probe so 100 targets do not all fire on the same tick.
	delay := jitter(interval)

	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}

		select {
		case r.sem <- struct{}{}:
		case <-ctx.Done():
			return
		}

		res := t.Prober.Probe(ctx)
		<-r.sem

		if ctx.Err() != nil {
			return
		}
		handle(res)

		delay = interval + jitter(interval/10)
	}
}

func jitter(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}
	return time.Duration(rand.Int63n(int64(max)))
}
