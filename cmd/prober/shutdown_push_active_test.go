package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"pulse/internal/model"
	"pulse/internal/push"
)

// Hold Run just before returning its applied outcome. The real viewer controls
// whether cancellation happens before or after a successful response header.
type outcomeObserver struct {
	queued func(int)
	failed func()
}

func (o outcomeObserver) PushQueued(n int)      { o.queued(n) }
func (o outcomeObserver) PushFailed()           { o.failed() }
func (outcomeObserver) PushDropped()            {}
func (outcomeObserver) PushInvalid()            {}
func (outcomeObserver) PushSucceeded(time.Time) {}

// responseBarrierConn signals the first body read after response headers. At
// this barrier Client.post has the 2xx status and is copying the pending body;
// cancelling now deterministically exercises the acknowledged outcome rather
// than depending on whether a server-side Flush has reached the client yet.
type responseBarrierConn struct {
	net.Conn
	headers  []byte
	bodyRead chan struct{}
	once     *sync.Once
}

func (c *responseBarrierConn) Read(p []byte) (int, error) {
	if bytes.Contains(c.headers, []byte("\r\n\r\n")) {
		c.once.Do(func() { close(c.bodyRead) })
	}
	n, err := c.Conn.Read(p)
	c.headers = append(c.headers, p[:n]...)
	return n, err
}

// AC-3 and AC-11: a response-header barrier exercises both outcomes of a real
// active HTTP request. An observer barrier holds Run after applying the outcome
// to prove shutdown waits for pushDone rather than racing a second flush.
func TestShutdownPushSerializesActiveRequestOutcomeAndOrderedDrain(t *testing.T) {
	for _, success := range []bool{false, true} {
		name := "cancelled"
		if success {
			name = "acknowledged"
		}
		t.Run(name, func(t *testing.T) {
			entered, viewerExited := make(chan struct{}), make(chan struct{})
			bodyRead := make(chan struct{})
			outcome, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			defer unblock()
			var mu sync.Mutex
			var batches [][]string
			active, peak := 0, 0
			var calls atomic.Int32
			viewer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var batch model.Batch
				if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
					t.Error(err)
					return
				}
				_, _ = io.Copy(io.Discard, r.Body)
				var names []string
				for _, res := range batch.Results {
					names = append(names, res.Target)
				}
				mu.Lock()
				active++
				if active > peak {
					peak = active
				}
				batches = append(batches, names)
				mu.Unlock()
				first := calls.Add(1) == 1
				defer func() {
					mu.Lock()
					active--
					mu.Unlock()
					if first {
						close(viewerExited)
					}
				}()
				if first {
					if success {
						w.Header().Set("Content-Length", "1")
						w.WriteHeader(http.StatusOK)
						w.(http.Flusher).Flush()
					}
					close(entered)
					<-r.Context().Done()
					return
				}
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(viewer.Close)
			var armed atomic.Bool
			holdOutcome := func() {
				<-viewerExited
				close(outcome)
				<-release
			}
			obs := outcomeObserver{
				queued: func(n int) {
					if success && armed.Load() && n == 1 {
						holdOutcome()
					}
				},
				failed: func() {
					if !success {
						holdOutcome()
					}
				},
			}
			// New clones exported Transport fields, so wrap DialContext only
			// while constructing this client. These tests never run in parallel.
			original := http.DefaultTransport
			tr := original.(*http.Transport).Clone()
			dial := tr.DialContext
			var bodyOnce sync.Once
			tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
				conn, err := dial(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				return &responseBarrierConn{Conn: conn, bodyRead: bodyRead, once: &bodyOnce}, nil
			}
			http.DefaultTransport = tr
			p, err := push.New(push.Config{URL: viewer.URL, Token: testToken,
				Timeout: 3 * time.Second, Interval: time.Hour, Logger: quietLogger()}, obs)
			http.DefaultTransport = original
			if err != nil {
				t.Fatal(err)
			}
			queueResult(p, "first")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			pushDone := make(chan struct{})
			go func() { p.Run(ctx); close(pushDone) }()
			p.FlushNow()
			awaitSignal(t, entered)
			queueResult(p, "second")
			armed.Store(true)
			if success {
				awaitSignal(t, bodyRead)
			}
			done := make(chan shutdownReport, 1)
			go func() {
				done <- shutdown(shutdownDeps{deadline: time.Now().Add(time.Second), pusher: p,
					pushDone: pushDone, cancelRun: cancel, gate: &reloadGate{}, logger: quietLogger()})
			}()
			awaitSignal(t, outcome)
			select {
			case rep := <-done:
				t.Fatalf("shutdown skipped pending normal outcome: %+v", rep)
			case <-time.After(20 * time.Millisecond):
			}
			wantQueued := 2
			if success {
				wantQueued = 1
			}
			if p.Queued() != wantQueued {
				t.Fatalf("queue=%d before Run exit, want %d", p.Queued(), wantQueued)
			}
			unblock()
			rep := awaitShutdown(t, done)
			awaitSignal(t, pushDone)
			want := [][]string{{"first"}, {"first", "second"}}
			if success {
				want = [][]string{{"first"}, {"second"}}
			}
			mu.Lock()
			defer mu.Unlock()
			if !rep.Complete || rep.Queued != 0 || p.Queued() != 0 || peak != 1 || !reflect.DeepEqual(batches, want) {
				t.Fatalf("report=%+v queue=%d peak=%d batches=%v, want %v serialized and empty", rep, p.Queued(), peak, batches, want)
			}
		})
	}
}
