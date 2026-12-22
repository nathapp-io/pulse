package push

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"pulse/internal/model"
)

// AC-3: a successful split request removes only the entries it carried, and the
// rest of the queue keeps its order.
func TestSplitRequestRemovesOnlyItsOwnEntries(t *testing.T) {
	v := &scriptedViewer{answer: func(n int, w http.ResponseWriter) bool {
		if n == 2 {
			http.Error(w, "boom", http.StatusInternalServerError)
			return false
		}
		return true
	}}
	srv := httptest.NewServer(v.handler())
	defer srv.Close()

	obs := &fakeObserver{}
	c := newClient(t, srv.URL, obs, nil)

	at := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", at))                  // first request
	c.Enqueue(testResult("api", at))                  // second request ...
	c.Enqueue(testResult("api", at.Add(time.Second))) // ... with the third entry

	if err := c.flush(context.Background()); err == nil {
		t.Fatal("flush reported success although the second request failed")
	}

	batches := v.accepted()
	if len(batches) != 1 || len(batches[0].Results) != 1 {
		t.Fatalf("accepted %d requests, want only the first group", len(batches))
	}
	got := atsOf(snapshotQueue(c))
	want := []time.Time{at, at.Add(time.Second)}
	if len(got) != len(want) {
		t.Fatalf("queue after the partial flush = %v, want %v", got, want)
	}
	for i := range want {
		if !got[i].Equal(want[i]) {
			t.Fatalf("queue after the partial flush = %v, want %v in that order", got, want)
		}
	}
	if got := c.Queued(); got != 2 {
		t.Fatalf("queued = %d, want the 2 entries the failed request carried", got)
	}
	if got := obs.invalidCount(); got != 0 {
		t.Fatalf("invalid = %d, want 0: a delivery failure never proves a result invalid", got)
	}
	if got := obs.droppedCount(); got != 0 {
		t.Fatalf("dropped = %d, want 0", got)
	}
	_, _, _, failed := obs.snapshot()
	if failed != 1 {
		t.Fatalf("failed = %d, want 1", failed)
	}
}

// AC-4: a transient failure of the second split request keeps the acknowledged
// prefix out of later requests, and both distinct observations plus the tail
// still reach the viewer in order.
func TestSplitRetryNeverResendsTheAcknowledgedPrefix(t *testing.T) {
	v := &scriptedViewer{answer: func(n int, w http.ResponseWriter) bool {
		if n == 2 {
			http.Error(w, "boom", http.StatusInternalServerError)
			return false
		}
		return true
	}}
	srv := httptest.NewServer(v.handler())
	defer srv.Close()

	obs := &fakeObserver{}
	c := newClient(t, srv.URL, obs, func(cfg *Config) {
		cfg.Interval = 20 * time.Millisecond
		cfg.MinBackoff = 10 * time.Millisecond
		cfg.MaxBackoff = 30 * time.Millisecond
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); c.Run(ctx) }()
	defer func() { cancel(); <-done }()

	at := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", at))
	c.Enqueue(model.Result{Target: "api", At: at, OK: false, State: "DOWN", ErrorClass: "timeout", DurationMS: 7})
	c.Enqueue(testResult("api", at.Add(time.Second)))

	waitFor(t, "all three entries", func() bool { return v.deliveredResults() >= 3 })
	waitFor(t, "an empty queue", func() bool { return c.Queued() == 0 })

	batches := v.accepted()
	assertNoRepeatedKey(t, batches)
	if len(batches[0].Results) != 1 {
		t.Fatalf("first request carried %d results, want the first entry alone", len(batches[0].Results))
	}

	type observation struct {
		at time.Time
		ok bool
	}
	var got []observation
	for _, b := range batches {
		for _, r := range b.Results {
			got = append(got, observation{at: r.At, ok: r.OK})
		}
	}
	want := []observation{
		{at: at, ok: true},
		{at: at, ok: false},
		{at: at.Add(time.Second), ok: true},
	}
	if len(got) != len(want) {
		t.Fatalf("delivered %d results %v, want %d: the acknowledged prefix must not be resent", len(got), got, len(want))
	}
	for i := range want {
		if !got[i].at.Equal(want[i].at) || got[i].ok != want[i].ok {
			t.Fatalf("delivered %v, want %v in that order", got, want)
		}
	}
	if got := obs.invalidCount(); got != 0 {
		t.Fatalf("invalid = %d, want 0", got)
	}
	if got := obs.droppedCount(); got != 0 {
		t.Fatalf("dropped = %d, want 0", got)
	}
	if got := c.Dropped(); got != 0 {
		t.Fatalf("Dropped() = %d, want 0", got)
	}
	_, _, _, failed := obs.snapshot()
	if failed < 1 {
		t.Fatalf("failed = %d, want at least 1 failed attempt before recovery", failed)
	}
}

// AC-9: when a later split request fails for any reason, that group and the
// unsent tail stay queued, PushFailed is called and PushInvalid never is.
func TestFailedSplitRequestRetainsThatGroupAndTheUnsentTail(t *testing.T) {
	cases := []struct {
		name    string
		timeout time.Duration
		fail    func(w http.ResponseWriter)
	}{
		{name: "401", fail: func(w http.ResponseWriter) { http.Error(w, "no", http.StatusUnauthorized) }},
		{name: "403", fail: func(w http.ResponseWriter) { http.Error(w, "no", http.StatusForbidden) }},
		{name: "500", fail: func(w http.ResponseWriter) { http.Error(w, "no", http.StatusInternalServerError) }},
		{name: "transport", fail: func(http.ResponseWriter) { panic(http.ErrAbortHandler) }},
		{name: "timeout", timeout: 50 * time.Millisecond, fail: func(w http.ResponseWriter) {
			time.Sleep(300 * time.Millisecond)
			w.WriteHeader(http.StatusNoContent)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := &scriptedViewer{answer: func(n int, w http.ResponseWriter) bool {
				if n < 2 {
					return true
				}
				tc.fail(w)
				return false
			}}
			srv := httptest.NewServer(v.handler())
			defer srv.Close()

			obs := &fakeObserver{}
			c := newClient(t, srv.URL, obs, func(cfg *Config) {
				if tc.timeout > 0 {
					cfg.Timeout = tc.timeout
				}
			})

			base := time.Now().UTC().Truncate(time.Second)
			c.Enqueue(testResult("api", base))                  // group 1
			c.Enqueue(testResult("api", base))                  // group 2 ...
			c.Enqueue(testResult("api", base.Add(time.Second))) // ... with this one
			c.Enqueue(testResult("api", base.Add(time.Second))) // group 3, never sent

			if err := c.flush(context.Background()); err == nil {
				t.Fatal("flush reported success for a failing viewer")
			}

			got := atsOf(snapshotQueue(c))
			want := []time.Time{base, base.Add(time.Second), base.Add(time.Second)}
			if len(got) != len(want) {
				t.Fatalf("queue after the failure = %v, want the 3 retained entries %v", got, want)
			}
			for i := range want {
				if !got[i].Equal(want[i]) {
					t.Fatalf("queue after the failure = %v, want %v in that order", got, want)
				}
			}
			if got := obs.invalidCount(); got != 0 {
				t.Fatalf("invalid = %d, want 0: a delivery failure never proves a result invalid", got)
			}
			_, dropped, _, failed := obs.snapshot()
			if dropped != 0 || failed != 1 {
				t.Fatalf("dropped = %d, failed = %d, want 0 and 1", dropped, failed)
			}
		})
	}
}
