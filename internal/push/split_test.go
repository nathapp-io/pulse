package push

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"pulse/internal/model"
)

// scriptedViewer is a viewer stand-in that records every batch it accepts and
// answers each request number as the test dictates.
type scriptedViewer struct {
	mu       sync.Mutex
	batches  []model.Batch
	requests int
	// answer decides the response to request number n (1-based). Returning true
	// means the viewer accepted the batch, which is then recorded; returning
	// false means answer already wrote the failure.
	answer func(n int, w http.ResponseWriter) bool
	// gate, when set, runs after the batch is decoded and before it is answered:
	// it lets a test hold a request in flight.
	gate func(n int)
}

func (v *scriptedViewer) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		v.mu.Lock()
		v.requests++
		n := v.requests
		v.mu.Unlock()

		var b model.Batch
		if err := json.NewDecoder(req.Body).Decode(&b); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if v.gate != nil {
			v.gate(n)
		}
		if v.answer != nil && !v.answer(n, w) {
			return
		}
		v.mu.Lock()
		v.batches = append(v.batches, b)
		v.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}
}

// accepted returns the batches the viewer accepted, in request order.
func (v *scriptedViewer) accepted() []model.Batch {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]model.Batch(nil), v.batches...)
}

// requestCount reports how many requests reached the viewer, accepted or not.
func (v *scriptedViewer) requestCount() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.requests
}

// deliveredResults counts the results the viewer accepted.
func (v *scriptedViewer) deliveredResults() int {
	n := 0
	for _, b := range v.accepted() {
		n += len(b.Results)
	}
	return n
}

// atsOf lists the instants of queued entries, in queue order.
func atsOf(entries []entry) []time.Time {
	ats := make([]time.Time, 0, len(entries))
	for _, e := range entries {
		ats = append(ats, e.r.At)
	}
	return ats
}

// assertNoRepeatedKey fails if any request body carries two results with the
// same (target, at) key, or is a batch the viewer itself would reject.
func assertNoRepeatedKey(t *testing.T, batches []model.Batch) {
	t.Helper()
	for i, b := range batches {
		seen := make(map[model.ResultKey]struct{}, len(b.Results))
		for _, r := range b.Results {
			if _, dup := seen[r.Key()]; dup {
				t.Fatalf("request %d carries two results with key %v: %+v", i, r.Key(), b.Results)
			}
			seen[r.Key()] = struct{}{}
		}
		if err := b.Validate(); err != nil {
			t.Fatalf("request %d would be rejected by the viewer: %v", i, err)
		}
	}
}

// AC-1: two independently valid entries sharing a (target, at) key with a third
// valid entry behind them go out as two requests: the first entry alone, then
// the second and the third.
func TestFlushSendsRepeatedKeyEntriesInSeparateRequests(t *testing.T) {
	v := &scriptedViewer{}
	srv := httptest.NewServer(v.handler())
	defer srv.Close()

	obs := &fakeObserver{}
	c := newClient(t, srv.URL, obs, nil)

	at := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", at))
	c.Enqueue(model.Result{Target: "api", At: at, OK: false, State: "DOWN", ErrorClass: "timeout", DurationMS: 7})
	c.Enqueue(testResult("api", at.Add(time.Second)))

	if err := c.flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}

	batches := v.accepted()
	if len(batches) != 2 {
		t.Fatalf("requests = %d, want 2: a repeated (target, at) must not travel in one request", len(batches))
	}
	if got := len(batches[0].Results); got != 1 {
		t.Fatalf("first request carried %d results, want the first entry alone", got)
	}
	if got := len(batches[1].Results); got != 2 {
		t.Fatalf("second request carried %d results, want the second and third entries", got)
	}
	first, second, third := batches[0].Results[0], batches[1].Results[0], batches[1].Results[1]
	if first.Key() != second.Key() {
		t.Fatalf("the split entries %v and %v do not share the (target, at) key", first.Key(), second.Key())
	}
	if first.OK == second.OK {
		t.Fatalf("both observations report ok=%t, want both preserved", first.OK)
	}
	if third.Target != "api" || !third.At.Equal(at.Add(time.Second)) {
		t.Fatalf("third result = %+v, want the entry queued after the duplicate pair", third)
	}
	if got := c.Queued(); got != 0 {
		t.Fatalf("queued = %d, want 0 after both requests were accepted", got)
	}
	if got := obs.invalidCount(); got != 0 {
		t.Fatalf("invalid = %d, want 0: a duplicate is never an invalid sample", got)
	}
	if got := obs.droppedCount(); got != 0 {
		t.Fatalf("dropped = %d, want 0: splitting drops nothing", got)
	}
}

// AC-2: no request body flush produces carries two results with the same
// (target, at) key, and no entry is dropped, coalesced or reordered.
func TestNoRequestBodyCarriesARepeatedKey(t *testing.T) {
	v := &scriptedViewer{}
	srv := httptest.NewServer(v.handler())
	defer srv.Close()

	obs := &fakeObserver{}
	c := newClient(t, srv.URL, obs, nil)

	base := time.Now().UTC().Truncate(time.Second)
	var want []model.ResultKey
	add := func(target string, at time.Time) {
		r := testResult(target, at)
		c.Enqueue(r)
		want = append(want, r.Key())
	}
	// Three observations of one key, interleaved with other targets and
	// instants: every repeat has to open a new request.
	add("api", base)
	add("db", base)
	add("api", base)
	add("api", base.Add(time.Second))
	add("api", base)
	add("db", base)
	add("db", base.Add(time.Second))

	if err := c.flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}

	batches := v.accepted()
	if len(batches) < 2 {
		t.Fatalf("requests = %d, want the snapshot cut into several requests", len(batches))
	}
	assertNoRepeatedKey(t, batches)

	var got []model.ResultKey
	for _, b := range batches {
		for _, r := range b.Results {
			got = append(got, r.Key())
		}
	}
	if len(got) != len(want) {
		t.Fatalf("delivered %d results, want %d: splitting must not drop or coalesce an entry", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("delivered order %v, want %v", got, want)
		}
	}
	if got := c.Queued(); got != 0 {
		t.Fatalf("queued = %d, want 0", got)
	}
	if got := obs.invalidCount(); got != 0 {
		t.Fatalf("invalid = %d, want 0", got)
	}
}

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

// AC-6: overflow while a request is in flight evicts oldest-first and is counted
// exactly; after the request succeeds the survivors are the queue minus only the
// evicted entries and the entries that request acknowledged - including an
// independent entry whose model key equals an acknowledged one.
func TestOverflowDuringInFlightRequestKeepsExactSurvivors(t *testing.T) {
	reached := make(chan struct{})
	release := make(chan struct{})
	v := &scriptedViewer{gate: func(n int) {
		if n == 1 {
			close(reached)
			<-release
		}
	}}
	srv := httptest.NewServer(v.handler())
	defer srv.Close()

	obs := &fakeObserver{}
	c := newClient(t, srv.URL, obs, func(cfg *Config) {
		cfg.QueueSize = 4
		cfg.Timeout = 5 * time.Second
	})

	base := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", base))                    // seq 1
	c.Enqueue(testResult("api", base.Add(time.Second)))   // seq 2
	c.Enqueue(testResult("api", base.Add(2*time.Second))) // seq 3

	done := make(chan error, 1)
	go func() { done <- c.flush(context.Background()) }()

	<-reached // the request carrying seq 1..3 is in flight

	// Three more entries overflow a queue of 4: seq 1 and seq 2 go, oldest first.
	c.Enqueue(testResult("api", base.Add(time.Second)))   // seq 4: same key as seq 2
	c.Enqueue(testResult("api", base.Add(3*time.Second))) // seq 5
	c.Enqueue(testResult("api", base.Add(4*time.Second))) // seq 6

	if got := c.Dropped(); got != 2 {
		t.Fatalf("Dropped() = %d, want exactly 2 overflow evictions", got)
	}
	if got := obs.droppedCount(); got != 2 {
		t.Fatalf("observer dropped = %d, want exactly 2", got)
	}
	if got := c.Queued(); got != 4 {
		t.Fatalf("queued = %d, want 4", got)
	}
	// Oldest-first: the evicted entries are the two oldest, so the head of the
	// queue is the third snapshotted entry.
	if head := atsOf(snapshotQueue(c)); !head[0].Equal(base.Add(2 * time.Second)) {
		t.Fatalf("queue head = %v, want the third snapshotted entry: overflow must evict oldest first", head[0])
	}

	close(release)
	if err := <-done; err != nil {
		t.Fatalf("flush: %v", err)
	}

	got := atsOf(snapshotQueue(c))
	want := []time.Time{
		base.Add(time.Second), // seq 4, the survivor sharing seq 2's model key
		base.Add(3 * time.Second),
		base.Add(4 * time.Second),
	}
	if len(got) != len(want) {
		t.Fatalf("survivors = %v, want %v: only evicted and acknowledged entries may be gone", got, want)
	}
	for i := range want {
		if !got[i].Equal(want[i]) {
			t.Fatalf("survivors = %v, want %v in that order", got, want)
		}
	}
	if got := c.Queued(); got != 3 {
		t.Fatalf("queued = %d, want 3", got)
	}
	if got := obs.droppedCount(); got != 2 {
		t.Fatalf("observer dropped = %d, want 2: acknowledgement must not count a drop", got)
	}
	if got := obs.invalidCount(); got != 0 {
		t.Fatalf("invalid = %d, want 0", got)
	}
}

// AC-8: a 400 disables maintenance windows for the next request carrying the
// same entries, and the entries stay queued when that attempt fails too.
func TestSplitFlushWindowFallbackKeepsEntriesQueued(t *testing.T) {
	var mu sync.Mutex
	var present []bool
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var b model.Batch
		if err := json.NewDecoder(req.Body).Decode(&b); err != nil {
			t.Error(err)
			return
		}
		mu.Lock()
		requests++
		n := requests
		present = append(present, len(b.Targets) > 0 && b.Targets[0].MaintenanceWindows != nil)
		mu.Unlock()
		if n <= 2 {
			// The viewer advertises the window feature, so the prober keeps
			// sending maintenance windows.
			w.Header().Set(model.InventoryFeatureHeader, model.WindowFeature)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.Error(w, "bad request", http.StatusBadRequest)
	}))
	defer srv.Close()

	obs := &fakeObserver{}
	at := time.Now().UTC().Truncate(time.Second)
	window := model.MaintenanceWindow{From: at, To: at.Add(time.Hour)}
	c := newClient(t, srv.URL, obs, func(cfg *Config) {
		cfg.Inventory = func() ([]model.TargetSpec, string) {
			windows := []model.MaintenanceWindow{window}
			return []model.TargetSpec{{Name: "api", Group: "web", Type: "http", MaintenanceWindows: &windows}}, "hash"
		}
	})

	// Negotiate the feature first.
	c.Enqueue(testResult("api", at))
	if err := c.flush(context.Background()); err != nil {
		t.Fatalf("negotiation flush: %v", err)
	}

	c.Enqueue(testResult("api", at))                  // first group, accepted
	c.Enqueue(testResult("api", at))                  // second group, 400 ...
	c.Enqueue(testResult("api", at.Add(time.Second))) // ... with this entry

	if err := c.flush(context.Background()); err == nil {
		t.Fatal("flush accepted a 400 response for the second group")
	}
	got := atsOf(snapshotQueue(c))
	if len(got) != 2 || !got[0].Equal(at) || !got[1].Equal(at.Add(time.Second)) {
		t.Fatalf("queue after the 400 = %v, want the two entries of the failed group", got)
	}

	// The retry for those same entries strips the maintenance windows, and a
	// second 400 keeps them queued.
	if err := c.flush(context.Background()); err == nil {
		t.Fatal("flush accepted a second 400 response")
	}
	got = atsOf(snapshotQueue(c))
	if len(got) != 2 || !got[0].Equal(at) || !got[1].Equal(at.Add(time.Second)) {
		t.Fatalf("queue after the second 400 = %v, want the same two entries retained", got)
	}

	mu.Lock()
	seen := append([]bool(nil), present...)
	mu.Unlock()
	// The first request ever carries no windows: support is unknown until the
	// viewer advertises the feature. Both groups of the split then carry them,
	// and the attempt after the 400 strips them again.
	if len(seen) != 4 || seen[0] || !seen[1] || !seen[2] || seen[3] {
		t.Fatalf("maintenance windows present per request = %v, want [false true true false]: a 400 must disable the feature for the next attempt", seen)
	}
	if obs.invalidCount() != 0 {
		t.Fatalf("invalid = %d, want 0: a 400 never proves a result invalid", obs.invalidCount())
	}
	_, dropped, _, failed := obs.snapshot()
	if dropped != 0 || failed != 2 {
		t.Fatalf("dropped = %d, failed = %d, want 0 and 2", dropped, failed)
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

// AC-12: a viewer that rejects the static client token and later accepts it gets
// every retained entry in order, without restarting the prober and without any
// token reload.
func TestTokenRejectionThenAcceptanceDeliversRetainedEntriesInOrder(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var mu sync.Mutex
			var retained []int
			var auths []string
			var client *Client
			v := &scriptedViewer{answer: func(n int, w http.ResponseWriter) bool {
				if n <= 2 {
					// Nothing may be acknowledged while the token is rejected: the
					// failed group and the unsent tail both stay queued.
					mu.Lock()
					retained = append(retained, client.Queued())
					mu.Unlock()
					http.Error(w, "unauthorized", status)
					return false
				}
				return true
			}}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				mu.Lock()
				auths = append(auths, req.Header.Get("Authorization"))
				mu.Unlock()
				v.handler().ServeHTTP(w, req)
			}))
			defer srv.Close()

			obs := &fakeObserver{}
			c := newClient(t, srv.URL, obs, func(cfg *Config) {
				cfg.Token = "static-client-token"
				cfg.Interval = 20 * time.Millisecond
				cfg.MinBackoff = 10 * time.Millisecond
				cfg.MaxBackoff = 30 * time.Millisecond
			})
			mu.Lock()
			client = c
			mu.Unlock()

			at := time.Now().UTC().Truncate(time.Second)
			c.Enqueue(testResult("api", at))
			c.Enqueue(testResult("api", at))
			c.Enqueue(testResult("api", at.Add(time.Second)))

			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() { defer close(done); c.Run(ctx) }()
			defer func() { cancel(); <-done }()

			waitFor(t, "all three entries", func() bool { return v.deliveredResults() >= 3 })
			waitFor(t, "an empty queue", func() bool { return c.Queued() == 0 })

			mu.Lock()
			gotRetained := append([]int(nil), retained...)
			mu.Unlock()
			if len(gotRetained) != 2 || gotRetained[0] != 3 || gotRetained[1] != 3 {
				t.Fatalf("queue depth while the token was rejected = %v, want the 3 retained entries on both attempts", gotRetained)
			}
			batches := v.accepted()
			assertNoRepeatedKey(t, batches)
			var got []time.Time
			for _, b := range batches {
				for _, r := range b.Results {
					got = append(got, r.At)
				}
			}
			want := []time.Time{at, at, at.Add(time.Second)}
			if len(got) != len(want) {
				t.Fatalf("delivered %d results, want %d: retained entries must arrive once each", len(got), len(want))
			}
			for i := range want {
				if !got[i].Equal(want[i]) {
					t.Fatalf("delivered %v, want %v in queue order", got, want)
				}
			}
			mu.Lock()
			seen := append([]string(nil), auths...)
			mu.Unlock()
			for i, auth := range seen {
				if auth != "Bearer static-client-token" {
					t.Fatalf("request %d carried %q, want the same static token on every attempt", i, auth)
				}
			}
			if obs.invalidCount() != 0 || obs.droppedCount() != 0 {
				t.Fatalf("invalid = %d, dropped = %d, want 0 and 0", obs.invalidCount(), obs.droppedCount())
			}
			_, _, _, failed := obs.snapshot()
			if failed < 2 {
				t.Fatalf("failed = %d, want at least the 2 rejected attempts", failed)
			}
		})
	}
}
