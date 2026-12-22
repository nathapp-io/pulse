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

// attempts reports how many requests the viewer has received, accepted or not.
func (v *scriptedViewer) attempts() int {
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
