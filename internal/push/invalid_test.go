package push

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"pulse/internal/model"
)

// deliveredResults counts the results the viewer stand-in accepted. The recorder
// is updated before the client reads its HTTP response, so this is also the
// earliest moment a batch's classification has completed.
func deliveredResults(r *recorder) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, b := range r.batches {
		n += len(b.Results)
	}
	return n
}

// AC-1: a queued result that fails model.Result.Validate() between valid
// samples is the only entry discarded, is counted once, and the valid samples
// still arrive in order - before and after later traffic.
func TestInvalidResultAmongValidSamplesIsDiscardedOnce(t *testing.T) {
	rec := &recorder{}
	srv := httptest.NewServer(rec.handler())
	defer srv.Close()

	obs := &fakeObserver{}
	c := newClient(t, srv.URL+"/api/v1/ingest", obs, func(cfg *Config) {
		cfg.Interval = 20 * time.Millisecond
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); c.Run(ctx) }()
	defer func() { cancel(); <-done }()

	base := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", base))
	// Between two valid samples: an unstorable one (no target). Retried forever
	// it would block every later result behind it.
	c.Enqueue(model.Result{At: base.Add(time.Second)})
	c.Enqueue(testResult("api", base.Add(2*time.Second)))

	waitFor(t, "the valid samples", func() bool { return deliveredResults(rec) >= 2 })

	if got := obs.invalidCount(); got != 1 {
		t.Fatalf("invalid = %d, want exactly 1: only the unstorable sample is discarded", got)
	}

	// Later valid traffic keeps flowing without restarting the prober.
	c.Enqueue(testResult("api", base.Add(3*time.Second)))
	waitFor(t, "the later sample", func() bool { return deliveredResults(rec) >= 3 })
	waitFor(t, "an empty queue", func() bool { return c.Queued() == 0 })

	if got := obs.invalidCount(); got != 1 {
		t.Fatalf("invalid = %d, want exactly 1 after the whole run", got)
	}
	_, dropped, _, failed := obs.snapshot()
	if dropped != 0 || failed != 0 {
		t.Fatalf("dropped = %d, failed = %d, want 0 and 0", dropped, failed)
	}

	var got []time.Time
	for _, b := range rec.all() {
		for _, r := range b.Results {
			if err := r.Validate(); err != nil {
				t.Fatalf("the viewer was sent an unstorable result %+v: %v", r, err)
			}
			got = append(got, r.At)
		}
	}
	want := []time.Time{base, base.Add(2 * time.Second), base.Add(3 * time.Second)}
	if len(got) != len(want) {
		t.Fatalf("delivered %d results (%v), want %d (%v)", len(got), got, len(want), want)
	}
	for i := range want {
		if !got[i].Equal(want[i]) {
			t.Fatalf("delivered order %v, want %v", got, want)
		}
	}
}

// AC-2: two queued results sharing (target, at) are individually valid, so
// neither is ever counted as invalid - that is a batch-level rule. They travel
// in separate requests, and both observations are kept.
func TestDuplicateKeyIsNeverDiscardedAsInvalid(t *testing.T) {
	rec := &recorder{}
	srv := httptest.NewServer(rec.handler())
	defer srv.Close()

	obs := &fakeObserver{}
	c := newClient(t, srv.URL, obs, nil)

	at := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", at))
	c.Enqueue(model.Result{Target: "api", At: at, OK: false, State: "DOWN", ErrorClass: "timeout", DurationMS: 7})
	// Control: an individually invalid result, so the test cannot pass by never
	// classifying anything.
	c.Enqueue(model.Result{Target: "api"})

	if err := c.flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}

	if got := obs.invalidCount(); got != 1 {
		t.Fatalf("invalid = %d, want 1: only the result without an instant is invalid, never a duplicate (target, at)", got)
	}
	batches := rec.all()
	if len(batches) != 2 {
		t.Fatalf("batches = %d, want 2: the shared key keeps the two results out of one request", len(batches))
	}
	if len(batches[0].Results) != 1 || len(batches[1].Results) != 1 {
		t.Fatalf("results per batch = %d and %d, want one each", len(batches[0].Results), len(batches[1].Results))
	}
	first, second := batches[0].Results[0], batches[1].Results[0]
	if first.Key() != second.Key() {
		t.Fatalf("keys %v and %v differ, want the shared (target, at)", first.Key(), second.Key())
	}
	if first.OK == second.OK {
		t.Fatalf("results %+v both report ok=%t, want both observations preserved", first, first.OK)
	}
	if got := c.Queued(); got != 0 {
		t.Fatalf("queued = %d, want 0 after both requests were accepted", got)
	}
}

// AC-3: a 400 from the viewer is not proof that a queued result is unstorable:
// nothing is counted invalid and the entries stay queued for the next attempt.
func TestViewer400NeverDiscardsQueuedResults(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "bad request", http.StatusBadRequest)
	}))
	defer srv.Close()

	obs := &fakeObserver{}
	c := newClient(t, srv.URL, obs, nil)

	base := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", base))
	c.Enqueue(testResult("api", base.Add(time.Second)))
	// Control: an individually invalid entry, discarded before the request.
	c.Enqueue(model.Result{At: base.Add(2 * time.Second)})

	for attempt := 1; attempt <= 2; attempt++ {
		if err := c.flush(context.Background()); err == nil {
			t.Fatalf("attempt %d: flush accepted a 400 response", attempt)
		}
		if got := obs.invalidCount(); got != 1 {
			t.Fatalf("attempt %d: invalid = %d, want 1: a 4xx never proves a result invalid", attempt, got)
		}
		if got := c.Queued(); got != 2 {
			t.Fatalf("attempt %d: queued = %d, want the 2 valid results retained", attempt, got)
		}
	}
	_, dropped, _, failed := obs.snapshot()
	if dropped != 0 || failed != 2 {
		t.Fatalf("dropped = %d, failed = %d, want 0 and 2", dropped, failed)
	}
}

// AC-4: auth errors, server errors and transport failures retain entries and
// never count them invalid.
func TestAuthServerAndTransportFailuresNeverDiscardQueuedResults(t *testing.T) {
	cases := []struct {
		name      string
		status    int
		transport bool
	}{
		{name: "401", status: http.StatusUnauthorized},
		{name: "403", status: http.StatusForbidden},
		{name: "500", status: http.StatusInternalServerError},
		{name: "transport", transport: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "nope", tc.status)
			}))
			url := srv.URL
			if tc.transport {
				// Nothing is listening: the push fails in the transport.
				srv.Close()
			} else {
				defer srv.Close()
			}

			obs := &fakeObserver{}
			c := newClient(t, url, obs, nil)

			base := time.Now().UTC().Truncate(time.Second)
			c.Enqueue(testResult("api", base))
			c.Enqueue(testResult("api", base.Add(time.Second)))
			// Control: an individually invalid entry, discarded before the request.
			c.Enqueue(model.Result{At: base.Add(2 * time.Second)})

			if err := c.flush(context.Background()); err == nil {
				t.Fatal("flush reported success for a failing viewer")
			}
			if got := obs.invalidCount(); got != 1 {
				t.Fatalf("invalid = %d, want 1: a delivery error never proves a result invalid", got)
			}
			if got := c.Queued(); got != 2 {
				t.Fatalf("queued = %d, want the 2 valid results retained", got)
			}
			_, dropped, _, failed := obs.snapshot()
			if dropped != 0 || failed != 1 {
				t.Fatalf("dropped = %d, failed = %d, want 0 and 1", dropped, failed)
			}
		})
	}
}
