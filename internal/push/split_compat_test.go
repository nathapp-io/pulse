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
