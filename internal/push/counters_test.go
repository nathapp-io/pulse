package push

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"pulse/internal/metrics"
	"pulse/internal/model"
)

// scrapePushCounters reads the two push discard counters out of the metrics
// handler's Prometheus exposition, failing if either series is missing.
func scrapePushCounters(t *testing.T, m *metrics.Metrics) (dropped, invalid float64) {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	var seenDropped, seenInvalid bool
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		switch fields[0] {
		case "pulse_push_dropped_total":
			v, err := strconv.ParseFloat(fields[1], 64)
			if err != nil {
				t.Fatalf("parse pulse_push_dropped_total: %v", err)
			}
			dropped, seenDropped = v, true
		case "pulse_push_invalid_total":
			v, err := strconv.ParseFloat(fields[1], 64)
			if err != nil {
				t.Fatalf("parse pulse_push_invalid_total: %v", err)
			}
			invalid, seenInvalid = v, true
		}
	}
	if !seenDropped {
		t.Fatal("pulse_push_dropped_total missing from the scrape output")
	}
	if !seenInvalid {
		t.Fatal("pulse_push_invalid_total missing from the scrape output")
	}
	return dropped, invalid
}

// AC-9: scraped Prometheus counters show exactly one increment per discarded
// entry, whichever of overflow and invalid classification wins.
func TestPushCountersTrackOverflowAndInvalidDiscardSeparately(t *testing.T) {
	m := metrics.New()
	c := newClient(t, "http://127.0.0.1:1", m, func(cfg *Config) { cfg.QueueSize = 2 })

	// The two counters stay distinct: dropped remains overflow-only.
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		"# HELP pulse_push_dropped_total Results dropped because the push queue was full.",
		"# HELP pulse_push_invalid_total Results discarded because they were individually invalid (never a duplicate, a 4xx or a transport error).",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("scrape does not contain %q", want)
		}
	}

	if dropped, invalid := scrapePushCounters(t, m); dropped != 0 || invalid != 0 {
		t.Fatalf("baseline dropped = %v, invalid = %v, want 0 and 0", dropped, invalid)
	}

	// Two individually invalid entries fill the queue of size 2.
	c.Enqueue(model.Result{Target: "api"})  // invalid: no instant
	c.Enqueue(model.Result{At: time.Now()}) // invalid: no target
	snapshot := snapshotQueue(c)

	// Overflow wins for the first snapshotted entry.
	c.Enqueue(model.Result{At: time.Now()}) // evicts the head
	if dropped, invalid := scrapePushCounters(t, m); dropped != 1 || invalid != 0 {
		t.Fatalf("overflow evicting a snapshotted invalid entry: dropped = %v, invalid = %v, want +1 dropped and +0 invalid", dropped, invalid)
	}

	// Classification then removes only the entry still queued.
	if kept := c.discardInvalid(snapshot); len(kept) != 0 {
		t.Fatalf("kept = %d snapshot entries, want 0", len(kept))
	}
	if dropped, invalid := scrapePushCounters(t, m); dropped != 1 || invalid != 1 {
		t.Fatalf("after the discard: dropped = %v, invalid = %v, want 1 and 1", dropped, invalid)
	}

	// Classification wins outright for the last invalid entry.
	remaining := snapshotQueue(c)
	if len(remaining) != 1 {
		t.Fatalf("queue = %d entries, want the 1 third invalid entry", len(remaining))
	}
	if kept := c.discardInvalid(remaining); len(kept) != 0 {
		t.Fatalf("kept = %d entries, want 0", len(kept))
	}
	// Two invalid discards and one overflow eviction: nothing else was counted.
	if dropped, invalid := scrapePushCounters(t, m); dropped != 1 || invalid != 2 {
		t.Fatalf("total dropped = %v, invalid = %v, want 1 and 2 (two invalid discards, one overflow eviction)", dropped, invalid)
	}
	if got := c.Queued(); got != 0 {
		t.Fatalf("queued = %d, want 0", got)
	}
}

// AC-10: the discard diagnostic carries the target (bounded) and its instant,
// and nothing secret or unbounded.
func TestInvalidDiscardLogIsBoundedAndRedacted(t *testing.T) {
	rec := &recorder{}
	srv := httptest.NewServer(rec.handler())
	defer srv.Close()

	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	obs := &fakeObserver{}
	c := newClient(t, srv.URL, obs, func(cfg *Config) {
		cfg.Logger = logger
		cfg.Token = "bearer-secret-token-xyz"
	})

	at := time.Date(2025, 3, 4, 5, 6, 7, 0, time.UTC)
	longTarget := strings.Repeat("t", 300) + "TAIL"
	c.Enqueue(model.Result{Target: longTarget, Error: "response body: should-never-be-logged"}) // invalid: no instant
	c.Enqueue(model.Result{Target: "   ", At: at})                                              // invalid: blank target
	c.Enqueue(testResult("neighbour-target", at))                                               // valid

	if err := c.flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if got := obs.invalidCount(); got != 2 {
		t.Fatalf("invalid = %d, want 2", got)
	}

	out := buf.String()
	for _, want := range []string{
		"level=WARN",
		"at is required",
		"target is required",
		"at=2025-03-04T05:06:07Z",
		strings.Repeat("t", 128),
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("log does not contain %q:\n%s", want, out)
		}
	}
	for _, forbidden := range []string{
		strings.Repeat("t", 129),  // the target is bounded to 128 bytes ...
		"TAIL",                    // ... including its tail
		"bearer-secret-token-xyz", // the bearer token
		"should-never-be-logged",  // a response body / the result's error text
		"neighbour-target",        // other queue contents
		"duration_ms",             // the serialized payload
	} {
		if strings.Contains(out, forbidden) {
			t.Fatalf("log contains %q, want it redacted:\n%s", forbidden, out)
		}
	}
	if got := strings.Count(out, "level=WARN"); got != 2 {
		t.Fatalf("warn lines = %d, want one per discard:\n%s", got, out)
	}
	if len(out) > 1024 {
		t.Fatalf("log is %d bytes for 2 discards, want bounded output:\n%s", len(out), out)
	}
}

// AC-10: the 128-byte bound is a byte bound, but it never splits a multi-byte
// rune, so the diagnostic stays readable and valid UTF-8.
func TestInvalidDiscardLogKeepsMultiByteTargetValid(t *testing.T) {
	rec := &recorder{}
	srv := httptest.NewServer(rec.handler())
	defer srv.Close()

	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))

	obs := &fakeObserver{}
	c := newClient(t, srv.URL, obs, func(cfg *Config) { cfg.Logger = logger })

	// 100 three-byte runes: 300 bytes, so byte 128 lands inside a rune and the
	// longest whole-rune prefix that fits is 42 runes (126 bytes).
	target := strings.Repeat("日", 100)
	c.Enqueue(model.Result{Target: target}) // invalid: no instant

	if err := c.flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if got := obs.invalidCount(); got != 1 {
		t.Fatalf("invalid = %d, want 1", got)
	}

	out := buf.String()
	if !utf8.ValidString(out) {
		t.Fatalf("log is not valid UTF-8, the bound split a rune: %q", out)
	}
	if !strings.Contains(out, strings.Repeat("日", 42)) {
		t.Fatalf("log is missing the 42 whole runes that fit in 128 bytes:\n%s", out)
	}
	if strings.Contains(out, strings.Repeat("日", 43)) {
		t.Fatalf("log kept 43 runes (129 bytes), want the target bounded to at most 128 bytes:\n%s", out)
	}
}

// truncate is the bound the discard diagnostic relies on: at most n bytes, never
// half a rune.
func TestTruncateKeepsAtMostNbytesOnARuneBoundary(t *testing.T) {
	three := strings.Repeat("日", 3) // 9 bytes: runes at 0, 3 and 6
	cases := []struct {
		name string
		in   string
		n    int
		want string
	}{
		{name: "shorter than the bound", in: "abc", n: 8, want: "abc"},
		{name: "exactly the bound", in: "abcd", n: 4, want: "abcd"},
		{name: "ascii cut", in: "abcdef", n: 4, want: "abcd"},
		{name: "multi-byte cut inside a rune", in: three, n: 7, want: strings.Repeat("日", 2)},
		{name: "multi-byte cut on a boundary", in: three, n: 6, want: strings.Repeat("日", 2)},
		{name: "multi-byte cut before the first whole rune", in: three, n: 2, want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := truncate(tc.in, tc.n)
			if got != tc.want {
				t.Fatalf("truncate(%q, %d) = %q, want %q", tc.in, tc.n, got, tc.want)
			}
			if len(got) > tc.n {
				t.Fatalf("truncate(%q, %d) kept %d bytes, want at most %d", tc.in, tc.n, len(got), tc.n)
			}
			if !utf8.ValidString(got) {
				t.Fatalf("truncate(%q, %d) = %q, want a valid UTF-8 prefix", tc.in, tc.n, got)
			}
		})
	}
}
