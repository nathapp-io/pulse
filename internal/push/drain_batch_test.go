package push

import (
	"context"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"pulse/internal/model"
)

// A successful capped flush must continue immediately with the remaining
// backlog, preserving delivery order and the caller's original deadline.
func TestDrainContinuesAcrossCappedBatches(t *testing.T) {
	v := &scriptedViewer{}
	srv := httptest.NewServer(v.handler())
	defer srv.Close()

	c := newClient(t, srv.URL, nil, func(cfg *Config) {
		cfg.MaxBatch = 2
		cfg.Timeout = 30 * time.Second
		// Successful batches must not wait for the interval or retry backoff.
		cfg.Interval = time.Hour
		cfg.MinBackoff = time.Hour
		cfg.MaxBackoff = time.Hour
	})
	recorder := &deadlineRecorder{base: c.hc.Transport}
	c.hc.Transport = recorder

	at := time.Now().UTC().Truncate(time.Second)
	var want []model.Result
	for i := 0; i < 5; i++ {
		r := testResult("api", at.Add(time.Duration(i)*time.Second))
		want = append(want, r)
		c.Enqueue(r)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	rep := c.Drain(ctx)
	if wantReport := (Report{Delivered: 5, Reason: "queue empty"}); rep != wantReport {
		t.Fatalf("report = %+v, want %+v", rep, wantReport)
	}
	if got := c.Queued(); got != 0 {
		t.Fatalf("queued = %d, want 0", got)
	}

	batches := v.accepted()
	if len(batches) != 3 {
		t.Fatalf("requests = %d, want 3 capped batches", len(batches))
	}
	assertNoRepeatedKey(t, batches)
	var got []model.Result
	for i, b := range batches {
		wantSize := []int{2, 2, 1}[i]
		if len(b.Results) != wantSize {
			t.Fatalf("request %d carried %d results, want %d", i, len(b.Results), wantSize)
		}
		got = append(got, b.Results...)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("delivered results = %+v, want %+v in queue order", got, want)
	}

	deadlines, missing := recorder.seen()
	if missing != 0 || len(deadlines) != 3 {
		t.Fatalf("recorded %d deadlines and %d unbounded requests, want 3 and 0", len(deadlines), missing)
	}
	for i, d := range deadlines {
		if !d.Equal(deadline) {
			t.Fatalf("request %d deadline = %s, want original %s", i, d, deadline)
		}
	}
}
