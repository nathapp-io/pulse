package push

import (
	"testing"
	"time"

	"pulse/internal/model"
)

// AC-5: an entry the overflow loop already evicted is acknowledged without
// removing any other entry on its behalf, and reports zero removals.
func TestAckOfAnEvictedEntryRemovesNothing(t *testing.T) {
	obs := &fakeObserver{}
	c := newClient(t, "http://127.0.0.1:1", obs, func(cfg *Config) { cfg.QueueSize = 2 })

	base := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("api", base))                  // seq 1
	c.Enqueue(testResult("api", base.Add(time.Second))) // seq 2
	snapshot := snapshotQueue(c)                        // what a flush would have sent

	c.Enqueue(testResult("api", base.Add(2*time.Second))) // seq 3, evicts seq 1
	if got := c.Dropped(); got != 1 {
		t.Fatalf("Dropped() = %d, want the 1 overflow eviction", got)
	}

	// The request carried seq 1 and seq 2; only seq 2 is still queued.
	removed := c.ack([]uint64{snapshot[0].seq, snapshot[1].seq})
	if removed != 1 {
		t.Fatalf("ack removed %d entries, want 1: only seq 2 was still queued", removed)
	}
	survivors := snapshotQueue(c)
	if len(survivors) != 1 || survivors[0].seq != snapshot[0].seq+2 {
		t.Fatalf("survivors = %+v, want only the entry enqueued after the snapshot", survivors)
	}

	// Acknowledging the evicted seq on its own removes nothing and reports zero.
	if removed := c.ack([]uint64{snapshot[0].seq}); removed != 0 {
		t.Fatalf("ack of the evicted seq removed %d entries, want 0", removed)
	}
	if got := c.Queued(); got != 1 {
		t.Fatalf("queued = %d, want the 1 surviving entry untouched", got)
	}
	if got := obs.droppedCount(); got != 1 {
		t.Fatalf("observer dropped = %d, want 1: acknowledgement must not count a drop", got)
	}
	if got := obs.invalidCount(); got != 0 {
		t.Fatalf("invalid = %d, want 0", got)
	}
}

// AC-7: ack removes exactly the sequence numbers it is given even when they are
// not contiguous in the queue, and keeps the remaining entries in order.
func TestAckRemovesExactlyTheGivenNonContiguousSeqs(t *testing.T) {
	c := newClient(t, "http://127.0.0.1:1", nil, nil)

	base := time.Now().UTC().Truncate(time.Second)
	for i := 0; i < 5; i++ {
		c.Enqueue(testResult("api", base.Add(time.Duration(i)*time.Second)))
	}
	queued := snapshotQueue(c)
	if len(queued) != 5 {
		t.Fatalf("queue = %d entries, want 5", len(queued))
	}

	// The request carried the 1st, 3rd and 5th entries: their seqs are not
	// contiguous in the queue at acknowledgement time.
	seqs := []uint64{queued[0].seq, queued[2].seq, queued[4].seq}
	if seqs[2] != seqs[0]+4 {
		t.Fatalf("seqs %v are not the non-contiguous set the test means to acknowledge", seqs)
	}

	if removed := c.ack(seqs); removed != 3 {
		t.Fatalf("ack removed %d entries, want 3", removed)
	}
	survivors := snapshotQueue(c)
	want := []uint64{queued[1].seq, queued[3].seq}
	if len(survivors) != len(want) {
		t.Fatalf("survivors = %+v, want the 2 entries that were not acknowledged", survivors)
	}
	for i := range want {
		if survivors[i].seq != want[i] {
			t.Fatalf("survivors = %+v, want seqs %v in that order", survivors, want)
		}
	}

	// The same acknowledgement again is a no-op: the entries are gone.
	if removed := c.ack(seqs); removed != 0 {
		t.Fatalf("second ack removed %d entries, want 0", removed)
	}
	if got := c.Queued(); got != 2 {
		t.Fatalf("queued = %d, want 2", got)
	}
}

// splitBatch cuts the snapshot into consecutive groups, opening a new group at
// the entry whose model key already appears in the current one. No entry is
// dropped, coalesced or reordered.
func TestSplitBatchGroupsConsecutiveRepeats(t *testing.T) {
	base := time.Now().UTC().Truncate(time.Second)
	mk := func(seq uint64, target string, at time.Time) entry {
		return entry{seq: seq, r: model.Result{Target: target, At: at}}
	}
	seqsOf := func(groups [][]entry) [][]uint64 {
		out := make([][]uint64, 0, len(groups))
		for _, g := range groups {
			seqs := make([]uint64, 0, len(g))
			for _, e := range g {
				seqs = append(seqs, e.seq)
			}
			out = append(out, seqs)
		}
		return out
	}

	cases := []struct {
		name     string
		snapshot []entry
		want     [][]uint64
	}{
		{name: "empty", snapshot: nil, want: nil},
		{name: "one entry", snapshot: []entry{mk(1, "api", base)}, want: [][]uint64{{1}}},
		{
			name:     "distinct keys stay in one group",
			snapshot: []entry{mk(1, "api", base), mk(2, "db", base), mk(3, "api", base.Add(time.Second))},
			want:     [][]uint64{{1, 2, 3}},
		},
		{
			name:     "a repeat opens a new group",
			snapshot: []entry{mk(1, "api", base), mk(2, "api", base), mk(3, "api", base.Add(time.Second))},
			want:     [][]uint64{{1}, {2, 3}},
		},
		{
			name:     "every entry repeats the previous one",
			snapshot: []entry{mk(1, "api", base), mk(2, "api", base), mk(3, "api", base)},
			want:     [][]uint64{{1}, {2}, {3}},
		},
		{
			name:     "the repeat only matters inside the current group",
			snapshot: []entry{mk(1, "api", base), mk(2, "api", base), mk(3, "db", base), mk(4, "api", base)},
			want:     [][]uint64{{1}, {2, 3}, {4}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := splitBatch(tc.snapshot)
			if len(got) != len(tc.want) {
				t.Fatalf("splitBatch = %v, want %v", seqsOf(got), tc.want)
			}
			total := 0
			for i, group := range got {
				if len(group) != len(tc.want[i]) {
					t.Fatalf("group %d = %v, want %v", i, seqsOf(got)[i], tc.want[i])
				}
				seen := make(map[model.ResultKey]struct{}, len(group))
				for j, e := range group {
					if e.seq != tc.want[i][j] {
						t.Fatalf("group %d = %v, want %v: entries must keep queue order", i, seqsOf(got)[i], tc.want[i])
					}
					if _, dup := seen[e.r.Key()]; dup {
						t.Fatalf("group %d repeats key %v", i, e.r.Key())
					}
					seen[e.r.Key()] = struct{}{}
					total++
				}
			}
			if total != len(tc.snapshot) {
				t.Fatalf("splitBatch kept %d entries, want all %d: nothing may be dropped", total, len(tc.snapshot))
			}
		})
	}
}
