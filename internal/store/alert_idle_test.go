package store

import (
	"context"
	"testing"
	"time"
)

func TestStableOutageDoesNotAllocateMoreIncidentIDs(t *testing.T) {
	s, _, now := alertFixture(t)
	ingestAlert(t, s, evidence(now, "DOWN"), now)
	for i := 1; i <= 4; i++ {
		if err := s.ReconcileAlerts(context.Background(), now.Add(time.Duration(i)*time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	var seq int
	if err := s.db.QueryRow("SELECT seq FROM sqlite_sequence WHERE name='alert_incident'").Scan(&seq); err != nil || seq != 1 {
		t.Fatal(seq, err)
	}
}
