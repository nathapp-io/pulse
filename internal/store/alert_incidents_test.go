package store

import (
	"context"
	"path/filepath"
	"pulse/internal/alerting"
	"pulse/internal/model"
	"testing"
	"time"
)

func alertFixture(t *testing.T) (*sqliteStore, Config, time.Time) {
	t.Helper()
	cfg := Config{Kind: "sqlite", Path: filepath.Join(t.TempDir(), "alerts.db"), AlertPolicy: &alerting.Policy{Routes: []alerting.Route{{Name: "ops", Destination: "a", Bot: "shared", SilencePeriod: 2 * time.Hour}, {Name: "pager", Destination: "b", Bot: "other", SilencePeriod: 15 * time.Minute}}, StaleAfter: time.Hour}}
	s, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s.(*sqliteStore), cfg, time.Now().UTC().Truncate(time.Second)
}
func evidence(now time.Time, state string) model.Batch {
	ws := []model.MaintenanceWindow{}
	return model.Batch{Prober: model.ProberInfo{Name: "edge"}, InventoryRevision: now.UnixNano(), Targets: []model.TargetSpec{{Name: "db", MaintenanceWindows: &ws}}, Results: []model.Result{{Target: "db", At: now, State: state, OK: state == "UP"}}}
}
func ingestAlert(t *testing.T, s *sqliteStore, b model.Batch, at time.Time) {
	t.Helper()
	if _, err := s.Ingest(context.Background(), b, at); err != nil {
		t.Fatal(err)
	}
}
func TestAlertIncidentReplayAndRollback(t *testing.T) {
	s, _, now := alertFixture(t)
	b := evidence(now, "DOWN")
	if _, err := s.db.Exec("CREATE TRIGGER refuse BEFORE INSERT ON alert_delivery BEGIN SELECT RAISE(ABORT,'fixture'); END"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Ingest(context.Background(), b, now); err == nil {
		t.Fatal("expected rollback")
	}
	var n int
	if err := s.db.QueryRow("select count(*) from results").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatal("partial commit")
	}
	if _, err := s.db.Exec("drop trigger refuse"); err != nil {
		t.Fatal(err)
	}
	ingestAlert(t, s, b, now)
	ingestAlert(t, s, b, now)
	if err := s.db.QueryRow("select count(*) from alert_delivery").Scan(&n); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	ingestAlert(t, s, evidence(now.Add(time.Minute), "UP"), now.Add(time.Minute))
	ingestAlert(t, s, b, now.Add(2*time.Minute))
	if err := s.db.QueryRow("select count(*) from alert_incident where closed=0").Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}

func TestRecoveryAndNewOutageInOneBatch(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		s, _, start := alertFixture(t)
		ingestAlert(t, s, evidence(start, "DOWN"), start)
		old := claim(t, s, start)
		finish(t, s, old, alerting.Outcome{Class: alerting.Accepted}, start)
		end := start.Add(2 * time.Minute)
		b := evidence(end, "DOWN")
		up := evidence(start.Add(time.Minute), "UP").Results[0]
		b.Results = append(b.Results, up)
		if reverse {
			b.Results[0], b.Results[1] = b.Results[1], b.Results[0]
		}
		ingestAlert(t, s, b, end)
		ingestAlert(t, s, b, end)
		next := claim(t, s, end)
		if next == nil || next.Message.IncidentID == old.Message.IncidentID || next.Message.Kind != "outage" || next.Channel != old.Channel {
			t.Fatalf("same-batch recovery did not restart outage delivery: %+v", next)
		}
	}
}
