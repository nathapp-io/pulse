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
	t.Cleanup(func() { s.Close() })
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
	s.db.QueryRow("select count(*) from results").Scan(&n)
	if n != 0 {
		t.Fatal("partial commit")
	}
	s.db.Exec("drop trigger refuse")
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
