package store

import (
	"context"
	"pulse/internal/alerting"
	"pulse/internal/model"
	"testing"
	"time"
)

func TestReactivationRejectsPreviouslyUnseenBacklog(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		s, _, now := alertFixture(t)
		initial := evidence(now, "UP")
		if legacy {
			initial.Targets[0].MaintenanceWindows = nil
		}
		ingestAlert(t, s, initial, now)
		if !legacy {
			removed := evidence(now.Add(time.Minute), "UP")
			removed.Targets = []model.TargetSpec{}
			removed.Results = nil
			ingestAlert(t, s, removed, now.Add(time.Minute))
		}
		at := now.Add(3 * time.Minute)
		again := evidence(at, "UP")
		again.Results = nil
		ingestAlert(t, s, again, at)
		later := at.Add(time.Second)
		backlog := evidence(later, "DOWN")
		backlog.Results[0].At = now.Add(30 * time.Second)
		ingestAlert(t, s, backlog, later)
		if d := claim(t, s, later); d != nil {
			t.Fatal("backlog reopened target", legacy, d)
		}
	}
}
func TestArchiveCancelsClosedRecovery(t *testing.T) {
	s, _, now := alertFixture(t)
	ingestAlert(t, s, evidence(now, "DOWN"), now)
	finish(t, s, claim(t, s, now), alerting.Outcome{Class: alerting.Accepted}, now)
	up := now.Add(time.Minute)
	ingestAlert(t, s, evidence(up, "UP"), up)
	d := claim(t, s, up)
	if d == nil || d.Message.Kind != "recovery" {
		t.Fatal(d)
	}
	finish(t, s, d, alerting.Outcome{Class: alerting.Retryable}, up)
	archived := up.Add(time.Minute)
	removed := evidence(archived, "UP")
	removed.Targets = []model.TargetSpec{}
	removed.Results = nil
	ingestAlert(t, s, removed, archived)
	if d := claim(t, s, archived); d != nil {
		t.Fatal("archived recovery escaped", d)
	}
}
func TestAlertEvidenceSurvivesRawPruning(t *testing.T) {
	s, _, now := alertFixture(t)
	s.cfg.Retention = time.Minute
	ingestAlert(t, s, evidence(now, "DOWN"), now)
	for i := 0; i < 2; i++ {
		finish(t, s, claim(t, s, now), alerting.Outcome{Class: alerting.Accepted}, now)
	}
	at := now.Add(16 * time.Minute)
	hb := evidence(at, "DOWN")
	hb.Results = nil
	ingestAlert(t, s, hb, at)
	if history, err := s.History(context.Background(), "edge", "db", now.Add(-time.Hour)); err != nil || len(history) != 0 {
		t.Fatal(history, err)
	}
	d := claim(t, s, at)
	if d == nil || d.Message.Kind != "reminder" || d.Channel != "pager" {
		t.Fatal(d)
	}
}
