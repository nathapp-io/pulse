package store

import (
	"context"
	"pulse/internal/alerting"
	"pulse/internal/model"
	"testing"
	"time"
)

func claim(t *testing.T, s *sqliteStore, at time.Time) *alerting.Delivery {
	t.Helper()
	d, err := s.Claim(context.Background(), at)
	if err != nil {
		t.Fatal(err)
	}
	return d
}
func finish(t *testing.T, s *sqliteStore, d *alerting.Delivery, o alerting.Outcome, at time.Time) {
	t.Helper()
	if d == nil {
		t.Fatal("missing delivery")
	}
	if err := s.Finish(context.Background(), *d, o, at); err != nil {
		t.Fatal(err)
	}
}
func TestDeliveryIndependentCooldownAndRecovery(t *testing.T) {
	s, cfg, now := alertFixture(t)
	ingestAlert(t, s, evidence(now, "DOWN"), now)
	a := claim(t, s, now)
	if a == nil || a.Channel != "ops" {
		t.Fatal(a)
	}
	finish(t, s, a, alerting.Outcome{Class: alerting.Accepted}, now)
	b := claim(t, s, now)
	finish(t, s, b, alerting.Outcome{Class: alerting.Retryable, RetryAfter: 2 * time.Minute}, now)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	opened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s = opened.(*sqliteStore)
	defer func() { _ = s.Close() }()
	if d := claim(t, s, now.Add(time.Minute)); d != nil {
		t.Fatal(d)
	}
	b = claim(t, s, now.Add(2*time.Minute))
	if b == nil || b.Channel != "pager" || b.Attempt != 2 {
		t.Fatal(b)
	}
	finish(t, s, b, alerting.Outcome{Class: alerting.Accepted}, now.Add(2*time.Minute))
	if d := claim(t, s, now.Add(16*time.Minute)); d != nil {
		t.Fatal(d)
	}
	d := claim(t, s, now.Add(17*time.Minute))
	if d == nil || d.Message.Kind != "reminder" || d.Channel != "pager" {
		t.Fatal(d)
	}
	at := now.Add(18 * time.Minute)
	ingestAlert(t, s, evidence(at, "UP"), at)
	finish(t, s, d, alerting.Outcome{Class: alerting.Accepted}, at)
	for i := 0; i < 2; i++ {
		d := claim(t, s, at)
		if d == nil || d.Message.Kind != "recovery" {
			t.Fatal(d)
		}
		finish(t, s, d, alerting.Outcome{Class: alerting.Accepted}, at)
	}
	if d := claim(t, s, at); d != nil {
		t.Fatal(d)
	}
}
func TestDeliveryMaintenanceAndStale(t *testing.T) {
	s, _, now := alertFixture(t)
	b := evidence(now, "DOWN")
	*b.Targets[0].MaintenanceWindows = []model.MaintenanceWindow{{From: now.Add(time.Minute), To: now.Add(3 * time.Minute)}}
	ingestAlert(t, s, b, now)
	if d := claim(t, s, now.Add(2*time.Minute)); d != nil {
		t.Fatal(d)
	}
	if d := claim(t, s, now.Add(4*time.Minute)); d != nil {
		t.Fatal(d)
	}
	at := now.Add(5 * time.Minute)
	ingestAlert(t, s, evidence(at, "DOWN"), at)
	if d := claim(t, s, at); d == nil {
		t.Fatal("fresh DOWN must release hold")
	}
	stale := at.Add(2 * time.Hour)
	d := claim(t, s, stale)
	if d == nil || d.Message.Target != "" {
		t.Fatal(d)
	}
}
func TestDeliveryClosedUnknownAndFence(t *testing.T) {
	s, _, now := alertFixture(t)
	ingestAlert(t, s, evidence(now, "DOWN"), now)
	old := claim(t, s, now)
	if old == nil {
		t.Fatal("missing claim")
	}
	at := now.Add(time.Minute)
	ingestAlert(t, s, evidence(at, "UP"), at)
	if d := claim(t, s, at); d != nil {
		t.Fatal(d)
	}
	finish(t, s, old, alerting.Outcome{Class: alerting.Accepted}, at)
	if d := claim(t, s, at); d != nil {
		t.Fatal("expired claim resurrected recovery", d)
	}
}
