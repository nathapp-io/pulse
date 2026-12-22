package store

import (
	"pulse/internal/alerting"
	"pulse/internal/model"
	"testing"
	"time"
)

func TestDeliveryRouteChanges(t *testing.T) {
	s, cfg, now := alertFixture(t)
	ingestAlert(t, s, evidence(now, "DOWN"), now)
	first := claim(t, s, now)
	finish(t, s, first, alerting.Outcome{Class: alerting.Accepted}, now)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.AlertPolicy.Routes[0].Destination = "new-chat"
	cfg.AlertPolicy.Routes = append(cfg.AlertPolicy.Routes, alerting.Route{Name: "third", Destination: "third", Bot: "third", SilencePeriod: time.Hour})
	st, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	s = st.(*sqliteStore)
	seen := map[string]bool{}
	for d := claim(t, s, now.Add(time.Minute)); d != nil; d = claim(t, s, now.Add(time.Minute)) {
		if d.Message.Kind != "outage" || seen[d.Channel] {
			t.Fatal(d)
		}
		seen[d.Channel] = true
		finish(t, s, d, alerting.Outcome{Class: alerting.Accepted}, now.Add(time.Minute))
	}
	if len(seen) != 3 {
		t.Fatal("current destinations must receive a new opening only once:", seen)
	}
}
func TestScheduleOnlyHeartbeatNeedsFreshEvidence(t *testing.T) {
	s, _, now := alertFixture(t)
	old := evidence(now, "DOWN")
	old.Targets[0].MaintenanceWindows = nil
	ingestAlert(t, s, old, now)
	hb := evidence(now.Add(time.Minute), "UP")
	hb.Results = nil
	ingestAlert(t, s, hb, now.Add(time.Minute))
	if d := claim(t, s, now.Add(time.Minute)); d != nil {
		t.Fatal("legacy evidence escaped schedule gate", d)
	}
	at := now.Add(2 * time.Minute)
	ingestAlert(t, s, evidence(at, "DOWN"), at)
	if claim(t, s, at) == nil {
		t.Fatal("fresh evidence did not open incident")
	}
}
func TestDeliveryThrottleExpiryAndPermanentFailure(t *testing.T) {
	s, _, now := alertFixture(t)
	s.cfg.AlertPolicy.Routes[1].Bot = "shared"
	ingestAlert(t, s, evidence(now, "DOWN"), now)
	d := claim(t, s, now)
	if next := claim(t, s, now); next != nil {
		t.Fatal("same bot in flight", next)
	}
	finish(t, s, d, alerting.Outcome{Class: alerting.Retryable, BotLimited: true, RetryAfter: 7 * time.Minute}, now)
	if next := claim(t, s, now.Add(6*time.Minute)); next != nil {
		t.Fatal(next)
	}
	later := now.Add(7 * time.Minute)
	for i := 0; i < 2; i++ {
		next := claim(t, s, later)
		finish(t, s, next, alerting.Outcome{Class: alerting.Permanent, Reason: "bad_chat"}, later)
	}
	if next := claim(t, s, now.Add(20*time.Minute)); next != nil {
		t.Fatal("terminal event revived", next)
	}
}
func TestDeliveryDeadline(t *testing.T) {
	s, _, now := alertFixture(t)
	s.cfg.AlertPolicy.StaleAfter = 48 * time.Hour
	ingestAlert(t, s, evidence(now, "DOWN"), now)
	d := claim(t, s, now.Add(24*time.Hour))
	if d == nil || !d.Expired {
		t.Fatal(d)
	}
}
func TestStaleHeartbeatAndSupersededRecovery(t *testing.T) {
	s, _, now := alertFixture(t)
	ingestAlert(t, s, evidence(now, "DOWN"), now)
	finish(t, s, claim(t, s, now), alerting.Outcome{Class: alerting.Accepted}, now)
	stale := now.Add(2 * time.Hour)
	hb := evidence(stale, "UP")
	hb.Results = []model.Result{{At: now.Add(-time.Minute), Target: "db", State: "UP"}}
	ingestAlert(t, s, hb, stale)
	if d := claim(t, s, stale); d != nil {
		t.Fatal("heartbeat resumed target", d)
	}
	at := stale.Add(time.Minute)
	ingestAlert(t, s, evidence(at, "UP"), at)
	at = at.Add(time.Second)
	ingestAlert(t, s, evidence(at, "DOWN"), at)
	if d := claim(t, s, at); d == nil || d.Message.Kind != "outage" {
		t.Fatal("obsolete recovery", d)
	}
}
