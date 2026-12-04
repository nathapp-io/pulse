package store

import (
	"pulse/internal/alerting"
	"testing"
	"time"
)

func TestSupersededSendStillOwnsBotThrottle(t *testing.T) {
	s, _, now := alertFixture(t)
	s.cfg.AlertPolicy.Routes = s.cfg.AlertPolicy.Routes[:1]
	ingestAlert(t, s, evidence(now, "DOWN"), now)
	finish(t, s, claim(t, s, now), alerting.Outcome{Class: alerting.Accepted}, now)
	recovered := now.Add(time.Second)
	ingestAlert(t, s, evidence(recovered, "UP"), recovered)
	old := claim(t, s, recovered)
	if old == nil || old.Message.Kind != "recovery" {
		t.Fatal(old)
	}
	next := recovered.Add(time.Second)
	ingestAlert(t, s, evidence(next, "DOWN"), next)
	if d := claim(t, s, next); d != nil {
		t.Fatal("successor overtook in-flight recovery", d)
	}
	finish(t, s, old, alerting.Outcome{Class: alerting.Retryable, RetryAfter: time.Minute, BotLimited: true}, next)
	if d := claim(t, s, next.Add(59*time.Second)); d != nil {
		t.Fatal("lost bot-wide throttle", d)
	}
	d := claim(t, s, next.Add(time.Minute))
	if d == nil || d.Message.Kind != "outage" || d.Message.IncidentID == old.Message.IncidentID {
		t.Fatal(d)
	}
}
