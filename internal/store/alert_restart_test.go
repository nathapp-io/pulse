package store

import (
	"pulse/internal/alerting"
	"testing"
	"time"
)

func TestRestartPreservesBotWaitAndUncertainSend(t *testing.T) {
	s, cfg, now := alertFixture(t)
	cfg.AlertPolicy.Routes[1].Bot = "shared"
	ingestAlert(t, s, evidence(now, "DOWN"), now)
	first := claim(t, s, now)
	finish(t, s, first, alerting.Outcome{Class: alerting.Retryable, RetryAfter: 7 * time.Minute, BotLimited: true}, now)
	reopen := func() {
		t.Helper()
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		st, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		s = st.(*sqliteStore)
	}
	reopen()
	if d := claim(t, s, now.Add(6*time.Minute)); d != nil {
		t.Fatal("restart lost shared throttle", d)
	}
	at := now.Add(7 * time.Minute)
	inFlight := claim(t, s, at)
	if inFlight == nil {
		t.Fatal("no send after throttle expired")
	}
	// Crash after making the request, before storing Telegram's acknowledgment.
	reopen()
	defer func() { _ = s.Close() }()
	if d := claim(t, s, at.Add(5*time.Second)); d != nil {
		t.Fatal("another chat bypassed the durable claim", d)
	}
	up := at.Add(10 * time.Second)
	ingestAlert(t, s, evidence(up, "UP"), up)
	if d := claim(t, s, at.Add(31*time.Second)); d != nil {
		t.Fatal("unknown delivery produced a stale outage or standalone recovery", d)
	}
	var reason string
	if err := s.db.QueryRow("SELECT reason FROM alert_delivery WHERE id=?", inFlight.ID).Scan(&reason); err != nil || reason != "unknown" {
		t.Fatal(reason, err)
	}
}
