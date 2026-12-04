package store

import (
	"pulse/internal/model"
	"testing"
	"time"
)

func TestReconnectWithBacklogInsideSilentPeriod(t *testing.T) {
	s, _, now := alertFixture(t)
	ingestAlert(t, s, evidence(now, "UP"), now)
	reconnect := now.Add(3 * time.Hour)
	delayed := evidence(now.Add(2*time.Hour), "DOWN")
	ingestAlert(t, s, delayed, reconnect)
	if d := claim(t, s, reconnect); d != nil {
		t.Fatal("historical sample became a current outage", d)
	}
	fresh := reconnect.Add(time.Second)
	ingestAlert(t, s, evidence(fresh, "DOWN"), fresh)
	if d := claim(t, s, fresh); d == nil || d.Message.Target != "db" {
		t.Fatal("fresh result should alert", d)
	}
}

func TestWindowRemovedBeforeNewTargetSample(t *testing.T) {
	s, _, now := alertFixture(t)
	b := evidence(now, "DOWN")
	*b.Targets[0].MaintenanceWindows = []model.MaintenanceWindow{{From: now.Add(time.Minute), To: now.Add(3 * time.Minute)}}
	ingestAlert(t, s, b, now)
	if d := claim(t, s, now.Add(2*time.Minute)); d != nil {
		t.Fatal(d)
	}
	at := now.Add(4 * time.Minute)
	heartbeat := evidence(at, "UP")
	heartbeat.Results = nil
	ingestAlert(t, s, heartbeat, at)
	if d := claim(t, s, at); d != nil {
		t.Fatal("schedule reload released an old outage", d)
	}
}
