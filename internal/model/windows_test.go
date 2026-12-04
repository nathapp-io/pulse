package model

import (
	"encoding/json"
	"testing"
	"time"
)

func TestMaintenanceInventory(t *testing.T) {
	now := time.Now().UTC()
	w := MaintenanceWindow{From: now, To: now.Add(time.Minute)}
	if !w.Contains(now) || w.Contains(w.To) {
		t.Fatal("window bounds")
	}
	list := []MaintenanceWindow{w}
	b := Batch{Prober: ProberInfo{Name: "test"}, InventoryRevision: 1, Targets: []TargetSpec{{Name: "t", MaintenanceWindows: &list}}}
	raw, _ := json.Marshal(b)
	var back Batch
	if err := json.Unmarshal(raw, &back); err != nil || back.Validate() != nil || len(*back.Targets[0].MaintenanceWindows) != 1 {
		t.Fatal(string(raw), err)
	}
	list[0].To = now
	if b.Validate() == nil {
		t.Fatal("accepted empty window")
	}
}
