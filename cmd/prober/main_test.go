package main

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"pulse/internal/config"
	"pulse/internal/metrics"
	"pulse/internal/probe"
	"pulse/internal/state"
)

const proberConfig = `
prober:
  name: p
defaults:
  interval: 2s
  timeout: 1s
probes:
  - name: a
    type: http
    url: http://127.0.0.1:1/ok
`

func parseConfig(t *testing.T, yaml string) *config.File {
	t.Helper()
	f, err := config.Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	return f
}

func TestReloadPreservesUnchangedTargets(t *testing.T) {
	first, err := buildTargets(parseConfig(t, proberConfig), nil)
	if err != nil {
		t.Fatalf("buildTargets: %v", err)
	}

	// Put the target into DOWN with some recorded history.
	now := time.Now()
	first["a"].machine.Observe(false, now)
	first["a"].machine.Observe(false, now)
	first["a"].buckets.Record(false, now)

	// Reload with identical configuration.
	second, err := buildTargets(parseConfig(t, proberConfig), first)
	if err != nil {
		t.Fatalf("buildTargets on reload: %v", err)
	}
	if second["a"] != first["a"] {
		t.Fatal("an unchanged target must reuse its runtime (state and uptime would otherwise reset)")
	}

	got, _ := second["a"].machine.Snapshot()
	if got != state.Down {
		t.Fatalf("state after reload = %s, want %s", got, state.Down)
	}
	if ratio := second["a"].buckets.Ratio(time.Hour); ratio != 0 {
		t.Fatalf("uptime ratio after reload = %v, want the pre-reload history preserved", ratio)
	}
}

func TestReloadRebuildsChangedTargets(t *testing.T) {
	first, err := buildTargets(parseConfig(t, proberConfig), nil)
	if err != nil {
		t.Fatalf("buildTargets: %v", err)
	}
	first["a"].machine.Observe(false, time.Now())
	first["a"].machine.Observe(false, time.Now())

	changed := `
prober:
  name: p
defaults:
  interval: 5s
  timeout: 1s
probes:
  - name: a
    type: http
    url: http://127.0.0.1:1/ok
`
	second, err := buildTargets(parseConfig(t, changed), first)
	if err != nil {
		t.Fatalf("buildTargets: %v", err)
	}
	if second["a"] == first["a"] {
		t.Fatal("a target whose configuration changed must be rebuilt")
	}
	if got, _ := second["a"].machine.Snapshot(); got != state.Unknown {
		t.Fatalf("rebuilt target state = %s, want %s", got, state.Unknown)
	}
}

func TestBuildTargetsRejectsInvalidProbe(t *testing.T) {
	// icmp is accepted by config validation but has no prober yet.
	cfg := parseConfig(t, `
prober:
  name: p
probes:
  - name: gateway
    type: icmp
    address: 192.0.2.1
`)
	if _, err := buildTargets(cfg, nil); err == nil {
		t.Fatal("expected buildTargets to reject an unimplemented probe type")
	}
}

// A result taken inside a declared window must travel to the viewer flagged, while
// the raw failure stays a failure: the schedule is a presentation concern, history
// is not.
func TestToModelResultCarriesMaintenance(t *testing.T) {
	res := probe.Result{
		Target:     "api",
		Group:      "web",
		Type:       "http",
		At:         time.Unix(1000, 0).UTC(),
		OK:         false,
		ErrorClass: probe.ClassConnectRefused,
		Error:      "connection refused",
		DurationMS: 3,
	}

	planned := toModelResult(res, state.Down, true)
	if !planned.Maintenance {
		t.Fatal("maintenance flag was not carried to the viewer")
	}
	if planned.OK {
		t.Fatal("maintenance rewrote the raw result to OK")
	}
	if planned.State != string(state.Down) {
		t.Fatalf("state = %q, want the damped state %q", planned.State, state.Down)
	}

	normal := toModelResult(res, state.Down, false)
	if normal.Maintenance {
		t.Fatal("a result outside a window was flagged as maintenance")
	}
}

func TestInMaintenanceWindow(t *testing.T) {
	p := config.Probe{
		Name: "api",
		Maintenance: []config.Window{{
			From: time.Unix(1000, 0),
			To:   time.Unix(2000, 0),
		}},
	}
	if p.InMaintenance(time.Unix(500, 0)) {
		t.Fatal("time before the window counted as maintenance")
	}
	if !p.InMaintenance(time.Unix(1500, 0)) {
		t.Fatal("time inside the window did not count as maintenance")
	}
	if p.InMaintenance(time.Unix(2500, 0)) {
		t.Fatal("time after the window counted as maintenance")
	}
}

func TestPrepareReloadRejectsMixedEdits(t *testing.T) {
	startup := parseConfig(t, proberConfig)
	originalHash := startup.SourceHash
	current, err := buildTargets(startup, nil)
	if err != nil {
		t.Fatal(err)
	}
	next := parseConfig(t, strings.Replace(proberConfig, "name: a", "name: b", 1))
	next.Viewer.URL = "https://viewer.example"
	next.Prober.Name = "other"
	replacement, err := prepareReload(startup, next, current)
	if err == nil || !strings.Contains(err.Error(), "viewer.url") || !strings.Contains(err.Error(), "prober.name") || replacement != nil {
		t.Fatalf("expected restart-only fields, got %v", err)
	}
	if current["a"] == nil || current["b"] != nil || startup.SourceHash != originalHash {
		t.Fatal("rejected reload changed accepted configuration")
	}
	next.Viewer, next.Prober = startup.Viewer, startup.Prober
	replacement, err = prepareReload(startup, next, current)
	if err != nil || replacement["b"] == nil || replacement["a"] != nil {
		t.Fatalf("target-only reload failed: %v", err)
	}
}

func TestReloadPrunesObsoleteMetrics(t *testing.T) {
	m := metrics.New()
	previous := make(map[string]*targetRuntime)
	for _, name := range []string{"removed", "regrouped", "retyped", "kept"} {
		previous[name] = &targetRuntime{cfg: config.Probe{Name: name, Group: "old", Type: "http"}}
		r := probe.Result{Target: name, Group: "old", Type: "http", OK: true, At: time.Now(), TLSExpiry: time.Now(), PhaseMS: map[probe.Phase]int64{"total": 10, "dns": 1}}
		m.Observe(r)
		r.OK = false
		r.ErrorClass = probe.ClassError
		m.Observe(r)
		m.SetUptime(name, "old", "1h", 0.5)
		m.SetUptime(name, "old", "24h", 0.8)
	}
	next := map[string]*targetRuntime{
		"regrouped": {cfg: config.Probe{Name: "regrouped", Group: "new", Type: "http"}},
		"retyped":   {cfg: config.Probe{Name: "retyped", Group: "old", Type: "tcp"}},
		"kept":      previous["kept"],
	}
	pruneTargetMetrics(m, previous, next)
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
	kept := 0
	for _, line := range strings.Split(w.Body.String(), "\n") {
		if !strings.HasPrefix(line, "probe_") {
			continue
		}
		if !strings.Contains(line, `target="kept"`) {
			t.Errorf("stale series: %s", line)
			continue
		}
		kept++
	}
	// Five single series, two phases and two uptime windows.
	if kept != 9 {
		t.Errorf("kept %d series, want 9", kept)
	}
}
