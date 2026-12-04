// Package model defines the wire contract between probers and the viewer.
//
// It is deliberately separate from internal/probe: the probe package owns how a
// target is measured, this package owns what crosses the network and what the
// store persists.
package model

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// ProberInfo identifies the prober that produced a batch.
type ProberInfo struct {
	Name    string            `json:"name"`
	Version string            `json:"version"`
	Labels  map[string]string `json:"labels,omitempty"`
}

// TargetSpec is the configuration of one target as the prober sees it.
type MaintenanceWindow struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

func (w MaintenanceWindow) Contains(at time.Time) bool { return !at.Before(w.From) && at.Before(w.To) }

const InventoryFeatureHeader = "Pulse-Inventory-Features"
const WindowFeature = "maintenance-windows"

type TargetSpec struct {
	MaintenanceWindows *[]MaintenanceWindow `json:"maintenance_windows,omitempty"`
	Name               string               `json:"name"`
	Group              string               `json:"group"`
	Type               string               `json:"type"`
}

// Result is one probe execution.
//
// State carries the prober's damped state (UP/DOWN/UNKNOWN) after this
// observation, so flap damping lives in exactly one place: the prober.
type Result struct {
	Target     string           `json:"target"`
	At         time.Time        `json:"at"`
	OK         bool             `json:"ok"`
	State      string           `json:"state,omitempty"`
	DurationMS int64            `json:"duration_ms"`
	PhaseMS    map[string]int64 `json:"phase_ms,omitempty"`
	StatusCode int              `json:"status_code,omitempty"`
	ErrorClass string           `json:"error_class"`
	Error      string           `json:"error,omitempty"`
	TLSExpiry  *time.Time       `json:"tls_expiry,omitempty"`
	// Maintenance marks a result taken while the target was inside one of its
	// maintenance windows. The raw OK stays truthful; the flag lets the viewer
	// stop counting the target as DOWN without rewriting history.
	Maintenance bool `json:"maintenance,omitempty"`
}

// Batch is one push from a prober: the full target list plus new results.
type Batch struct {
	Prober     ProberInfo `json:"prober"`
	ConfigHash string     `json:"config_hash,omitempty"`
	// InventoryRevision orders target declarations from this prober independently
	// of result timestamps. Zero identifies a sender using the legacy protocol.
	InventoryRevision int64 `json:"inventory_revision,omitempty"`
	// Targets is authoritative when non-nil, including an explicit empty list.
	// Keep [] distinct from null (or an omitted field) on the wire.
	Targets []TargetSpec `json:"targets"`
	Results []Result     `json:"results"`
}

// MaxBatchResults bounds a single push, so one bad client cannot exhaust memory.
const MaxBatchResults = 5000

// Validate rejects a batch the viewer must not store.
func (b Batch) Validate() error {
	var errs []error
	if strings.TrimSpace(b.Prober.Name) == "" {
		errs = append(errs, errors.New("prober.name is required"))
	}
	if b.InventoryRevision < 0 || (b.InventoryRevision != 0 && b.Targets == nil) {
		errs = append(errs, errors.New("inventory_revision must be positive and accompany a targets list when used"))
	}
	if len(b.Results) == 0 && b.InventoryRevision <= 0 {
		errs = append(errs, errors.New("empty results require a versioned inventory declaration"))
	}
	if len(b.Results) > MaxBatchResults {
		errs = append(errs, fmt.Errorf("results must not exceed %d per batch", MaxBatchResults))
	}

	for _, t := range b.Targets {
		if t.MaintenanceWindows != nil {
			for _, w := range *t.MaintenanceWindows {
				if w.From.IsZero() || !w.To.After(w.From) {
					errs = append(errs, errors.New("invalid maintenance window"))
					break
				}
			}
		}
	}
	seen := make(map[string]struct{}, len(b.Results))
	for i, r := range b.Results {
		if strings.TrimSpace(r.Target) == "" {
			errs = append(errs, fmt.Errorf("results[%d]: target is required", i))
			continue
		}
		if r.At.IsZero() {
			errs = append(errs, fmt.Errorf("results[%d] (%s): at is required", i, r.Target))
		}
		key := r.Target + "\x00" + fmt.Sprint(r.At.UnixNano())
		if _, dup := seen[key]; dup {
			errs = append(errs, fmt.Errorf("results[%d] (%s): duplicate (target, at) in the batch", i, r.Target))
		}
		seen[key] = struct{}{}
	}

	return errors.Join(errs...)
}

// KnownStates are the states a prober may report.
var KnownStates = map[string]struct{}{
	"UNKNOWN": {},
	"UP":      {},
	"DOWN":    {},
}

// NormalizeState maps anything unexpected to UNKNOWN rather than trusting input.
func NormalizeState(s string) string {
	if _, ok := KnownStates[s]; ok {
		return s
	}
	return "UNKNOWN"
}
