package model

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestResultValidateRequiresTarget(t *testing.T) {
	err := (Result{At: time.Now()}).Validate()
	if err == nil || !strings.Contains(err.Error(), "target is required") {
		t.Fatalf("Validate() error = %v, want target is required", err)
	}
}

func TestResultValidateRequiresAt(t *testing.T) {
	err := (Result{Target: "api"}).Validate()
	if err == nil || !strings.Contains(err.Error(), "at is required") {
		t.Fatalf("Validate() error = %v, want at is required", err)
	}
}

func TestResultValidateAcceptsValidResult(t *testing.T) {
	if err := (Result{Target: "api", At: time.Now()}).Validate(); err != nil {
		t.Fatalf("Validate() error = %v, want nil", err)
	}
}

func TestResultKeyUsesInstantAcrossLocations(t *testing.T) {
	utc := time.Date(2025, 2, 3, 4, 5, 6, 7, time.UTC)
	offset := time.FixedZone("offset", 5*60*60+30*60)
	local := utc.In(offset)
	if got, want := (Result{Target: "api", At: utc}).Key(), (Result{Target: "api", At: local}).Key(); got != want {
		t.Fatalf("keys differ for equal instants: %+v != %+v", got, want)
	}
}

func TestResultKeyDistinguishesNanosecondAndTarget(t *testing.T) {
	at := time.Date(2025, 2, 3, 4, 5, 6, 7, time.UTC)
	base := (Result{Target: "api", At: at}).Key()
	if base == (Result{Target: "api", At: at.Add(time.Nanosecond)}).Key() {
		t.Fatal("keys equal for timestamps one nanosecond apart")
	}
	if base == (Result{Target: "other", At: at}).Key() {
		t.Fatal("keys equal for different targets")
	}
}

func TestBatchValidatePrefixesEmptyTargetError(t *testing.T) {
	batch := Batch{Prober: ProberInfo{Name: "p"}, Results: []Result{{Target: "api", At: time.Now()}, {At: time.Now()}}}
	err := batch.Validate()
	if err == nil || !strings.Contains(err.Error(), "results[1]: target is required") {
		t.Fatalf("Validate() error = %v, want indexed target error", err)
	}
}

func TestBatchValidatePrefixesMissingAtError(t *testing.T) {
	batch := Batch{Prober: ProberInfo{Name: "p"}, Results: []Result{{Target: "api"}}}
	err := batch.Validate()
	if err == nil || !strings.Contains(err.Error(), "results[0] (api): at is required") {
		t.Fatalf("Validate() error = %v, want indexed at error", err)
	}
}

func TestBatchValidateRejectsDuplicateResultKeys(t *testing.T) {
	at := time.Now()
	first, second := Result{Target: "api", At: at, OK: true}, Result{Target: "api", At: at.In(time.FixedZone("other", 3600)), OK: false}
	if first.Validate() != nil || second.Validate() != nil {
		t.Fatal("test results must be individually valid")
	}
	batch := Batch{Prober: ProberInfo{Name: "p"}, Results: []Result{first, second}}
	err := batch.Validate()
	if err == nil || !strings.Contains(err.Error(), "duplicate (target, at) in the batch") {
		t.Fatalf("Validate() error = %v, want duplicate error", err)
	}
}

func TestBatchValidateStillRejectsEmptyUnversionedResults(t *testing.T) {
	batch := Batch{Prober: ProberInfo{Name: "p"}, Results: []Result{}}
	err := batch.Validate()
	if err == nil || !strings.Contains(err.Error(), "empty results require a versioned inventory declaration") {
		t.Fatalf("Validate() error = %v, want empty-results error", err)
	}
}

func TestBatchTargetDeclarationRoundTrip(t *testing.T) {
	for _, body := range []string{`{}`, `{"targets":null}`, `{"targets":[]}`} {
		var incoming Batch
		if err := json.Unmarshal([]byte(body), &incoming); err != nil {
			t.Fatal(err)
		}
		encoded, err := json.Marshal(incoming)
		if err != nil {
			t.Fatal(err)
		}
		var decoded Batch
		if err := json.Unmarshal(encoded, &decoded); err != nil {
			t.Fatal(err)
		}
		if wantNil := body != `{"targets":[]}`; (decoded.Targets == nil) != wantNil {
			t.Errorf("%s -> %s: targets %#v, want nil=%v", body, encoded, decoded.Targets, wantNil)
		}
	}
}

func TestValidateInventoryRevision(t *testing.T) {
	for _, tc := range []struct {
		name     string
		revision int64
		list     []TargetSpec
		valid    bool
	}{
		{"negative", -1, []TargetSpec{}, false}, {"missing list", 1, nil, false},
		{"versioned clear", 1, []TargetSpec{}, true}, {"legacy", 0, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := Batch{Prober: ProberInfo{Name: "p"}, InventoryRevision: tc.revision, Targets: tc.list, Results: []Result{{Target: "api", At: time.Now()}}}
			if err := b.Validate(); (err == nil) != tc.valid {
				t.Fatalf("Validate() = %v, want valid=%v", err, tc.valid)
			}
		})
	}
}
