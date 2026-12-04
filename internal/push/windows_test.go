package push

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"pulse/internal/model"
	"testing"
)

func TestInventoryFeatureNegotiation(t *testing.T) {
	var present []bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b model.Batch
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
			t.Error(err)
			return
		}
		present = append(present, b.Targets[0].MaintenanceWindows != nil)
		if len(present) == 2 {
			w.WriteHeader(400)
			return
		}
		w.Header().Set(model.InventoryFeatureHeader, model.WindowFeature)
		w.WriteHeader(204)
	}))
	defer srv.Close()
	c := newClient(t, srv.URL, nil, nil)
	ws := []model.MaintenanceWindow{}
	b := model.Batch{Targets: []model.TargetSpec{{Name: "db", MaintenanceWindows: &ws}}}
	for i := 0; i < 3; i++ {
		err := c.post(context.Background(), b)
		if (err != nil) != (i == 1) {
			t.Fatal(err)
		}
	}
	if len(present) != 3 || present[0] || !present[1] || present[2] {
		t.Fatal(present)
	}
}
