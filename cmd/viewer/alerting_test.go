package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"pulse/internal/alerting"
	"pulse/internal/httpapi"
	"pulse/internal/model"
	"pulse/internal/store"
	"pulse/internal/viewer"
	"strings"
	"testing"
	"time"
)

type captureTransport func(*http.Request) (*http.Response, error)

func (f captureTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestAlertViewerLifecycle(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "alerts.yaml")
	if err := os.WriteFile(path, []byte("alerting:\n  channels:\n    - {name: ops, provider: telegram, chat_id: first, token_env: BOT}\n    - {name: desk, provider: telegram, chat_id: second, token_env: BOT}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("BOT", "fixture")
	t.Setenv("PULSE_INGEST_TOKEN", "test-ingest")
	cfg, err := alerting.LoadConfig(path, os.LookupEnv)
	if err != nil {
		t.Fatal(err)
	}
	sc := store.Config{Kind: "sqlite", Path: filepath.Join(dir, "pulse.db"), AlertPolicy: cfg.Policy(time.Hour)}
	if _, err := store.Open(store.Config{Kind: "memory", AlertPolicy: sc.AlertPolicy}); err == nil {
		t.Fatal("accepted memory with alerts")
	}
	st, err := store.Open(sc)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	sent := make(chan string, 8)
	client := &http.Client{Transport: captureTransport(func(r *http.Request) (*http.Response, error) {
		var payload struct {
			Chat string `json:"chat_id"`
			Text string
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			return nil, err
		}
		sent <- payload.Chat + " " + payload.Text
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"ok":true,"result":{"message_id":1}}`)), Header: make(http.Header)}, nil
	})}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	w, metrics := newAlertWorker(st, cfg, client, logger)
	auth, err := ingestAuth(logger)
	if err != nil {
		t.Fatal(err)
	}
	handler := httpapi.New(viewer.New(st, viewer.Config{StaleAfter: time.Hour}), httpapi.Config{Ingest: auth, AuthUser: "ops", AuthPassword: "read", Metrics: metrics}, logger)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	windows := []model.MaintenanceWindow{}
	for _, state := range []string{"DOWN", "UP"} {
		at := time.Now()
		b := model.Batch{Prober: model.ProberInfo{Name: "edge"}, Targets: []model.TargetSpec{{Name: "db", MaintenanceWindows: &windows}}, InventoryRevision: at.UnixNano(), Results: []model.Result{{At: at, Target: "db", State: state}}}
		data, _ := json.Marshal(b)
		req := httptest.NewRequest("POST", "/api/v1/ingest", bytes.NewReader(data))
		req.Header.Set("Authorization", "Bearer test-ingest")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != 204 || rec.Header().Get(model.InventoryFeatureHeader) == "" {
			t.Fatal(rec.Code, rec.Body.String())
		}
		chats := map[string]bool{}
		for len(chats) < 2 {
			select {
			case msg := <-sent:
				kind := "outage"
				if state == "UP" {
					kind = "recovery"
				}
				if !strings.Contains(msg, kind) {
					t.Fatal(msg)
				}
				chats[strings.Fields(msg)[0]] = true
			case <-time.After(5 * time.Second):
				t.Fatal("missing delivery", state, chats)
			}
		}
	}
	req := httptest.NewRequest("GET", "/metrics", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != 401 {
		t.Fatal(rec.Code)
	}
	req.SetBasicAuth("ops", "read")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "pulse_alert_delivery_attempts_total") || strings.Contains(rec.Body.String(), "fixture") {
		t.Fatal(rec.Code, rec.Body.String())
	}
}
