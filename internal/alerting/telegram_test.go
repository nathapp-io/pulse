package alerting

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestTelegramSend(t *testing.T) {
	cases := []struct {
		status int
		body   string
		class  Classification
	}{{200, `{"ok":true,"result":{"message_id":123}}`, Accepted}, {200, `{"ok":false,"error_code":403}`, Permanent}, {401, "fixture-secret", Permanent}, {400, `{"ok":false,"error_code":400}`, Permanent}, {429, `{"parameters":{"retry_after":420}}`, Retryable}, {502, "bad gateway", Retryable}, {200, "bad JSON", Unknown}, {0, "", Unknown}}
	for _, c := range cases {
		client := &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host != "api.telegram.org" || r.URL.Scheme != "https" || r.Method != "POST" {
				t.Fatal(r.Method, r.URL.Host)
			}
			var b struct {
				ChatID string `json:"chat_id"`
				Text   string
			}
			if err := json.NewDecoder(r.Body).Decode(&b); err != nil || b.ChatID != "ops" || !strings.Contains(b.Text, "#42") || !strings.Contains(b.Text, "db") {
				t.Fatal(b, err)
			}
			if c.status == 0 {
				return nil, errors.New("fixture-secret")
			}
			return &http.Response{StatusCode: c.status, Body: io.NopCloser(strings.NewReader(c.body)), Header: make(http.Header)}, nil
		})}
		o := NewTelegramSender("fixture-secret", "ops", client).Send(context.Background(), Message{IncidentID: 42, Kind: "outage", Prober: "edge", Target: "db", At: time.Unix(0, 0)})
		if o.Class != c.class || strings.Contains(o.Reason, "fixture-secret") {
			t.Fatal(c, o)
		}
		if c.status == 429 && (!o.BotLimited || o.RetryAfter != 7*time.Minute) {
			t.Fatal(o)
		}
	}
}
