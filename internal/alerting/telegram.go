package alerting

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type telegramSender struct {
	endpoint, chat string
	client         http.Client
}

func NewTelegramSender(token, chatID string, client *http.Client) Sender {
	if client == nil {
		client = http.DefaultClient
	}
	// Copy configuration before setting the redirect policy. The token is in the URL.
	hc := *client
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &telegramSender{"https://api.telegram.org/bot" + url.PathEscape(token) + "/sendMessage", chatID, hc}
}
func (c Channel) Sender(client *http.Client) Sender {
	return NewTelegramSender(c.token, c.ChatID, client)
}

func (s *telegramSender) Send(ctx context.Context, m Message) Outcome {
	subject := "prober " + m.Prober
	if m.Target != "" {
		subject = m.Prober + " / " + m.Target
	}
	description := m.Kind
	if m.Target == "" && m.Kind == "outage" {
		description = "prober offline"
	}
	text := fmt.Sprintf("Pulse #%d · %s\n%s\n%s", m.IncidentID, description, subject, m.At.UTC().Format(time.RFC3339))
	// Leave room below Telegram's length limit even for supplementary Unicode.
	if chars := []rune(text); len(chars) > 2000 {
		text = string(chars[:2000]) + "…"
	}
	body, err := json.Marshal(map[string]string{"chat_id": s.chat, "text": text})
	if err != nil {
		return Outcome{Class: Permanent, Reason: "invalid_message"}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.endpoint, bytes.NewReader(body))
	if err != nil {
		return Outcome{Class: Permanent, Reason: "invalid_request"}
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		return Outcome{Class: Unknown, Reason: "transport"}
	}
	defer func() { _ = resp.Body.Close() }()
	var reply struct {
		OK         bool
		ErrorCode  int `json:"error_code"`
		Parameters struct {
			RetryAfter int64 `json:"retry_after"`
		}
		Result struct {
			MessageID int64 `json:"message_id"`
		}
	}
	decodeErr := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&reply)
	code := resp.StatusCode
	if code >= 200 && code < 300 {
		if decodeErr == nil && reply.OK && reply.Result.MessageID > 0 {
			return Outcome{Class: Accepted}
		}
		if reply.ErrorCode < 400 {
			return Outcome{Class: Unknown, Reason: "unconfirmed_response"}
		}
		code = reply.ErrorCode
	}
	reason := "http_" + strconv.Itoa(code)
	switch {
	case code == 429:
		// Beyond the delivery lifetime only expiry can run; keep long waits for other channels too.
		seconds := min(max(reply.Parameters.RetryAfter, 1), int64((1<<63-1)/int64(time.Second)))
		return Outcome{Class: Retryable, Reason: reason, RetryAfter: time.Duration(seconds) * time.Second, BotLimited: true}
	case code >= 500 || code == 408:
		return Outcome{Class: Retryable, Reason: reason}
	default:
		return Outcome{Class: Permanent, Reason: strings.ToLower(reason)}
	}
}
