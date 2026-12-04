package alerting

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestTelegramRouteIdentityAcrossTokenRotation(t *testing.T) {
	channel := Channel{Name: "ops", Provider: "telegram", ChatID: "-10042", token: "123:old-secret"}
	original := channel.Route()
	channel.token = "123:new-secret"
	if channel.Route() != original {
		t.Fatal("rotating credentials changed the bot or chat identity")
	}
	channel.ChatID = "-10043"
	if channel.Route().Destination == original.Destination || channel.Route().Bot != original.Bot {
		t.Fatal("another chat must be a distinct destination sharing the same bot quota")
	}
	channel.ChatID, channel.token = "-10042", "456:new-secret"
	if channel.Route().Destination == original.Destination || channel.Route().Bot == original.Bot {
		t.Fatal("replacing the bot must change both identities")
	}
}

func TestLoadConfig(t *testing.T) {
	const body = "alerting:\n  silence_period: 2h\n  channels:\n    - {name: ops, provider: telegram, token_env: BOT, chat_id: a}\n    - {name: pager, provider: telegram, token_env: BOT, chat_id: b, silence_period: 15m}\n"
	path := filepath.Join(t.TempDir(), "alerts.yaml")
	load := func(s string) (Config, error) {
		t.Helper()
		if err := os.WriteFile(path, []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
		return LoadConfig(path, func(k string) (string, bool) { return "fixture-secret", k == "BOT" })
	}
	cfg, err := load(body)
	if err != nil || cfg.Channels[0].SilencePeriod != 2*time.Hour || cfg.Channels[1].SilencePeriod != 15*time.Minute {
		t.Fatal(err)
	}
	cfg, err = load(strings.ReplaceAll(body, "  silence_period: 2h\n", ""))
	if err != nil || cfg.Channels[0].SilencePeriod != 30*time.Minute {
		t.Fatal(err)
	}
	for _, v := range []string{"null", "0s", "-5m", "wrong"} {
		for _, prior := range []string{"2h", "15m"} {
			_, err := load(strings.Replace(body, prior, v, 1))
			if err == nil || !strings.Contains(err.Error(), "silence_period") {
				t.Fatalf("invalid %s at %s: %v", v, prior, err)
			}
		}
	}
	for _, s := range []string{strings.Replace(body, "pager", "ops", 1), strings.Replace(body, "telegram", "sms", 1), strings.Replace(body, "BOT", "MISSING", 1), "alerting: {channels: []}"} {
		if _, err := load(s); err == nil || strings.Contains(err.Error(), "fixture-secret") {
			t.Fatal("expected safe validation error")
		}
	}
}
