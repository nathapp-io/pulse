// Package alerting implements viewer notification policy and outbound delivery.
package alerting

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Channel struct {
	Name, Provider, ChatID, TokenEnv string
	SilencePeriod                    time.Duration
	token                            string
}

// Route identifies the configured destination. Rotating credentials for a
// different bot or repointing a chat must never redirect queued messages.
type Route struct {
	Name, Destination, Bot string
	SilencePeriod          time.Duration
}

func digest(value string) string { h := sha256.Sum256([]byte(value)); return hex.EncodeToString(h[:]) }
func (c Channel) Route() Route {
	// Telegram credentials have the form <bot ID>:<secret>. Only the
	// secret changes on rotation. Keep the queue and shared throttle bound
	// to the bot, even when its secret or environment variable changes.
	identity := c.token
	if id, secret, ok := strings.Cut(c.token, ":"); ok && secret != "" {
		if n, err := strconv.ParseUint(id, 10, 64); err == nil && n > 0 {
			identity = "telegram-bot:" + strconv.FormatUint(n, 10)
		}
	}
	bot := digest(identity)
	return Route{c.Name, digest(c.Provider + "\x00" + bot + "\x00" + c.ChatID), bot, c.SilencePeriod}
}

type Config struct{ Channels []Channel }
type Policy struct {
	Routes     []Route
	StaleAfter time.Duration
}

func (cfg Config) Policy(stale time.Duration) *Policy {
	if len(cfg.Channels) == 0 {
		return nil
	}
	p := &Policy{StaleAfter: stale}
	for _, c := range cfg.Channels {
		p.Routes = append(p.Routes, c.Route())
	}
	return p
}

type channelYAML struct {
	Name     string
	Provider string
	ChatID   string    `yaml:"chat_id"`
	TokenEnv string    `yaml:"token_env"`
	Silence  yaml.Node `yaml:"silence_period"`
}

func duration(n yaml.Node, fallback time.Duration, path string) (time.Duration, error) {
	if n.Kind == 0 {
		return fallback, nil
	}
	d, err := time.ParseDuration(n.Value)
	if n.Tag != "!!str" || err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", path)
	}
	return d, nil
}
func LoadConfig(path string, lookup func(string) (string, bool)) (Config, error) {
	if path == "" {
		return Config{}, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var doc struct {
		Alerting struct {
			Silence  yaml.Node `yaml:"silence_period"`
			Channels []channelYAML
		}
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&doc); err != nil {
		return Config{}, fmt.Errorf("invalid alert configuration YAML")
	}
	if err := dec.Decode(new(yaml.Node)); err != io.EOF {
		return Config{}, fmt.Errorf("expected a single alert configuration document")
	}
	base, err := duration(doc.Alerting.Silence, 30*time.Minute, "alerting.silence_period")
	if err != nil {
		return Config{}, err
	}
	if len(doc.Alerting.Channels) == 0 {
		return Config{}, fmt.Errorf("alerting.channels must contain a destination")
	}
	var cfg Config
	seen := map[string]bool{}
	for i, row := range doc.Alerting.Channels {
		path := fmt.Sprintf("alerting.channels[%d]", i)
		if strings.TrimSpace(row.Name) == "" || seen[row.Name] {
			return Config{}, fmt.Errorf("%s.name must be nonempty and unique", path)
		}
		if row.Provider != "telegram" || strings.TrimSpace(row.ChatID) == "" {
			return Config{}, fmt.Errorf("%s requires provider telegram and chat_id", path)
		}
		token, ok := lookup(row.TokenEnv)
		if row.TokenEnv == "" || !ok || strings.TrimSpace(token) == "" {
			return Config{}, fmt.Errorf("%s.token_env must reference a populated variable", path)
		}
		d, err := duration(row.Silence, base, path+".silence_period")
		if err != nil {
			return Config{}, err
		}
		seen[row.Name] = true
		cfg.Channels = append(cfg.Channels, Channel{row.Name, row.Provider, row.ChatID, row.TokenEnv, d, token})
	}
	return cfg, nil
}
