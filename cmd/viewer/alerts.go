package main

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"log/slog"
	"net/http"
	"pulse/internal/alerting"
	"pulse/internal/store"
)

func newAlertWorker(st store.Store, cfg alerting.Config, client *http.Client, logger *slog.Logger) (*alerting.Worker, http.Handler) {
	if len(cfg.Channels) == 0 {
		return nil, nil
	}
	registry := prometheus.NewRegistry()
	outcomes := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "pulse_alert_delivery_attempts_total", Help: "Viewer alert delivery outcomes by destination."}, []string{"channel", "provider", "outcome"})
	registry.MustRegister(outcomes)
	senders := make(map[string]alerting.Sender)
	providers := make(map[string]string)
	for _, c := range cfg.Channels {
		senders[c.Name] = c.Sender(client)
		providers[c.Name] = c.Provider
	}
	observe := func(d alerting.Delivery, r alerting.Outcome) {
		outcomes.WithLabelValues(d.Channel, providers[d.Channel], string(r.Class)).Inc()
	}
	// store.Open enforces SQLite whenever alerting is enabled.
	return &alerting.Worker{Queue: st.(alerting.Queue), Senders: senders, Observe: observe, Logger: logger}, promhttp.HandlerFor(registry, promhttp.HandlerOpts{})
}
