package alerting

import (
	"context"
	"log/slog"
	"time"
)

const requestTimeout = 10 * time.Second
const maxConcurrent = 4

type Worker struct {
	Queue   Queue
	Senders map[string]Sender
	Observe func(Delivery, Outcome)
	Logger  *slog.Logger
}

func (w *Worker) send(ctx context.Context, d Delivery) Outcome {
	if d.Expired {
		return Outcome{Class: Permanent, Reason: "expired"}
	}
	sender := w.Senders[d.Channel]
	if sender == nil {
		return Outcome{Class: Permanent, Reason: "channel_removed"}
	}
	c, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	return sender.Send(c, d.Message)
}

type completion struct {
	delivery Delivery
	outcome  Outcome
}

func (w *Worker) Run(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	results := make(chan completion, maxConcurrent)
	active := 0
	finish := func(c completion) {
		// Give an in-flight acknowledgment a chance to commit during graceful shutdown.
		save, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := w.Queue.Finish(save, c.delivery, c.outcome, time.Now()); err != nil {
			w.Logger.Error("alert delivery persistence failed", "error", err)
			return
		}
		if w.Observe != nil {
			w.Observe(c.delivery, c.outcome)
		}
		if c.outcome.Class != Accepted {
			w.Logger.Warn("alert delivery failed", "channel", c.delivery.Channel, "incident", c.delivery.Message.IncidentID, "event", c.delivery.Message.Kind, "outcome", c.outcome.Class, "reason", c.outcome.Reason)
		}
	}
	defer func() {
		for active > 0 {
			finish(<-results)
			active--
		}
	}()
	for ctx.Err() == nil {
		for active < maxConcurrent && ctx.Err() == nil {
			d, err := w.Queue.Claim(ctx, time.Now())
			if err != nil {
				if ctx.Err() == nil {
					w.Logger.Error("alert claim failed", "error", err)
				}
				break
			}
			if d == nil {
				break
			}
			active++
			go func(d Delivery) { results <- completion{d, w.send(ctx, d)} }(*d)
		}
		select {
		case <-ctx.Done():
			return nil
		case c := <-results:
			active--
			finish(c)
		case <-ticker.C:
		}
	}
	return nil
}
