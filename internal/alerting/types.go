package alerting

import (
	"context"
	"time"
)

type Message struct {
	IncidentID           int64
	Kind, Prober, Target string
	At                   time.Time
}
type Sender interface {
	Send(context.Context, Message) Outcome
}
type Classification string

const (
	Accepted  Classification = "accepted"
	Retryable Classification = "retryable"
	Unknown   Classification = "unknown"
	Permanent Classification = "permanent"
)

type Outcome struct {
	Class      Classification
	Reason     string
	RetryAfter time.Duration
	BotLimited bool
}
type Delivery struct {
	Expired    bool
	ID         int64
	ClaimToken int64
	Channel    string
	Message    Message
	Attempt    int
}
type Queue interface {
	ReconcileAlerts(context.Context, time.Time) error
	Claim(context.Context, time.Time) (*Delivery, error)
	Finish(context.Context, Delivery, Outcome, time.Time) error
}
