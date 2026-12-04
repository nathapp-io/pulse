package alerting

import (
	"context"
	"testing"
	"time"
)

type fakeSender func(context.Context, Message) Outcome

func (f fakeSender) Send(c context.Context, m Message) Outcome { return f(c, m) }
func TestExpiredDeliverySkipsSender(t *testing.T) {
	w := Worker{Senders: map[string]Sender{"ops": fakeSender(func(context.Context, Message) Outcome { t.Fatal("expired event sent"); return Outcome{} })}}
	if got := w.send(context.Background(), Delivery{Channel: "ops", Expired: true}); got.Class != Permanent || got.Reason != "expired" {
		t.Fatal(got)
	}
	if leaseBudget := requestTimeout; leaseBudget > 20*time.Second {
		t.Fatal("send outlasts safe claim margin")
	}
}
