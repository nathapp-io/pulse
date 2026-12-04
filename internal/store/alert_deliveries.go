package store

import (
	"context"
	"database/sql"
	"math/rand"
	"pulse/internal/alerting"
	"time"
)

const lease = 30 * time.Second
const deliveryLifetime = 24 * time.Hour

// Reset expired claims before applying incident closure. An expired claim can
// have reached the provider, but only its fenced acknowledgment proves success.
func advanceDeliveries(ctx context.Context, tx *sql.Tx, now int64) error {
	steps := []struct {
		query string
		args  []any
	}{
		{`UPDATE alert_delivery SET state='pending', reason='unknown',due=? WHERE state='sending' AND due<=?`, []any{now, now}},
		{`UPDATE alert_delivery SET state='retired' WHERE state NOT IN ('sending','done','retired') AND incident IN (SELECT id FROM alert_incident WHERE retired=1)`, nil},
		{`UPDATE alert_delivery AS d SET state=CASE WHEN ack>0 THEN 'pending' ELSE 'done' END,
 event=CASE WHEN ack>0 THEN 'recovery' ELSE event END, attempts=0,
 created=i.closed,due=i.closed FROM alert_incident i WHERE i.id=d.incident AND i.closed<>0 AND i.retired=0
 AND event<>'recovery' AND state NOT IN ('sending','done','retired')`, nil},
		{`UPDATE alert_delivery SET event='reminder',created=?,state='pending',attempts=0
 WHERE state='sleeping' AND due<=? AND incident IN (SELECT id FROM alert_incident WHERE closed=0 AND eligible=1)`, []any{now, now}},
	}
	for _, step := range steps {
		if _, err := tx.ExecContext(ctx, step.query, step.args...); err != nil {
			return err
		}
	}
	return nil
}

func (s *sqliteStore) Claim(ctx context.Context, now time.Time) (*alerting.Delivery, error) {
	var claimed *alerting.Delivery
	err := s.alertTx(ctx, func(tx *sql.Tx) error {
		if s.lastAlertSweep.IsZero() || now.Before(s.lastAlertSweep) || now.Sub(s.lastAlertSweep) >= time.Second {
			if err := s.reconcileIncidents(ctx, tx, now, "", true); err != nil {
				return err
			}
			s.lastAlertSweep = now
		}
		n := now.UnixNano()
		if err := advanceDeliveries(ctx, tx, n); err != nil {
			return err
		}
		var d alerting.Delivery
		var created int64
		err := tx.QueryRowContext(ctx, `SELECT d.id,i.id,d.channel,d.event,i.prober,i.target,d.created,d.attempts+1,d.fence+1
   FROM alert_delivery d JOIN alert_incident i ON d.incident=i.id
   WHERE d.state='pending' AND i.retired=0 AND (d.created<=:expires OR
    (d.due<=:now AND (d.event='recovery' OR (i.eligible=1 AND
     ((i.target='' AND EXISTS(SELECT 1 FROM probers p WHERE p.name=i.prober AND p.last_seen<:cutoff))
      OR (i.target<>'' AND EXISTS(SELECT 1 FROM targets t JOIN probers p ON p.name=t.prober
           WHERE t.prober=i.prober AND t.name=i.target AND (`+targetHealth+`)='DOWN')))))
     AND NOT EXISTS(SELECT 1 FROM alert_throttle t WHERE t.bot=d.bot AND t.until_at>:now)
     AND NOT EXISTS(SELECT 1 FROM alert_delivery busy WHERE busy.bot=d.bot AND busy.state='sending')))
   ORDER BY d.due,d.id LIMIT 1`, sql.Named("expires", now.Add(-deliveryLifetime).UnixNano()), sql.Named("now", n), sql.Named("cutoff", now.Add(-s.cfg.AlertPolicy.StaleAfter).UnixNano())).Scan(&d.ID, &d.Message.IncidentID, &d.Channel, &d.Message.Kind, &d.Message.Prober, &d.Message.Target, &created, &d.Attempt, &d.ClaimToken)
		if err == sql.ErrNoRows {
			return nil
		}
		if err != nil {
			return err
		}
		d.Message.At = time.Unix(0, created).UTC()
		d.Expired = !now.Before(d.Message.At.Add(deliveryLifetime))
		_, err = tx.ExecContext(ctx, `UPDATE alert_delivery SET state='sending',attempts=?,fence=?,due=? WHERE id=?`, d.Attempt, d.ClaimToken, now.Add(lease).UnixNano(), d.ID)
		if err == nil {
			claimed = &d
		}
		return err
	})
	return claimed, err
}

func retryDelay(attempt int) time.Duration {
	// Up to 20 percent jitter, with a hard local cap even after jitter.
	delay := 10 * time.Second << min(max(0, attempt-1), 5)
	return min(5*time.Minute, delay+time.Duration(rand.Int63n(int64(delay)/5+1)))
}
func (s *sqliteStore) Finish(ctx context.Context, d alerting.Delivery, result alerting.Outcome, now time.Time) error {
	return s.alertTx(ctx, func(tx *sql.Tx) error {
		var bot, event string
		var period, ack int64
		err := tx.QueryRowContext(ctx, `SELECT bot,event,period,ack FROM alert_delivery WHERE id=? AND fence=? AND state='sending'`, d.ID, d.ClaimToken).Scan(&bot, &event, &period, &ack)
		if err == sql.ErrNoRows {
			return nil
		}
		if err != nil {
			return err
		}
		if result.BotLimited && result.RetryAfter > 0 {
			if _, err := tx.ExecContext(ctx, `INSERT INTO alert_throttle VALUES(?,?) ON CONFLICT(bot) DO UPDATE SET until_at=MAX(until_at,excluded.until_at)`, bot, now.Add(result.RetryAfter).UnixNano()); err != nil {
				return err
			}
		}
		state := "pending"
		due := now
		switch result.Class {
		case alerting.Accepted:
			if event == "recovery" {
				state = "done"
			} else {
				state = "sleeping"
				ack = now.UnixNano()
				due = now.Add(time.Duration(period))
			}
		case alerting.Permanent:
			state = "dead"
		default:
			due = now.Add(max(retryDelay(d.Attempt), result.RetryAfter))
		}
		_, err = tx.ExecContext(ctx, `UPDATE alert_delivery SET state=?,ack=?,due=?,reason=? WHERE id=?`, state, ack, due.UnixNano(), result.Reason, d.ID)
		if err != nil {
			return err
		}
		return advanceDeliveries(ctx, tx, now.UnixNano())
	})
}

// Reconcile durable identities before the first send after a restart.
func (s *sqliteStore) configureRoutes(ctx context.Context) error {
	return s.alertTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "CREATE TEMP TABLE IF NOT EXISTS live_alert_routes(name TEXT PRIMARY KEY,destination TEXT,period INTEGER)"); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM live_alert_routes"); err != nil {
			return err
		}
		if s.cfg.AlertPolicy != nil {
			for _, r := range s.cfg.AlertPolicy.Routes {
				if _, err := tx.ExecContext(ctx, "INSERT INTO live_alert_routes VALUES(?,?,?)", r.Name, r.Destination, int64(r.SilencePeriod)); err != nil {
					return err
				}
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE alert_delivery AS d SET state='retired' WHERE state NOT IN ('retired','done') AND NOT EXISTS(SELECT 1 FROM live_alert_routes r WHERE r.name=d.channel AND r.destination=d.destination)`); err != nil {
			return err
		}
		// Start newly added destinations on current incidents. Repointing a channel
		// creates an opening for its new recipient; never replay the old cursor.
		now := time.Now().UnixNano()
		if s.cfg.AlertPolicy != nil {
			for _, r := range s.cfg.AlertPolicy.Routes {
				_, err := tx.ExecContext(ctx, `INSERT INTO alert_delivery(incident,channel,destination,bot,period,created,due)
    SELECT id,?,?,?,?,?,? FROM alert_incident WHERE closed=0
    ON CONFLICT(incident,channel) DO UPDATE SET destination=excluded.destination,bot=excluded.bot,
    period=excluded.period,event='outage',created=excluded.created,due=excluded.due,ack=0,attempts=0,
    reason='',state='pending',fence=fence+1 WHERE state='retired'`, r.Name, r.Destination, r.Bot, int64(r.SilencePeriod), now, now)
				if err != nil {
					return err
				}
			}
		}
		_, err := tx.ExecContext(ctx, `UPDATE alert_delivery AS d SET period=r.period, due=CASE WHEN d.state='sleeping' THEN d.ack+r.period ELSE d.due END FROM live_alert_routes r WHERE r.name=d.channel AND r.destination=d.destination AND d.period<>r.period`)
		return err
	})
}
