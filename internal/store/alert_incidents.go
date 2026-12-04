package store

import (
	"context"
	"database/sql"
	"time"
)

const alertSchema = `
CREATE TABLE IF NOT EXISTS alert_incident (
 id INTEGER PRIMARY KEY AUTOINCREMENT, prober TEXT NOT NULL, target TEXT NOT NULL,
 opened INTEGER NOT NULL, closed INTEGER NOT NULL DEFAULT 0,
 eligible INTEGER NOT NULL DEFAULT 1, retired INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS alert_open_subject ON alert_incident(prober,target) WHERE closed=0;
CREATE TABLE IF NOT EXISTS alert_delivery (
 id INTEGER PRIMARY KEY AUTOINCREMENT, incident INTEGER NOT NULL, channel TEXT NOT NULL,
 destination TEXT NOT NULL, bot TEXT NOT NULL, period INTEGER NOT NULL,
 event TEXT NOT NULL DEFAULT 'outage', created INTEGER NOT NULL,
 state TEXT NOT NULL DEFAULT 'pending', due INTEGER NOT NULL, ack INTEGER NOT NULL DEFAULT 0,
 attempts INTEGER NOT NULL DEFAULT 0, fence INTEGER NOT NULL DEFAULT 0, reason TEXT NOT NULL DEFAULT '',
 UNIQUE(incident,channel)
);
CREATE INDEX IF NOT EXISTS alert_due ON alert_delivery(state,due);
CREATE TABLE IF NOT EXISTS alert_throttle(bot TEXT PRIMARY KEY,until_at INTEGER NOT NULL);
`

// Each destination has a single durable cursor per incident. Moving that cursor
// in the same transaction as the incident prevents duplicate queued reminders.
type subjectEvidence struct{ prober, target, status string }

const alertEvidence = `
 SELECT name,'',CASE WHEN last_seen < :cutoff THEN 'DOWN' ELSE 'UP' END FROM probers
 UNION ALL
 SELECT t.prober,t.name,CASE
 WHEN NOT t.active THEN 'ARCHIVED'
 WHEN p.last_seen < :cutoff OR t.alert_windows IS NULL OR r.at IS NULL OR r.maintenance THEN 'HOLD'
 WHEN r.at < MAX(p.alert_floor,t.alert_min_at) THEN 'HOLD'
 WHEN EXISTS(SELECT 1 FROM json_each(t.alert_windows) w
   WHERE json_extract(w.value,'$[0]')<=:now AND json_extract(w.value,'$[1]')>MIN(:now,r.at)) THEN 'HOLD'
 ELSE t.state END
 FROM targets t JOIN probers p ON p.name=t.prober
 LEFT JOIN results r ON r.prober=t.prober AND r.target=t.name AND r.at=t.latest_at
 WHERE t.name<>''`

func (s *sqliteStore) alertTx(ctx context.Context, fn func(*sql.Tx) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}
func (s *sqliteStore) ReconcileAlerts(ctx context.Context, now time.Time) error {
	return s.alertTx(ctx, func(tx *sql.Tx) error { return s.reconcileIncidents(ctx, tx, now) })
}
func (s *sqliteStore) reconcileIncidents(ctx context.Context, tx *sql.Tx, now time.Time) error {
	rows, err := tx.QueryContext(ctx, alertEvidence, sql.Named("cutoff", now.Add(-s.cfg.AlertPolicy.StaleAfter).UnixNano()), sql.Named("now", now.UnixNano()))
	if err != nil {
		return err
	}
	var subjects []subjectEvidence
	for rows.Next() {
		var v subjectEvidence
		if err := rows.Scan(&v.prober, &v.target, &v.status); err != nil {
			rows.Close()
			return err
		}
		subjects = append(subjects, v)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, v := range subjects {
		if err := s.applyEvidence(ctx, tx, v, now.UnixNano()); err != nil {
			return err
		}
	}
	return nil
}

func (s *sqliteStore) applyEvidence(ctx context.Context, tx *sql.Tx, v subjectEvidence, now int64) error {
	switch v.status {
	case "DOWN":
		res, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO alert_incident(prober,target,opened) VALUES(?,?,?)`, v.prober, v.target, now)
		if err != nil {
			return err
		}
		inserted, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if inserted == 0 {
			_, err := tx.ExecContext(ctx, `UPDATE alert_incident SET eligible=1 WHERE prober=? AND target=? AND closed=0 AND eligible=0`, v.prober, v.target)
			return err
		}
		id, err := res.LastInsertId()
		if err != nil {
			return err
		}
		// No old recovery should follow a newer outage for the same subject.
		if _, err := tx.ExecContext(ctx, `UPDATE alert_incident SET retired=1 WHERE prober=? AND target=? AND closed<>0 AND retired=0`, v.prober, v.target); err != nil {
			return err
		}
		for _, r := range s.cfg.AlertPolicy.Routes {
			if _, err := tx.ExecContext(ctx, `INSERT INTO alert_delivery(incident,channel,destination,bot,period,created,due) VALUES(?,?,?,?,?,?,?)`, id, r.Name, r.Destination, r.Bot, int64(r.SilencePeriod), now, now); err != nil {
				return err
			}
		}
	case "UP", "ARCHIVED":
		_, err := tx.ExecContext(ctx, `UPDATE alert_incident SET closed=?,eligible=0,retired=? WHERE prober=? AND target=? AND closed=0`, now, v.status == "ARCHIVED", v.prober, v.target)
		return err
	default:
		_, err := tx.ExecContext(ctx, `UPDATE alert_incident SET eligible=0 WHERE prober=? AND target=? AND closed=0 AND eligible=1`, v.prober, v.target)
		return err
	}
	return nil
}
