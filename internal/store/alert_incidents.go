package store

import (
	"context"
	"database/sql"
	"time"

	"pulse/internal/model"
)

const alertSchema = `
CREATE TABLE IF NOT EXISTS alert_incident (
 id INTEGER PRIMARY KEY AUTOINCREMENT, prober TEXT NOT NULL, target TEXT NOT NULL,
 opened INTEGER NOT NULL, closed INTEGER NOT NULL DEFAULT 0,
 eligible INTEGER NOT NULL DEFAULT 1, retired INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS alert_open_subject ON alert_incident(prober,target) WHERE closed=0;
CREATE INDEX IF NOT EXISTS alert_subject_history ON alert_incident(prober,target,retired);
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
type subjectEvidence struct {
	prober, target, status string
	open                   bool
}

const targetHealth = `CASE
 WHEN NOT t.active THEN 'ARCHIVED'
 WHEN p.last_seen < :cutoff OR t.alert_windows IS NULL OR t.latest_maintenance IS NULL OR t.latest_maintenance THEN 'HOLD'
 WHEN t.latest_at < MAX(p.alert_floor,t.alert_min_at) THEN 'HOLD'
 WHEN EXISTS(SELECT 1 FROM json_each(t.alert_windows) w
   WHERE json_extract(w.value,'$[0]')<=:now AND json_extract(w.value,'$[1]')>MIN(:now,t.latest_at)) THEN 'HOLD'
 ELSE t.state END`

const proberEvidence = "SELECT name AS prober,'' AS target, CASE WHEN last_seen < :cutoff THEN 'DOWN' ELSE 'UP' END AS status FROM probers"
const targetEvidence = "SELECT t.prober,t.name," + targetHealth + " FROM targets t JOIN probers p ON p.name=t.prober WHERE t.name<>''"

func (s *sqliteStore) closeOnBatchRecovery(ctx context.Context, tx *sql.Tx, prober string, r model.Result, now time.Time) error {
	// A replayed or stale UP must not split an ongoing outage. Use the same
	// freshness and maintenance checks as dispatch, plus the sample watermark.
	_, err := tx.ExecContext(ctx, `UPDATE alert_incident SET closed=:now, eligible=0
		WHERE prober=:prober AND target=:target AND closed=0 AND EXISTS (
			SELECT 1 FROM targets t JOIN probers p ON p.name=t.prober
			WHERE t.prober=:prober AND t.name=:target AND t.latest_at=:sample
			AND (`+targetHealth+`)='UP')`,
		sql.Named("now", now.UnixNano()), sql.Named("prober", prober), sql.Named("target", r.Target),
		sql.Named("sample", r.At.UnixNano()), sql.Named("cutoff", now.Add(-s.cfg.AlertPolicy.StaleAfter).UnixNano()))
	return err
}

// Discard stable subjects in the read query. An idle viewer must not update
// SQLite (including its incident ID sequence) every second of a long outage.
const changedEvidence = `
 SELECT e.prober,e.target,e.status,i.id IS NOT NULL FROM evidence e
 LEFT JOIN alert_incident i ON i.prober=e.prober AND i.target=e.target AND i.closed=0
 WHERE (e.status='DOWN' AND (i.id IS NULL OR i.eligible=0))
 OR (e.status='UP' AND i.id IS NOT NULL)
 OR (e.status='ARCHIVED' AND EXISTS(SELECT 1 FROM alert_incident h WHERE h.prober=e.prober AND h.target=e.target AND h.retired=0))
 OR (e.status NOT IN ('DOWN','UP','ARCHIVED') AND i.eligible=1)`

func (s *sqliteStore) alertTx(ctx context.Context, fn func(*sql.Tx) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}
func (s *sqliteStore) ReconcileAlerts(ctx context.Context, now time.Time) error {
	return s.alertTx(ctx, func(tx *sql.Tx) error { return s.reconcileIncidents(ctx, tx, now, "", true) })
}
func (s *sqliteStore) reconcileIncidents(ctx context.Context, tx *sql.Tx, now time.Time, prober string, includeTargets bool) error {
	sources := proberEvidence
	targets := targetEvidence
	args := []any{sql.Named("cutoff", now.Add(-s.cfg.AlertPolicy.StaleAfter).UnixNano())}
	if prober != "" {
		sources += " WHERE name=:prober"
		targets += " AND t.prober=:prober"
		args = append(args, sql.Named("prober", prober))
	}
	if includeTargets {
		sources += " UNION ALL " + targets
		args = append(args, sql.Named("now", now.UnixNano()))
	}
	rows, err := tx.QueryContext(ctx, "WITH evidence AS ("+sources+") "+changedEvidence, args...)
	if err != nil {
		return err
	}
	var subjects []subjectEvidence
	for rows.Next() {
		var v subjectEvidence
		if err := rows.Scan(&v.prober, &v.target, &v.status, &v.open); err != nil {
			_ = rows.Close()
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
		if v.open {
			_, err := tx.ExecContext(ctx, `UPDATE alert_incident SET eligible=1 WHERE prober=? AND target=? AND closed=0`, v.prober, v.target)
			return err
		}
		res, err := tx.ExecContext(ctx, `INSERT INTO alert_incident(prober,target,opened) VALUES(?,?,?)`, v.prober, v.target, now)
		if err != nil {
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
	case "ARCHIVED":
		_, err := tx.ExecContext(ctx, `UPDATE alert_incident SET closed=CASE WHEN closed=0 THEN ? ELSE closed END,eligible=0,retired=1 WHERE prober=? AND target=? AND retired=0`, now, v.prober, v.target)
		return err
	case "UP":
		_, err := tx.ExecContext(ctx, `UPDATE alert_incident SET closed=?,eligible=0 WHERE prober=? AND target=? AND closed=0`, now, v.prober, v.target)
		return err
	default:
		_, err := tx.ExecContext(ctx, `UPDATE alert_incident SET eligible=0 WHERE prober=? AND target=? AND closed=0 AND eligible=1`, v.prober, v.target)
		return err
	}
	return nil
}
