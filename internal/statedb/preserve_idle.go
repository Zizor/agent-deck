package statedb

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

// ErrPreserveIdleNotFound reports that no instance row exists for the given ID.
var ErrPreserveIdleNotFound = errors.New("statedb: preserve-idle target instance not found")

// preserveIdleRearmGrace is the maximum age of a recently-running peer arm
// that may be refreshed across a back-to-back peer send before the previous
// turn's waiting state has been swept.
const preserveIdleRearmGrace = 30 * time.Second

// PreserveIdleArm represents an active one-shot preserve-idle arm for a session.
type PreserveIdleArm struct {
	InstanceID          string
	ArmToken            string
	ArmedAt             time.Time
	ExpiresAt           time.Time
	SeenRunning         bool
	SeenRunningAt       time.Time
	AllowPendingWaiting bool
}

// PreserveIdleArmResult describes the outcome of ArmPreserveIdle.
type PreserveIdleArmResult struct {
	Armed     bool
	Reason    string
	Token     string
	ArmedAt   time.Time
	ExpiresAt time.Time
}

const preserveIdleSchema = `
CREATE TABLE IF NOT EXISTS session_preserve_idle (
	instance_id           TEXT PRIMARY KEY,
	arm_token             TEXT NOT NULL,
	armed_at              INTEGER NOT NULL,
	expires_at            INTEGER NOT NULL,
	seen_running          INTEGER NOT NULL DEFAULT 0,
	seen_running_at       INTEGER NOT NULL DEFAULT 0,
	allow_pending_waiting INTEGER NOT NULL DEFAULT 0
);
`

func migratePreserveIdle(tx *sql.Tx) error {
	if _, err := tx.Exec(preserveIdleSchema); err != nil {
		return fmt.Errorf("statedb: create session_preserve_idle table: %w", err)
	}
	return nil
}

func newPreserveIdleToken() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("statedb: generate preserve-idle token: %w", err)
	}
	return hex.EncodeToString(buf[:]), nil
}

func (s *StateDB) withImmediateTx(fn func(ctx context.Context, conn *sql.Conn) error) error {
	return withBusyRetry(func() error {
		ctx := context.Background()
		conn, err := s.db.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()

		if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
			return err
		}
		committed := false
		defer func() {
			if !committed {
				_, _ = conn.ExecContext(ctx, "ROLLBACK")
			}
		}()

		if err := fn(ctx, conn); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
			return err
		}
		committed = true
		return nil
	})
}

func bumpLastModifiedConn(ctx context.Context, conn *sql.Conn) (WriteStamps, error) {
	var raw string
	switch err := conn.QueryRowContext(ctx, `SELECT value FROM metadata WHERE key = 'last_modified'`).Scan(&raw); {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		return WriteStamps{}, err
	}
	var before int64
	if raw != "" {
		if _, err := fmt.Sscanf(raw, "%d", &before); err != nil {
			return WriteStamps{}, err
		}
	}
	after := time.Now().UnixNano()
	if after <= before {
		after = before + 1
	}
	if _, err := conn.ExecContext(ctx, `INSERT OR REPLACE INTO metadata (key, value) VALUES ('last_modified', ?)`, fmt.Sprintf("%d", after)); err != nil {
		return WriteStamps{}, err
	}
	return WriteStamps{Before: before, After: after}, nil
}

// ArmPreserveIdle conditionally arms a one-shot preserve-idle marker for id.
//
// It arms only when the instance is currently idle (or waiting with
// acknowledged=1), or when a back-to-back peer send refreshes a recently
// running (<=30s) peer arm whose previous waiting turn has not yet been swept.
// Pre-existing human waiting (waiting with acknowledged=0) and active/terminal
// statuses (running, starting, queued, error, stopped) are rejected.
func (s *StateDB) ArmPreserveIdle(id string, ttl time.Duration, now time.Time) (PreserveIdleArmResult, error) {
	if id == "" {
		return PreserveIdleArmResult{}, fmt.Errorf("statedb: preserve-idle target id is empty")
	}
	if ttl <= 0 {
		return PreserveIdleArmResult{}, fmt.Errorf("statedb: preserve-idle ttl must be positive")
	}
	if now.IsZero() {
		now = time.Now()
	}

	token, err := newPreserveIdleToken()
	if err != nil {
		return PreserveIdleArmResult{}, err
	}

	nowMs := now.UnixMilli()
	expiresAt := now.Add(ttl)
	expiresMs := expiresAt.UnixMilli()
	graceMs := preserveIdleRearmGrace.Milliseconds()

	var result PreserveIdleArmResult
	err = s.withImmediateTx(func(ctx context.Context, conn *sql.Conn) error {
		result = PreserveIdleArmResult{}

		var status string
		var ack int
		switch err := conn.QueryRowContext(ctx, `SELECT status, acknowledged FROM instances WHERE id = ?`, id).Scan(&status, &ack); {
		case errors.Is(err, sql.ErrNoRows):
			return ErrPreserveIdleNotFound
		case err != nil:
			return err
		}

		var existingExists bool
		var existingExpiresMs int64
		var existingSeenRunning int
		var existingSeenRunningAt int64
		var existingAllowPending int
		switch err := conn.QueryRowContext(ctx,
			`SELECT expires_at, seen_running, seen_running_at, allow_pending_waiting FROM session_preserve_idle WHERE instance_id = ?`,
			id,
		).Scan(&existingExpiresMs, &existingSeenRunning, &existingSeenRunningAt, &existingAllowPending); {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			return err
		default:
			existingExists = true
		}

		switch status {
		case "running", "starting", "queued", "error", "stopped":
			if existingExists && existingSeenRunning == 0 && existingExpiresMs < nowMs {
				if _, err := conn.ExecContext(ctx, `DELETE FROM session_preserve_idle WHERE instance_id = ?`, id); err != nil {
					return err
				}
			}
			result = PreserveIdleArmResult{Armed: false, Reason: status}
			return nil
		case "idle":
			return upsertPreserveIdleConn(ctx, conn, id, token, nowMs, expiresMs, 0, &result, now, expiresAt)
		case "waiting":
			if ack != 0 {
				return upsertPreserveIdleConn(ctx, conn, id, token, nowMs, expiresMs, 0, &result, now, expiresAt)
			}
			recentPeerRun := existingExists && existingSeenRunning != 0 && existingSeenRunningAt > 0 && nowMs-existingSeenRunningAt <= graceMs
			activePendingRearm := existingExists && existingAllowPending != 0 && existingExpiresMs >= nowMs
			if recentPeerRun || activePendingRearm {
				return upsertPreserveIdleConn(ctx, conn, id, token, nowMs, expiresMs, 1, &result, now, expiresAt)
			}
			if existingExists {
				if _, err := conn.ExecContext(ctx, `DELETE FROM session_preserve_idle WHERE instance_id = ?`, id); err != nil {
					return err
				}
			}
			result = PreserveIdleArmResult{Armed: false, Reason: "already_waiting"}
			return nil
		default:
			result = PreserveIdleArmResult{Armed: false, Reason: status}
			return nil
		}
	})
	return result, err
}

func upsertPreserveIdleConn(
	ctx context.Context,
	conn *sql.Conn,
	id, token string,
	nowMs, expiresMs int64,
	allowPendingWaiting int,
	out *PreserveIdleArmResult,
	armedAt, expiresAt time.Time,
) error {
	_, err := conn.ExecContext(ctx, `
		INSERT INTO session_preserve_idle (
			instance_id, arm_token, armed_at, expires_at, seen_running, seen_running_at, allow_pending_waiting
		) VALUES (?, ?, ?, ?, 0, 0, ?)
		ON CONFLICT(instance_id) DO UPDATE SET
			arm_token = excluded.arm_token,
			armed_at = excluded.armed_at,
			expires_at = excluded.expires_at,
			seen_running = 0,
			seen_running_at = 0,
			allow_pending_waiting = excluded.allow_pending_waiting
	`, id, token, nowMs, expiresMs, allowPendingWaiting)
	if err != nil {
		return err
	}
	*out = PreserveIdleArmResult{
		Armed:     true,
		Token:     token,
		ArmedAt:   armedAt,
		ExpiresAt: expiresAt,
	}
	return nil
}

// CancelPreserveIdle cancels an arm matching both id and armToken (used when
// a caller confirms the peer send never reached the target). Matching the
// unique armToken prevents deleting a newer generation's arm even if a stale
// running tick flipped seen_running before cancellation.
func (s *StateDB) CancelPreserveIdle(id, armToken string) (bool, error) {
	if id == "" || armToken == "" {
		return false, fmt.Errorf("statedb: cancel preserve-idle requires both id and token")
	}
	var canceled bool
	err := s.withImmediateTx(func(ctx context.Context, conn *sql.Conn) error {
		canceled = false
		res, err := conn.ExecContext(ctx,
			`DELETE FROM session_preserve_idle WHERE instance_id = ? AND arm_token = ?`,
			id, armToken,
		)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		canceled = n > 0
		return nil
	})
	return canceled, err
}

// ClearPreserveIdle unconditionally removes any preserve-idle arm for id.
func (s *StateDB) ClearPreserveIdle(id string) error {
	if id == "" {
		return nil
	}
	return withBusyRetry(func() error {
		_, err := s.db.Exec(`DELETE FROM session_preserve_idle WHERE instance_id = ?`, id)
		return err
	})
}

// ReadAllPreserveIdle returns all active preserve-idle arms keyed by instance ID.
func (s *StateDB) ReadAllPreserveIdle() (map[string]PreserveIdleArm, error) {
	rows, err := s.db.Query(`
		SELECT instance_id, arm_token, armed_at, expires_at, seen_running, seen_running_at, allow_pending_waiting
		FROM session_preserve_idle
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make(map[string]PreserveIdleArm)
	for rows.Next() {
		var arm PreserveIdleArm
		var armedMs, expiresMs, seenRunningAtMs int64
		var seenRunning, allowPending int
		if err := rows.Scan(
			&arm.InstanceID,
			&arm.ArmToken,
			&armedMs,
			&expiresMs,
			&seenRunning,
			&seenRunningAtMs,
			&allowPending,
		); err != nil {
			return nil, err
		}
		arm.ArmedAt = time.UnixMilli(armedMs)
		arm.ExpiresAt = time.UnixMilli(expiresMs)
		arm.SeenRunning = seenRunning != 0
		if seenRunningAtMs > 0 {
			arm.SeenRunningAt = time.UnixMilli(seenRunningAtMs)
		}
		arm.AllowPendingWaiting = allowPending != 0
		result[arm.InstanceID] = arm
	}
	return result, rows.Err()
}

// MarkPreserveIdleRunning marks an armed row as having observed StatusRunning
// and updates its heartbeat timestamp so long turns stay valid while crashed
// runs can still be pruned.
func (s *StateDB) MarkPreserveIdleRunning(id, armToken string, now time.Time) error {
	if id == "" || armToken == "" {
		return nil
	}
	if now.IsZero() {
		now = time.Now()
	}
	nowMs := now.UnixMilli()
	return s.withImmediateTx(func(ctx context.Context, conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `
			UPDATE session_preserve_idle
			   SET seen_running = 1,
			       seen_running_at = ?,
			       allow_pending_waiting = 0
			 WHERE instance_id = ? AND arm_token = ?
		`, nowMs, id, armToken)
		return err
	})
}

// ConsumePreserveIdleAndAck atomically consumes a matching preserve-idle arm
// and marks the target instance idle + acknowledged in a single BEGIN IMMEDIATE
// transaction. If the arm token no longer matches or the instance transitioned
// to stopped/error/queued, it returns (false, WriteStamps{}, nil).
func (s *StateDB) ConsumePreserveIdleAndAck(id, armToken string, ackAt time.Time) (bool, WriteStamps, error) {
	if id == "" || armToken == "" {
		return false, WriteStamps{}, fmt.Errorf("statedb: consume preserve-idle requires id and token")
	}
	if ackAt.IsZero() {
		ackAt = time.Now()
	}
	ackMs := ackAt.UnixMilli()
	var consumed bool
	var stamps WriteStamps
	err := s.withImmediateTx(func(ctx context.Context, conn *sql.Conn) error {
		consumed = false
		stamps = WriteStamps{}
		res, err := conn.ExecContext(ctx,
			`DELETE FROM session_preserve_idle WHERE instance_id = ? AND arm_token = ?`,
			id, armToken,
		)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}

		upd, err := conn.ExecContext(ctx, `
			UPDATE instances
			   SET status = 'idle',
			       acknowledged = 1,
			       acknowledged_at = ?
			 WHERE id = ? AND status NOT IN ('stopped', 'error', 'queued', 'starting')
		`, ackMs, id)
		if err != nil {
			return err
		}
		un, err := upd.RowsAffected()
		if err != nil {
			return err
		}
		if un == 0 {
			// Target vanished or became stopped/error/queued concurrently:
			// keep the arm deleted so it cannot misfire later, and report not consumed.
			return nil
		}
		stamps, err = bumpLastModifiedConn(ctx, conn)
		if err != nil {
			return err
		}
		consumed = true
		return nil
	})
	return consumed, stamps, err
}

// PruneStalePreserveIdle deletes expired unstarted arms, stale running arms
// whose heartbeat stopped (e.g. after a crash), and orphan rows whose instance
// no longer exists.
func (s *StateDB) PruneStalePreserveIdle(now time.Time, runningStaleAfter time.Duration) error {
	if now.IsZero() {
		now = time.Now()
	}
	if runningStaleAfter <= 0 {
		runningStaleAfter = 5 * time.Minute
	}
	nowMs := now.UnixMilli()
	staleCutoffMs := now.Add(-runningStaleAfter).UnixMilli()
	return withBusyRetry(func() error {
		_, err := s.db.Exec(`
			DELETE FROM session_preserve_idle
			 WHERE (seen_running = 0 AND expires_at < ?)
			    OR (seen_running = 1 AND (seen_running_at <= 0 OR seen_running_at < ?))
			    OR instance_id NOT IN (SELECT id FROM instances)
		`, nowMs, staleCutoffMs)
		return err
	})
}
