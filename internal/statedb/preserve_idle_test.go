package statedb

import (
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func openPreserveIdleTestDB(t *testing.T) *StateDB {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return db
}

func seedPreserveIdleInstance(t *testing.T, db *StateDB, id, status string, ack bool) {
	t.Helper()
	row := &InstanceRow{
		ID:          id,
		Title:       id,
		ProjectPath: "/tmp/proj",
		GroupPath:   "AI",
		Tool:        "claude",
		Status:      status,
		TmuxSession: "agentdeck_" + id,
		CreatedAt:   time.Now(),
	}
	if err := db.SaveInstance(row); err != nil {
		t.Fatalf("SaveInstance(%s): %v", id, err)
	}
	if err := db.SetAcknowledged(id, ack); err != nil {
		t.Fatalf("SetAcknowledged(%s): %v", id, err)
	}
}

func TestArmPreserveIdle_StatusRules(t *testing.T) {
	db := openPreserveIdleTestDB(t)
	now := time.UnixMilli(1700000000000)

	seedPreserveIdleInstance(t, db, "idle-1", "idle", true)
	seedPreserveIdleInstance(t, db, "wait-ack", "waiting", true)
	seedPreserveIdleInstance(t, db, "wait-unread", "waiting", false)
	seedPreserveIdleInstance(t, db, "running-1", "running", false)
	seedPreserveIdleInstance(t, db, "starting-1", "starting", false)
	seedPreserveIdleInstance(t, db, "queued-1", "queued", false)
	seedPreserveIdleInstance(t, db, "error-1", "error", false)
	seedPreserveIdleInstance(t, db, "stopped-1", "stopped", false)

	res, err := db.ArmPreserveIdle("idle-1", 60*time.Second, now)
	if err != nil || !res.Armed || res.Token == "" {
		t.Fatalf("idle arm = (%+v, %v), want armed with token", res, err)
	}

	res, err = db.ArmPreserveIdle("wait-ack", 60*time.Second, now)
	if err != nil || !res.Armed {
		t.Fatalf("waiting(ack=1) arm = (%+v, %v), want armed", res, err)
	}

	res, err = db.ArmPreserveIdle("wait-unread", 60*time.Second, now)
	if err != nil || res.Armed || res.Reason != "already_waiting" {
		t.Fatalf("waiting(ack=0) arm = (%+v, %v), want already_waiting", res, err)
	}

	for _, tc := range []struct {
		id     string
		reason string
	}{
		{"running-1", "running"},
		{"starting-1", "starting"},
		{"queued-1", "queued"},
		{"error-1", "error"},
		{"stopped-1", "stopped"},
	} {
		res, err := db.ArmPreserveIdle(tc.id, 60*time.Second, now)
		if err != nil || res.Armed || res.Reason != tc.reason {
			t.Fatalf("%s arm = (%+v, %v), want armed=false reason=%s", tc.id, res, err, tc.reason)
		}
	}

	if _, err := db.ArmPreserveIdle("missing", 60*time.Second, now); !errors.Is(err, ErrPreserveIdleNotFound) {
		t.Fatalf("missing arm err = %v, want ErrPreserveIdleNotFound", err)
	}
}

func TestArmPreserveIdle_UpsertExpiredAndSurvivesFullSave(t *testing.T) {
	db := openPreserveIdleTestDB(t)
	seedPreserveIdleInstance(t, db, "s1", "idle", true)

	t0 := time.UnixMilli(1700000000000)
	first, err := db.ArmPreserveIdle("s1", 10*time.Second, t0)
	if err != nil || !first.Armed {
		t.Fatalf("first arm = (%+v, %v)", first, err)
	}

	// Re-arming after expiration must UPSERT cleanly without PK collision.
	t1 := t0.Add(20 * time.Second)
	second, err := db.ArmPreserveIdle("s1", 60*time.Second, t1)
	if err != nil || !second.Armed || second.Token == first.Token {
		t.Fatalf("second arm = (%+v, %v), want new token", second, err)
	}

	// Full-row INSERT OR REPLACE must not delete or alter session_preserve_idle.
	if err := db.SaveInstance(&InstanceRow{
		ID:          "s1",
		Title:       "s1-renamed",
		ProjectPath: "/tmp/proj",
		GroupPath:   "AI",
		Tool:        "claude",
		Status:      "idle",
		TmuxSession: "agentdeck_s1",
		CreatedAt:   time.Now(),
	}); err != nil {
		t.Fatalf("SaveInstance: %v", err)
	}

	arms, err := db.ReadAllPreserveIdle()
	if err != nil {
		t.Fatalf("ReadAllPreserveIdle: %v", err)
	}
	arm, ok := arms["s1"]
	if !ok || arm.ArmToken != second.Token {
		t.Fatalf("arm after SaveInstance = (%+v, %v), want token %s", arm, ok, second.Token)
	}
}

func TestArmPreserveIdle_BackToBackRefreshAndRejectStaleRunning(t *testing.T) {
	db := openPreserveIdleTestDB(t)
	seedPreserveIdleInstance(t, db, "s1", "idle", true)

	t0 := time.UnixMilli(1700000000000)
	arm1, err := db.ArmPreserveIdle("s1", 60*time.Second, t0)
	if err != nil || !arm1.Armed {
		t.Fatalf("arm1 = (%+v, %v)", arm1, err)
	}
	if err := db.MarkPreserveIdleRunning("s1", arm1.Token, t0.Add(2*time.Second)); err != nil {
		t.Fatalf("MarkPreserveIdleRunning: %v", err)
	}
	// Simulate unconsumed waiting from task 1.
	if err := db.WriteStatus("s1", "waiting", "claude"); err != nil {
		t.Fatalf("WriteStatus(waiting): %v", err)
	}
	if err := db.SetAcknowledged("s1", false); err != nil {
		t.Fatalf("SetAcknowledged(false): %v", err)
	}

	// Within 30s grace: back-to-back peer send refreshes with AllowPendingWaiting=true.
	arm2, err := db.ArmPreserveIdle("s1", 60*time.Second, t0.Add(5*time.Second))
	if err != nil || !arm2.Armed || arm2.Token == arm1.Token {
		t.Fatalf("back-to-back arm2 = (%+v, %v), want refreshed token", arm2, err)
	}
	arms, _ := db.ReadAllPreserveIdle()
	if !arms["s1"].AllowPendingWaiting || arms["s1"].SeenRunning {
		t.Fatalf("arm2 row = %+v, want AllowPendingWaiting=true SeenRunning=false", arms["s1"])
	}

	// Calling a third time while waiting with active allow_pending_waiting=1
	// refreshes again (triple back-to-back peer send, P2-C).
	arm3, err := db.ArmPreserveIdle("s1", 60*time.Second, t0.Add(6*time.Second))
	if err != nil || !arm3.Armed || arm3.Token == arm2.Token {
		t.Fatalf("triple back-to-back arm3 = (%+v, %v), want refreshed token", arm3, err)
	}
	// Once that pending rearm expires, calling again on waiting(ack=0) MUST reject and clear.
	armExpired, err := db.ArmPreserveIdle("s1", 60*time.Second, t0.Add(90*time.Second))
	if err != nil || armExpired.Armed || armExpired.Reason != "already_waiting" {
		t.Fatalf("expired rearm = (%+v, %v), want already_waiting", armExpired, err)
	}
	arms, _ = db.ReadAllPreserveIdle()
	if _, exists := arms["s1"]; exists {
		t.Fatalf("stale arm should be cleared on already_waiting rejection")
	}

	// A stale seen_running (>30s old) must also reject on waiting(ack=0) and clear.
	seedPreserveIdleInstance(t, db, "s2", "idle", true)
	oldArm, _ := db.ArmPreserveIdle("s2", 60*time.Second, t0)
	_ = db.MarkPreserveIdleRunning("s2", oldArm.Token, t0.Add(1*time.Second))
	_ = db.WriteStatus("s2", "waiting", "claude")
	_ = db.SetAcknowledged("s2", false)
	rejected, err := db.ArmPreserveIdle("s2", 60*time.Second, t0.Add(45*time.Second))
	if err != nil || rejected.Armed || rejected.Reason != "already_waiting" {
		t.Fatalf("stale seen_running arm = (%+v, %v), want already_waiting", rejected, err)
	}
}

func TestConsumePreserveIdleAndAck_AtomicFromRunningDBRow(t *testing.T) {
	db := openPreserveIdleTestDB(t)
	seedPreserveIdleInstance(t, db, "s1", "idle", true)

	t0 := time.UnixMilli(1700000000000)
	arm, err := db.ArmPreserveIdle("s1", 60*time.Second, t0)
	if err != nil || !arm.Armed {
		t.Fatalf("ArmPreserveIdle: %v", err)
	}
	// DB row is still 'running' (TUI hasn't written waiting yet — P1-3 regression).
	if err := db.WriteStatus("s1", "running", "claude"); err != nil {
		t.Fatalf("WriteStatus(running): %v", err)
	}
	if err := db.MarkPreserveIdleRunning("s1", arm.Token, t0.Add(1*time.Second)); err != nil {
		t.Fatalf("MarkPreserveIdleRunning: %v", err)
	}

	// Wrong token must fail without altering row or deleting arm.
	consumed, _, err := db.ConsumePreserveIdleAndAck("s1", "wrong-token", t0.Add(5*time.Second))
	if err != nil || consumed {
		t.Fatalf("wrong token consume = (%v, %v), want false", consumed, err)
	}

	beforeMod, _ := db.LastModified()
	ackAt := t0.Add(5 * time.Second)
	consumed, stamps, err := db.ConsumePreserveIdleAndAck("s1", arm.Token, ackAt)
	if err != nil || !consumed || stamps.After <= stamps.Before {
		t.Fatalf("ConsumePreserveIdleAndAck = (%v, %+v, %v), want true with advancing stamp", consumed, stamps, err)
	}
	afterMod, _ := db.LastModified()
	if afterMod <= beforeMod || afterMod != stamps.After {
		t.Fatalf("last_modified did not advance cleanly: before=%d after=%d stamp=%d", beforeMod, afterMod, stamps.After)
	}

	statuses, err := db.ReadAllStatuses()
	if err != nil {
		t.Fatalf("ReadAllStatuses: %v", err)
	}
	st := statuses["s1"]
	if st.Status != "idle" || !st.Acknowledged || !st.AcknowledgedAt.Equal(ackAt) {
		t.Fatalf("status after consume = %+v, want idle/ack=true/at=%v", st, ackAt)
	}
	arms, _ := db.ReadAllPreserveIdle()
	if _, exists := arms["s1"]; exists {
		t.Fatalf("arm still exists after consume")
	}

	// Second consume must be a no-op.
	again, _, err := db.ConsumePreserveIdleAndAck("s1", arm.Token, ackAt.Add(time.Second))
	if err != nil || again {
		t.Fatalf("double consume = (%v, %v), want false", again, err)
	}
}

func TestConsumePreserveIdleAndAck_DoesNotOverwriteStopped(t *testing.T) {
	db := openPreserveIdleTestDB(t)
	t0 := time.UnixMilli(1700000000000)
	for _, blocked := range []string{"stopped", "starting", "error", "queued"} {
		id := "s-blocked-" + blocked
		seedPreserveIdleInstance(t, db, id, "idle", true)
		arm, _ := db.ArmPreserveIdle(id, 60*time.Second, t0)
		_ = db.SetAcknowledged(id, false)
		_ = db.WriteStatus(id, blocked, "claude")

		ackAt := t0.Add(2 * time.Second)
		consumed, _, err := db.ConsumePreserveIdleAndAck(id, arm.Token, ackAt)
		if err != nil || consumed {
			t.Fatalf("%s consume = (%v, %v), want false", blocked, consumed, err)
		}
		statuses, _ := db.ReadAllStatuses()
		if statuses[id].Status != blocked || statuses[id].Acknowledged {
			t.Fatalf("%s status clobbered: %+v", blocked, statuses[id])
		}
	}
}

func TestCancelAndPrunePreserveIdle(t *testing.T) {
	db := openPreserveIdleTestDB(t)
	seedPreserveIdleInstance(t, db, "s-cancel", "idle", true)
	seedPreserveIdleInstance(t, db, "s-expired", "idle", true)
	seedPreserveIdleInstance(t, db, "s-fresh-run", "idle", true)
	seedPreserveIdleInstance(t, db, "s-stale-run", "idle", true)
	seedPreserveIdleInstance(t, db, "s-orphan", "idle", true)

	t0 := time.UnixMilli(1700000000000)
	aCancel, _ := db.ArmPreserveIdle("s-cancel", 60*time.Second, t0)
	if ok, err := db.CancelPreserveIdle("s-cancel", "bad-token"); err != nil || ok {
		t.Fatalf("wrong token cancel = (%v, %v)", ok, err)
	}
	if ok, err := db.CancelPreserveIdle("s-cancel", aCancel.Token); err != nil || !ok {
		t.Fatalf("valid cancel = (%v, %v)", ok, err)
	}

	_, _ = db.ArmPreserveIdle("s-expired", 10*time.Second, t0)
	aFresh, _ := db.ArmPreserveIdle("s-fresh-run", 10*time.Second, t0)
	_ = db.MarkPreserveIdleRunning("s-fresh-run", aFresh.Token, t0.Add(10*time.Minute))

	aStale, _ := db.ArmPreserveIdle("s-stale-run", 10*time.Second, t0)
	_ = db.MarkPreserveIdleRunning("s-stale-run", aStale.Token, t0.Add(1*time.Minute))
	// Confirmed non-delivery cancel by exact token succeeds even if seen_running=1 (P2-B).
	aCancelRun, _ := db.ArmPreserveIdle("s-cancel", 60*time.Second, t0)
	_ = db.MarkPreserveIdleRunning("s-cancel", aCancelRun.Token, t0.Add(1*time.Second))
	if ok, err := db.CancelPreserveIdle("s-cancel", aCancelRun.Token); err != nil || !ok {
		t.Fatalf("cancel by exact token with seen_running=1 = (%v, %v), want true", ok, err)
	}

	_, _ = db.ArmPreserveIdle("s-orphan", 60*time.Second, t0)
	if _, err := db.DB().Exec(`DELETE FROM instances WHERE id = 's-orphan'`); err != nil {
		t.Fatalf("delete orphan instance: %v", err)
	}

	now := t0.Add(11 * time.Minute)
	if err := db.PruneStalePreserveIdle(now, 5*time.Minute); err != nil {
		t.Fatalf("PruneStalePreserveIdle: %v", err)
	}
	arms, _ := db.ReadAllPreserveIdle()
	if len(arms) != 1 {
		t.Fatalf("remaining arms after prune = %+v, want only s-fresh-run", arms)
	}
	if _, ok := arms["s-fresh-run"]; !ok {
		t.Fatalf("s-fresh-run should survive prune while heartbeat is fresh")
	}
}
