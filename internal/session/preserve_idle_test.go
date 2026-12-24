package session

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/asheshgoplani/agent-deck/internal/statedb"
	"github.com/asheshgoplani/agent-deck/internal/tmux"
)

func openSessionPreserveIdleDB(t *testing.T) *statedb.StateDB {
	t.Helper()
	db, err := statedb.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return db
}

func makePreserveIdleInstance(t *testing.T, db *statedb.StateDB, id, tool string, dbStatus string, ack bool) *Instance {
	t.Helper()
	inst := NewInstanceWithTool(id, "/tmp/proj", tool)
	inst.ID = id
	inst.Status = Status(dbStatus)
	inst.tmuxSession = tmux.NewSession(id, "/tmp/proj")
	if err := db.SaveInstance(&statedb.InstanceRow{
		ID:          id,
		Title:       id,
		ProjectPath: "/tmp/proj",
		GroupPath:   "AI",
		Tool:        tool,
		Status:      dbStatus,
		TmuxSession: inst.tmuxSession.Name,
		CreatedAt:   time.Now(),
	}); err != nil {
		t.Fatalf("SaveInstance: %v", err)
	}
	if err := db.SetAcknowledged(id, ack); err != nil {
		t.Fatalf("SetAcknowledged: %v", err)
	}
	return inst
}

func TestReconcilePreserveIdle_NormalTurnReturnsToIdleAndUpdatesAck(t *testing.T) {
	db := openSessionPreserveIdleDB(t)
	inst := makePreserveIdleInstance(t, db, "claude-1", "claude", "idle", true)

	t0 := time.UnixMilli(1700000000000)
	armRes, err := db.ArmPreserveIdle(inst.ID, 60*time.Second, t0)
	if err != nil || !armRes.Armed {
		t.Fatalf("ArmPreserveIdle = (%+v, %v)", armRes, err)
	}

	// Step 1: enters running; DB status becomes running.
	inst.SetStatusThreadSafe(StatusRunning)
	_ = db.WriteStatus(inst.ID, "running", "claude")
	arms, _ := db.ReadAllPreserveIdle()
	outcome, _ := ReconcilePreserveIdle(db, inst, arms[inst.ID], false, t0.Add(2*time.Second))
	if outcome != PreserveIdleNoop {
		t.Fatalf("running outcome = %v, want Noop", outcome)
	}
	arms, _ = db.ReadAllPreserveIdle()
	if !arms[inst.ID].SeenRunning {
		t.Fatalf("expected SeenRunning=true after running tick")
	}

	// Step 2: long task finishes 15 minutes later (past 60s arm TTL!), DB still says running.
	tEnd := t0.Add(15 * time.Minute)
	inst.mu.Lock()
	inst.hookStatus = "waiting"
	inst.hookEvent = "Stop"
	inst.hookLastUpdate = tEnd.Truncate(time.Second)
	inst.hookReceivedAt = tEnd.Add(500 * time.Millisecond)
	inst.Status = StatusWaiting
	inst.mu.Unlock()
	inst.tmuxSession.ResetAcknowledged()
	inst.tmuxSession.SeedCachedPaneForTest("❯ ", tmux.SubstateIdleAtEmptyPrompt, tEnd)

	outcome, stamps := ReconcilePreserveIdle(db, inst, arms[inst.ID], false, tEnd)
	if outcome != PreserveIdleConsumedToIdle || stamps.After == 0 {
		t.Fatalf("turn-end outcome = (%v, %+v), want ConsumedToIdle with stamps", outcome, stamps)
	}
	if inst.GetStatusThreadSafe() != StatusIdle {
		t.Fatalf("in-memory status = %s, want idle", inst.GetStatusThreadSafe())
	}
	if !inst.tmuxSession.IsAcknowledged() {
		t.Fatalf("tmuxSession not acknowledged")
	}
	if !HookPredatesVisit(inst.hookLastUpdate, time.Time{}, inst.AcknowledgedAt()) {
		t.Fatalf("HookPredatesVisit(zero received) failed: hook=%v ack=%v", inst.hookLastUpdate, inst.AcknowledgedAt())
	}
	if !HookPredatesVisit(inst.hookLastUpdate, inst.hookReceivedAt, inst.AcknowledgedAt()) {
		t.Fatalf("HookPredatesVisit(with received) failed: recv=%v ack=%v", inst.hookReceivedAt, inst.AcknowledgedAt())
	}
	statuses, _ := db.ReadAllStatuses()
	if statuses[inst.ID].Status != "idle" || !statuses[inst.ID].Acknowledged {
		t.Fatalf("DB status after consume = %+v, want idle/ack=true", statuses[inst.ID])
	}
}

func TestReconcilePreserveIdle_DBLagDoesNotSwallowPreExistingHumanWaiting(t *testing.T) {
	db := openSessionPreserveIdleDB(t)
	// DB still says idle (lagged), while TUI already observed a human waiting turn at t0-5s.
	inst := makePreserveIdleInstance(t, db, "codex-lag", "codex", "idle", true)

	t0 := time.UnixMilli(1700000000000)
	armRes, err := db.ArmPreserveIdle(inst.ID, 60*time.Second, t0)
	if err != nil || !armRes.Armed {
		t.Fatalf("ArmPreserveIdle = (%+v, %v)", armRes, err)
	}

	inst.mu.Lock()
	inst.hookStatus = "waiting"
	inst.hookEvent = "Stop"
	inst.hookLastUpdate = t0.Add(-5 * time.Second) // strictly BEFORE armed_at
	inst.Status = StatusWaiting
	inst.mu.Unlock()
	inst.tmuxSession.ResetAcknowledged()
	inst.tmuxSession.SeedCachedPaneForTest("› ", tmux.SubstateNone, t0.Add(-5*time.Second))

	arms, _ := db.ReadAllPreserveIdle()
	outcome, _ := ReconcilePreserveIdle(db, inst, arms[inst.ID], false, t0.Add(1*time.Second))
	if outcome != PreserveIdleCleared {
		t.Fatalf("DB lag outcome = %v, want Cleared", outcome)
	}
	if inst.GetStatusThreadSafe() != StatusWaiting {
		t.Fatalf("pre-existing human waiting was swallowed: status=%s", inst.GetStatusThreadSafe())
	}
	arms, _ = db.ReadAllPreserveIdle()
	if _, exists := arms[inst.ID]; exists {
		t.Fatalf("arm should be cleared when stale waiting rejected")
	}
}

func TestReconcilePreserveIdle_FastTurnSameSecondBoundaryUsesReceivedAt(t *testing.T) {
	db := openSessionPreserveIdleDB(t)
	inst := makePreserveIdleInstance(t, db, "codex-fast", "codex", "idle", true)

	// Arm at T.900s; Stop hook payload timestamp truncates to T.000s,
	// while high-precision hookReceivedAt is T.950s (P1-B).
	tBase := time.Unix(1700000000, 0)
	tArm := tBase.Add(900 * time.Millisecond)
	armRes, _ := db.ArmPreserveIdle(inst.ID, 60*time.Second, tArm)

	inst.mu.Lock()
	inst.hookStatus = "waiting"
	inst.hookEvent = "Stop"
	inst.hookLastUpdate = tBase // truncated second <= tArm!
	inst.hookReceivedAt = tBase.Add(950 * time.Millisecond)
	inst.Status = StatusWaiting
	inst.mu.Unlock()
	inst.tmuxSession.ResetAcknowledged()
	inst.tmuxSession.SeedCachedPaneForTest("› ", tmux.SubstateNone, tBase.Add(950*time.Millisecond))

	arms, _ := db.ReadAllPreserveIdle()
	if arms[inst.ID].ArmToken != armRes.Token {
		t.Fatalf("unexpected token")
	}
	outcome, _ := ReconcilePreserveIdle(db, inst, arms[inst.ID], false, tBase.Add(1200*time.Millisecond))
	if outcome != PreserveIdleConsumedToIdle || inst.GetStatusThreadSafe() != StatusIdle {
		t.Fatalf("same-second fast turn outcome=%v status=%s, want ConsumedToIdle/idle", outcome, inst.GetStatusThreadSafe())
	}
}

func TestReconcilePreserveIdle_TrackerInitAfterArmDoesNotSwallowWaiting(t *testing.T) {
	db := openSessionPreserveIdleDB(t)
	inst := makePreserveIdleInstance(t, db, "agy-init", "antigravity", "idle", true)

	t0 := time.UnixMilli(1700000000000)
	_, _ = db.ArmPreserveIdle(inst.ID, 60*time.Second, t0)

	// Simulate tracker initialized after arm (lastChangeTime = t0+2s) with NO
	// seen_running and NO post-arm hook (P1-A): must NOT consume pre-existing waiting.
	inst.SetStatusThreadSafe(StatusWaiting)
	inst.tmuxSession.SeedCachedPaneForTest("Old unread answer\n\n>\n", tmux.SubstateNone, t0.Add(2*time.Second))

	arms, _ := db.ReadAllPreserveIdle()
	outcome, _ := ReconcilePreserveIdle(db, inst, arms[inst.ID], false, t0.Add(3*time.Second))
	if outcome != PreserveIdleCleared || inst.GetStatusThreadSafe() != StatusWaiting {
		t.Fatalf("tracker-init waiting outcome=%v status=%s, want Cleared/waiting", outcome, inst.GetStatusThreadSafe())
	}
}

func TestReconcilePreserveIdle_BackToBackScenario7WaitsForTask2(t *testing.T) {
	db := openSessionPreserveIdleDB(t)
	inst := makePreserveIdleInstance(t, db, "claude-b2b", "claude", "idle", true)

	t0 := time.UnixMilli(1700000000000)
	arm1, _ := db.ArmPreserveIdle(inst.ID, 60*time.Second, t0)
	_ = db.MarkPreserveIdleRunning(inst.ID, arm1.Token, t0.Add(2*time.Second))
	_ = db.WriteStatus(inst.ID, "waiting", "claude")
	_ = db.SetAcknowledged(inst.ID, false)

	// Task 1 ended at t0+3s; before TUI sweeps, Task 2 re-arms at t0+4s.
	tTask1End := t0.Add(3 * time.Second)
	tArm2 := t0.Add(4 * time.Second)
	arm2, err := db.ArmPreserveIdle(inst.ID, 60*time.Second, tArm2)
	if err != nil || !arm2.Armed {
		t.Fatalf("arm2 = (%+v, %v)", arm2, err)
	}

	// Sweep at t0+4.5s still sees Task 1's waiting (hookLastUpdate <= tArm2).
	inst.mu.Lock()
	inst.hookStatus = "waiting"
	inst.hookEvent = "Stop"
	inst.hookLastUpdate = tTask1End
	inst.Status = StatusWaiting
	inst.mu.Unlock()
	inst.tmuxSession.SeedCachedPaneForTest("❯ ", tmux.SubstateIdleAtEmptyPrompt, tTask1End)

	arms, _ := db.ReadAllPreserveIdle()
	outcome, _ := ReconcilePreserveIdle(db, inst, arms[inst.ID], false, t0.Add(4500*time.Millisecond))
	if outcome != PreserveIdleNoop {
		t.Fatalf("task1 residual waiting should Noop (wait for task2), got %v", outcome)
	}
	if inst.GetStatusThreadSafe() != StatusWaiting {
		t.Fatalf("task1 residual waiting should not consume early")
	}
	// Arm must still exist for Task 2.
	arms, _ = db.ReadAllPreserveIdle()
	if _, ok := arms[inst.ID]; !ok {
		t.Fatalf("task2 arm was prematurely deleted")
	}

	// Now Task 2 runs and completes.
	inst.SetStatusThreadSafe(StatusRunning)
	ReconcilePreserveIdle(db, inst, arms[inst.ID], false, t0.Add(5*time.Second))
	arms, _ = db.ReadAllPreserveIdle()
	if !arms[inst.ID].SeenRunning || arms[inst.ID].AllowPendingWaiting {
		t.Fatalf("after task2 running, arm = %+v", arms[inst.ID])
	}

	tTask2End := t0.Add(8 * time.Second)
	inst.mu.Lock()
	inst.hookLastUpdate = tTask2End
	inst.Status = StatusWaiting
	inst.mu.Unlock()
	outcome, _ = ReconcilePreserveIdle(db, inst, arms[inst.ID], false, tTask2End)
	if outcome != PreserveIdleConsumedToIdle || inst.GetStatusThreadSafe() != StatusIdle {
		t.Fatalf("task2 completion = (%v, %s), want ConsumedToIdle/idle", outcome, inst.GetStatusThreadSafe())
	}
}

func TestReconcilePreserveIdle_BlocksUnsafeSubstatesAndPrompts(t *testing.T) {
	t0 := time.UnixMilli(1700000000000)

	cases := []struct {
		name      string
		tool      string
		hookEvent string
		substate  tmux.Substate
		pane      string
	}{
		{"claude permission hook", "claude", "PermissionRequest", tmux.SubstateIdleAtEmptyPrompt, "❯ "},
		{"claude notification hook", "claude", "Notification", tmux.SubstateIdleAtEmptyPrompt, "❯ "},
		{"claude interactive menu", "claude", "Stop", tmux.SubstateInteractiveMenu, "❯ "},
		{"codex usage limit", "codex", "Stop", tmux.SubstateUsageLimit, "› "},
		{"codex model limit", "codex", "Stop", tmux.SubstateModelLimit, "› "},
		{"codex unknown screen without stop hook", "codex", "", tmux.SubstateNone, "some arbitrary screen without composer"},
		{"agy trust dialog", "antigravity", "", tmux.SubstateNone, "Do you trust this workspace?\n> "},
		{"agy allow once dialog", "antigravity", "", tmux.SubstateNone, "Allow once / Allow always\n> "},
		{"agy quota notice", "antigravity", "", tmux.SubstateNone, "You have reached your quota limit\n> "},
		{"agy empty cache fail-safe", "antigravity", "", tmux.SubstateNone, ""},
		{"agy still thinking", "antigravity", "", tmux.SubstateNone, "Thinking...\n> "},
		{"agy live 8-dot spinner above composer", "antigravity", "", tmux.SubstateNone, "⣻ Analyzing detector... 5s\n────────────────\n>\n────────────────\nDebug · ctx 28% · auto · main\n"},
		{"codex running substate without clean hook", "codex", "", tmux.SubstateRunning, "› "},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := openSessionPreserveIdleDB(t)
			inst := makePreserveIdleInstance(t, db, "s-block", tc.tool, "idle", true)
			armRes, _ := db.ArmPreserveIdle(inst.ID, 60*time.Second, t0)
			_ = db.MarkPreserveIdleRunning(inst.ID, armRes.Token, t0.Add(time.Second))

			inst.mu.Lock()
			inst.hookStatus = "waiting"
			inst.hookEvent = tc.hookEvent
			inst.hookLastUpdate = t0.Add(3 * time.Second)
			inst.Status = StatusWaiting
			inst.mu.Unlock()
			inst.tmuxSession.SeedCachedPaneForTest(tc.pane, tc.substate, t0.Add(3*time.Second))

			arms, _ := db.ReadAllPreserveIdle()
			outcome, _ := ReconcilePreserveIdle(db, inst, arms[inst.ID], false, t0.Add(4*time.Second))
			if outcome != PreserveIdleCleared {
				t.Fatalf("outcome = %v, want Cleared", outcome)
			}
			if inst.GetStatusThreadSafe() != StatusWaiting {
				t.Fatalf("unsafe waiting was swallowed to %s", inst.GetStatusThreadSafe())
			}
		})
	}
}

func TestReconcilePreserveIdle_CleanAntigravityPaneConsumes(t *testing.T) {
	db := openSessionPreserveIdleDB(t)
	inst := makePreserveIdleInstance(t, db, "agy-1", "antigravity", "idle", true)
	t0 := time.UnixMilli(1700000000000)
	armRes, _ := db.ArmPreserveIdle(inst.ID, 60*time.Second, t0)
	_ = db.MarkPreserveIdleRunning(inst.ID, armRes.Token, t0.Add(time.Second))

	inst.SetStatusThreadSafe(StatusWaiting)
	inst.tmuxSession.SeedCachedPaneForTest("Done reviewing the patch.\n\n> \n", tmux.SubstateNone, t0.Add(5*time.Second))

	arms, _ := db.ReadAllPreserveIdle()
	outcome, _ := ReconcilePreserveIdle(db, inst, arms[inst.ID], false, t0.Add(6*time.Second))
	if outcome != PreserveIdleConsumedToIdle || inst.GetStatusThreadSafe() != StatusIdle {
		t.Fatalf("clean agy outcome=%v status=%s, want ConsumedToIdle/idle", outcome, inst.GetStatusThreadSafe())
	}
}

func TestReconcilePreserveIdle_ViewersDisarmImmediately(t *testing.T) {
	db := openSessionPreserveIdleDB(t)
	inst := makePreserveIdleInstance(t, db, "claude-v", "claude", "idle", true)
	t0 := time.UnixMilli(1700000000000)
	armRes, _ := db.ArmPreserveIdle(inst.ID, 60*time.Second, t0)
	_ = db.MarkPreserveIdleRunning(inst.ID, armRes.Token, t0.Add(time.Second))

	inst.SetStatusThreadSafe(StatusWaiting)
	inst.tmuxSession.SeedCachedPaneForTest("❯ ", tmux.SubstateIdleAtEmptyPrompt, t0.Add(3*time.Second))

	arms, _ := db.ReadAllPreserveIdle()
	outcome, _ := ReconcilePreserveIdle(db, inst, arms[inst.ID], true, t0.Add(4*time.Second))
	if outcome != PreserveIdleCleared || inst.GetStatusThreadSafe() != StatusWaiting {
		t.Fatalf("active viewer outcome=%v status=%s, want Cleared/waiting", outcome, inst.GetStatusThreadSafe())
	}
}

func TestReconcilePreserveIdle_CodexAgentTurnCompleteWithStaleRunningSubstate(t *testing.T) {
	db := openSessionPreserveIdleDB(t)
	inst := makePreserveIdleInstance(t, db, "codex-hook", "codex", "idle", true)
	t0 := time.UnixMilli(1700000000000)

	armRes, err := db.ArmPreserveIdle(inst.ID, 60*time.Second, t0)
	if err != nil || !armRes.Armed {
		t.Fatalf("ArmPreserveIdle = (%+v, %v)", armRes, err)
	}
	_ = db.MarkPreserveIdleRunning(inst.ID, armRes.Token, t0.Add(2*time.Second))

	// Previous running capture cached SubstateRunning + "esc to interrupt" at t0+5s.
	inst.tmuxSession.SeedCachedPaneForTest("Working (esc to interrupt)\n› ", tmux.SubstateRunning, t0.Add(5*time.Second))

	// Codex emits agent-turn-complete at t0+10s, flipping Status to StatusWaiting
	// before a new pane capture refreshes CachedSubstate.
	tEnd := t0.Add(10 * time.Second)
	inst.mu.Lock()
	inst.hookStatus = "waiting"
	inst.hookEvent = "agent-turn-complete"
	inst.hookLastUpdate = tEnd.Truncate(time.Second)
	inst.hookReceivedAt = tEnd
	inst.Status = StatusWaiting
	inst.mu.Unlock()
	inst.tmuxSession.ResetAcknowledged()

	arms, _ := db.ReadAllPreserveIdle()
	outcome, stamps := ReconcilePreserveIdle(db, inst, arms[inst.ID], false, tEnd.Add(500*time.Millisecond))
	if outcome != PreserveIdleConsumedToIdle || stamps.After == 0 || inst.GetStatusThreadSafe() != StatusIdle {
		t.Fatalf("codex agent-turn-complete outcome=(%v,%+v) status=%s, want ConsumedToIdle/idle",
			outcome, stamps, inst.GetStatusThreadSafe())
	}
}

func TestReconcilePreserveIdle_ClaudeStopWithStaleRunningSubstate(t *testing.T) {
	db := openSessionPreserveIdleDB(t)
	inst := makePreserveIdleInstance(t, db, "claude-stale-sub", "claude", "idle", true)
	t0 := time.UnixMilli(1700000000000)

	armRes, _ := db.ArmPreserveIdle(inst.ID, 60*time.Second, t0)
	_ = db.MarkPreserveIdleRunning(inst.ID, armRes.Token, t0.Add(2*time.Second))
	inst.tmuxSession.SeedCachedPaneForTest("✳ Working…\n❯ ", tmux.SubstateRunning, t0.Add(4*time.Second))

	tEnd := t0.Add(9 * time.Second)
	inst.mu.Lock()
	inst.hookStatus = "waiting"
	inst.hookEvent = "Stop"
	inst.hookLastUpdate = tEnd.Truncate(time.Second)
	inst.hookReceivedAt = tEnd
	inst.Status = StatusWaiting
	inst.mu.Unlock()
	inst.tmuxSession.ResetAcknowledged()

	arms, _ := db.ReadAllPreserveIdle()
	outcome, _ := ReconcilePreserveIdle(db, inst, arms[inst.ID], false, tEnd.Add(300*time.Millisecond))
	if outcome != PreserveIdleConsumedToIdle || inst.GetStatusThreadSafe() != StatusIdle {
		t.Fatalf("claude stale running substate outcome=%v status=%s, want ConsumedToIdle/idle",
			outcome, inst.GetStatusThreadSafe())
	}
}

func TestReconcilePreserveIdle_CodexPostHookRunningHoldsPendingThenConsumes(t *testing.T) {
	db := openSessionPreserveIdleDB(t)
	inst := makePreserveIdleInstance(t, db, "codex-pending", "codex", "idle", true)
	t0 := time.UnixMilli(1700000000000)

	armRes, _ := db.ArmPreserveIdle(inst.ID, 60*time.Second, t0)
	_ = db.MarkPreserveIdleRunning(inst.ID, armRes.Token, t0.Add(2*time.Second))

	tEnd := t0.Add(10 * time.Second)
	inst.mu.Lock()
	inst.hookStatus = "waiting"
	inst.hookEvent = "agent-turn-complete"
	inst.hookLastUpdate = tEnd.Truncate(time.Second)
	inst.hookReceivedAt = tEnd
	inst.Status = StatusWaiting
	inst.mu.Unlock()
	inst.tmuxSession.ResetAcknowledged()
	// Capture taken AFTER hook still showed running during terminal redraw.
	inst.tmuxSession.SeedCachedPaneForTest("Working (esc to interrupt)\n› ", tmux.SubstateRunning, tEnd.Add(200*time.Millisecond))

	arms, _ := db.ReadAllPreserveIdle()
	outcome, _ := ReconcilePreserveIdle(db, inst, arms[inst.ID], false, tEnd.Add(1*time.Second))
	if outcome != PreserveIdleNoop || inst.GetStatusThreadSafe() != StatusWaiting {
		t.Fatalf("post-hook running within grace should Noop, got outcome=%v status=%s", outcome, inst.GetStatusThreadSafe())
	}
	if arms, _ = db.ReadAllPreserveIdle(); arms[inst.ID].ArmToken == "" {
		t.Fatalf("arm was prematurely cleared during post-hook redraw grace")
	}

	// Next poll captures settled idle composer -> consumes cleanly.
	inst.tmuxSession.SeedCachedPaneForTest("› ", tmux.SubstateIdleAtEmptyPrompt, tEnd.Add(2*time.Second))
	outcome, _ = ReconcilePreserveIdle(db, inst, arms[inst.ID], false, tEnd.Add(3*time.Second))
	if outcome != PreserveIdleConsumedToIdle || inst.GetStatusThreadSafe() != StatusIdle {
		t.Fatalf("settled post-hook capture outcome=%v status=%s, want ConsumedToIdle/idle",
			outcome, inst.GetStatusThreadSafe())
	}
}

func TestReconcilePreserveIdle_CodexPostHookRunningTimeoutClears(t *testing.T) {
	db := openSessionPreserveIdleDB(t)
	inst := makePreserveIdleInstance(t, db, "codex-pending-timeout", "codex", "idle", true)
	t0 := time.UnixMilli(1700000000000)

	armRes, _ := db.ArmPreserveIdle(inst.ID, 60*time.Second, t0)
	_ = db.MarkPreserveIdleRunning(inst.ID, armRes.Token, t0.Add(2*time.Second))

	tEnd := t0.Add(10 * time.Second)
	inst.mu.Lock()
	inst.hookStatus = "waiting"
	inst.hookEvent = "agent-turn-complete"
	inst.hookLastUpdate = tEnd.Truncate(time.Second)
	inst.hookReceivedAt = tEnd
	inst.Status = StatusWaiting
	inst.mu.Unlock()
	inst.tmuxSession.SeedCachedPaneForTest("Working (esc to interrupt)\n› ", tmux.SubstateRunning, tEnd.Add(2*time.Second))

	arms, _ := db.ReadAllPreserveIdle()
	outcome, _ := ReconcilePreserveIdle(db, inst, arms[inst.ID], false, tEnd.Add(preserveIdleHookSettleGrace+time.Second))
	if outcome != PreserveIdleCleared || inst.GetStatusThreadSafe() != StatusWaiting {
		t.Fatalf("post-hook running past grace should Clear, got outcome=%v status=%s", outcome, inst.GetStatusThreadSafe())
	}
}
