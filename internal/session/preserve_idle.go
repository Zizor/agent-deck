package session

import (
	"context"
	"strings"
	"time"

	"github.com/asheshgoplani/agent-deck/internal/statedb"
	"github.com/asheshgoplani/agent-deck/internal/tmux"
)

// PreserveIdleRunningHeartbeatInterval bounds how often running sessions
// refresh seen_running_at in SQLite.
const PreserveIdleRunningHeartbeatInterval = 10 * time.Second

// PreserveIdleRunningStaleAfter is how long a seen_running=1 row may stay
// without a heartbeat before PruneStalePreserveIdle deletes it (e.g. after a
// TUI/daemon crash).
const PreserveIdleRunningStaleAfter = 5 * time.Minute

// preserveIdleViewerProbeTimeout bounds a fallback tmux viewer check when the
// viewer cache is cold (e.g. daemon-only mode with no live TUI).
const preserveIdleViewerProbeTimeout = 500 * time.Millisecond

// preserveIdleHookSettleGrace bounds how long ReconcilePreserveIdle waits for
// a post-hook SubstateRunning cache to settle before disarming fail-safe.
const preserveIdleHookSettleGrace = 10 * time.Second

type preserveIdleRestingState int

const (
	preserveIdleRestingUnsafe preserveIdleRestingState = iota
	preserveIdleRestingPending
	preserveIdleRestingClean
)
// PreserveIdleOutcome reports what ReconcilePreserveIdle did for an instance.
type PreserveIdleOutcome int

const (
	PreserveIdleNoop PreserveIdleOutcome = iota
	PreserveIdleConsumedToIdle
	PreserveIdleCleared
)

var antigravityBlockingMarkers = []string{
	"trust this workspace",
	"do you trust",
	"sign in to",
	"enter to confirm",
	"allow once",
	"allow always",
	"press enter to continue",
	"select an option",
	"usage limit",
	"rate limit",
	"quota",
	"error:",
}

var antigravityBusyMarkers = []string{
	"running command...",
	"thinking...",
	"working...",
	"generating...",
	"searching...",
	"reading...",
	"editing...",
	"writing...",
	"esc to cancel",
	"ctrl+c to cancel",
}

// HasActiveViewersForPreserveIdle reports whether a human tmux client is
// currently attached to inst. When the non-blocking viewer cache is cold
// (such as daemon-only mode), it runs a bounded probe and conservatively
// returns true if the viewer state cannot be confirmed.
func HasActiveViewersForPreserveIdle(inst *Instance) bool {
	if inst == nil {
		return false
	}
	if viewers, known := inst.ViewersCached(); known {
		return len(viewers) > 0
	}
	ctx, cancel := context.WithTimeout(context.Background(), preserveIdleViewerProbeTimeout)
	defer cancel()
	viewers, ok := inst.Viewers(ctx)
	if !ok {
		return true
	}
	return len(viewers) > 0
}

// ReconcilePreserveIdle reconciles one armed session against its freshly
// sampled status. It never triggers tmux pane captures (using only cached
// prepared frames and side-effect-free checks) and is shared by both the owner
// TUI and TransitionDaemon.
//
// When PreserveIdleConsumedToIdle is returned, stamps carries the StateDB
// last_modified bump so a calling TUI can adopt its own write.
func ReconcilePreserveIdle(
	db *statedb.StateDB,
	inst *Instance,
	arm statedb.PreserveIdleArm,
	hasViewers bool,
	now time.Time,
) (PreserveIdleOutcome, statedb.WriteStamps) {
	if db == nil || inst == nil {
		return PreserveIdleNoop, statedb.WriteStamps{}
	}
	if now.IsZero() {
		now = time.Now()
	}

	// Active human viewer attached to this pane: disarm immediately so human
	// interaction follows normal waiting/idle semantics.
	if hasViewers {
		_ = db.ClearPreserveIdle(inst.ID)
		return PreserveIdleCleared, statedb.WriteStamps{}
	}

	switch inst.GetStatusThreadSafe() {
	case StatusRunning:
		if !arm.SeenRunning || arm.SeenRunningAt.IsZero() || now.Sub(arm.SeenRunningAt) >= PreserveIdleRunningHeartbeatInterval {
			_ = db.MarkPreserveIdleRunning(inst.ID, arm.ArmToken, now)
		}
		return PreserveIdleNoop, statedb.WriteStamps{}

	case StatusIdle:
		if arm.SeenRunning || now.After(arm.ExpiresAt) {
			_ = db.ClearPreserveIdle(inst.ID)
			return PreserveIdleCleared, statedb.WriteStamps{}
		}
		return PreserveIdleNoop, statedb.WriteStamps{}

	case StatusError, StatusStopped, StatusQueued:
		_ = db.ClearPreserveIdle(inst.ID)
		return PreserveIdleCleared, statedb.WriteStamps{}

	case StatusWaiting:
		switch classifyPreserveIdleRestingState(inst, now) {
		case preserveIdleRestingPending:
			// Clean completion hook arrived, but a fresh post-hook pane capture
			// still shows running. Wait for the next tick to settle rather than
			// swallowing or prematurely deleting the arm.
			return PreserveIdleNoop, statedb.WriteStamps{}
		case preserveIdleRestingUnsafe:
			_ = db.ClearPreserveIdle(inst.ID)
			return PreserveIdleCleared, statedb.WriteStamps{}
		}

		_, _, hookUpdatedAt, hookReceivedAt := inst.HookSnapshot()
		ready := arm.SeenRunning
		if !ready {
			if now.After(arm.ExpiresAt) {
				_ = db.ClearPreserveIdle(inst.ID)
				return PreserveIdleCleared, statedb.WriteStamps{}
			}
			if completionEvidenceAfterArm(arm.ArmedAt, hookUpdatedAt, hookReceivedAt) {
				ready = true
			} else if arm.AllowPendingWaiting {
				// Task 1's unconsumed peer waiting while task 2 is starting:
				// wait for task 2 to enter running or produce newer evidence.
				return PreserveIdleNoop, statedb.WriteStamps{}
			} else {
				// Pre-existing human waiting (or unprovable fast turn without
				// post-arm hook evidence): fail-safe by clearing the arm and
				// keeping waiting so unread human replies are never swallowed.
				_ = db.ClearPreserveIdle(inst.ID)
				return PreserveIdleCleared, statedb.WriteStamps{}
			}
		}

		ackAt := computePreserveIdleAckAt(now, hookUpdatedAt, hookReceivedAt)
		consumed, stamps, err := db.ConsumePreserveIdleAndAck(inst.ID, arm.ArmToken, ackAt)
		if err != nil || !consumed {
			return PreserveIdleNoop, statedb.WriteStamps{}
		}
		inst.AcknowledgeVisitAt(ackAt)
		inst.SetStatusThreadSafe(StatusIdle)
		return PreserveIdleConsumedToIdle, stamps

	default:
		return PreserveIdleNoop, statedb.WriteStamps{}
	}
}

// computePreserveIdleAckAt chooses a visit timestamp that is strictly past both
// high-precision hookReceivedAt and second-truncated hookUpdatedAt so
// HookPredatesVisit(hookUpdatedAt, hookReceivedAt, ackAt) AND
// HookPredatesVisit(hookUpdatedAt, time.Time{}, ackAt) both evaluate true.
func computePreserveIdleAckAt(now, hookUpdatedAt, hookReceivedAt time.Time) time.Time {
	ackAt := now
	if !hookReceivedAt.IsZero() && !hookReceivedAt.Before(ackAt) {
		ackAt = hookReceivedAt.Add(time.Millisecond)
	}
	if !hookUpdatedAt.IsZero() {
		// HookPredatesVisit with zero received compares updated.Before(visit.Truncate(time.Second)).
		minVisitForSecondHook := hookUpdatedAt.Truncate(time.Second).Add(time.Second)
		if ackAt.Truncate(time.Second).Before(minVisitForSecondHook) {
			ackAt = minVisitForSecondHook
		}
	}
	return ackAt
}

func isCleanCompletionHook(tool, hookStatus, hookEvent string) bool {
	if hookStatus != "waiting" {
		return false
	}
	switch {
	case IsClaudeCompatible(tool):
		return hookEvent == "Stop"
	case IsCodexCompatible(tool):
		return hookEvent == "Stop" || hookEvent == "agent-turn-complete"
	default:
		return false
	}
}

func effectiveHookTime(hookUpdatedAt, hookReceivedAt time.Time) time.Time {
	if !hookReceivedAt.IsZero() {
		return hookReceivedAt
	}
	if !hookUpdatedAt.IsZero() {
		// Second-truncated payload timestamps cover the full second [T, T+1s).
		return hookUpdatedAt.Truncate(time.Second).Add(time.Second)
	}
	return time.Time{}
}

// classifyPreserveIdleRestingState requires positive tool-aware evidence that a
// waiting session ended cleanly and is not blocked on a permission prompt,
// interactive menu, transcript usage/model limit, or error banner.
func classifyPreserveIdleRestingState(inst *Instance, now time.Time) preserveIdleRestingState {
	hookStatus, hookEvent, hookUpdatedAt, hookReceivedAt := inst.HookSnapshot()
	if hookEvent == "PermissionRequest" || hookEvent == "Notification" {
		return preserveIdleRestingUnsafe
	}

	// Side-effect-free transcript limit check (usage-limit, model-limit,
	// account-blocked) — CachedSubstate deliberately skips transcript I/O.
	if limit := inst.transcriptLimit(); limit.Kind != tmux.SubstateNone {
		return preserveIdleRestingUnsafe
	}

	tool := inst.GetToolThreadSafe()
	cleanHook := isCleanCompletionHook(tool, hookStatus, hookEvent)
	sub := inst.CachedSubstate()
	switch sub {
	case tmux.SubstateNone, tmux.SubstateIdleAtEmptyPrompt:
		// Allowed to proceed to per-tool positive check below.
	case tmux.SubstateRunning:
		// Hook fast path: a clean Stop / agent-turn-complete hook flips Status
		// to StatusWaiting before the next pane capture replaces the previous
		// running substate. Treat pre-hook SubstateRunning as stale cache; if a
		// fresh post-hook capture still sees running, hold briefly as pending.
		if !cleanHook {
			return preserveIdleRestingUnsafe
		}
		hookTime := effectiveHookTime(hookUpdatedAt, hookReceivedAt)
		var subAt time.Time
		if tmuxSess := inst.GetTmuxSession(); tmuxSess != nil {
			subAt = tmuxSess.CachedSubstateAt()
		}
		if !subAt.IsZero() && !hookTime.IsZero() && subAt.After(hookTime) {
			if now.Sub(hookTime) < preserveIdleHookSettleGrace {
				return preserveIdleRestingPending
			}
			return preserveIdleRestingUnsafe
		}
		sub = tmux.SubstateNone
	default:
		// interactive-menu, usage-limit, model-limit, account-blocked,
		// auth-401, model-unavailable, background-work, watching,
		// unknown-exit: never auto-ack.
		return preserveIdleRestingUnsafe
	}

	switch {
	case IsClaudeCompatible(tool):
		if sub == tmux.SubstateIdleAtEmptyPrompt || cleanHook {
			return preserveIdleRestingClean
		}
		return preserveIdleRestingUnsafe

	case IsCodexCompatible(tool):
		if sub == tmux.SubstateIdleAtEmptyPrompt || cleanHook {
			return preserveIdleRestingClean
		}
		tmuxSess := inst.GetTmuxSession()
		if tmuxSess == nil {
			return preserveIdleRestingUnsafe
		}
		if isCleanCodexPane(tmuxSess.CachedPaneContent()) {
			return preserveIdleRestingClean
		}
		return preserveIdleRestingUnsafe

	case tool == "antigravity":
		tmuxSess := inst.GetTmuxSession()
		if tmuxSess == nil {
			return preserveIdleRestingUnsafe
		}
		if isCleanAntigravityPane(tmuxSess.CachedPaneContent()) {
			return preserveIdleRestingClean
		}
		return preserveIdleRestingUnsafe

	default:
		// Fail-safe for tools without explicit clean-resting verification.
		return preserveIdleRestingUnsafe
	}
}

// isCleanCodexPane checks cached prepared Codex pane content for an idle
// composer prompt with no blocking or limit banner.
func isCleanCodexPane(content string) bool {
	trimmed := strings.TrimSpace(content)
	if trimmed == "" {
		return false
	}
	lower := strings.ToLower(trimmed)
	for _, marker := range []string{
		"hit your usage limit",
		"usage limit",
		"please run /login",
		"select an option",
		"enter to confirm",
		"esc to interrupt",
	} {
		if strings.Contains(lower, marker) {
			return false
		}
	}
	lines := strings.Split(trimmed, "\n")
	start := len(lines) - 12
	if start < 0 {
		start = 0
	}
	for i := len(lines) - 1; i >= start; i-- {
		line := strings.TrimSpace(lines[i])
		if line == "›" || strings.HasPrefix(line, "› ") || strings.HasPrefix(line, "›\u00a0") {
			return true
		}
	}
	return false
}

// isCleanAntigravityPane checks cached prepared Antigravity pane content for
// an empty idle composer prompt with no blocking confirmation dialog, error,
// quota notice, or active busy indicator.
func isCleanAntigravityPane(content string) bool {
	trimmed := strings.TrimSpace(content)
	if trimmed == "" {
		return false
	}
	if tmux.IsAntigravityLiveSpinnerBusy(content) {
		return false
	}
	lower := strings.ToLower(trimmed)
	for _, marker := range antigravityBlockingMarkers {
		if strings.Contains(lower, marker) {
			return false
		}
	}
	for _, marker := range antigravityBusyMarkers {
		if strings.Contains(lower, marker) {
			return false
		}
	}
	// Require a bare/idle composer prompt line near the bottom of the pane.
	lines := strings.Split(trimmed, "\n")
	start := len(lines) - 12
	if start < 0 {
		start = 0
	}
	for i := len(lines) - 1; i >= start; i-- {
		line := strings.TrimSpace(lines[i])
		if line == ">" || line == "❯" || strings.HasPrefix(line, "> Type ") || strings.HasPrefix(line, "❯ Type ") {
			return true
		}
	}
	return false
}

// completionEvidenceAfterArm verifies that a waiting state observed without
// seeing StatusRunning has high-confidence hook completion evidence strictly
// newer than armedAt.
//
// Deliberately does NOT consult tmux GetLastActivityTime(), because tracker
// initialization seeds lastChangeTime to time.Now() and could falsely consume
// pre-existing human waiting after a TUI/daemon load.
func completionEvidenceAfterArm(armedAt, hookUpdatedAt, hookReceivedAt time.Time) bool {
	if armedAt.IsZero() {
		return false
	}
	if !hookReceivedAt.IsZero() {
		return hookReceivedAt.After(armedAt)
	}
	if !hookUpdatedAt.IsZero() {
		return hookUpdatedAt.After(armedAt)
	}
	return false
}
