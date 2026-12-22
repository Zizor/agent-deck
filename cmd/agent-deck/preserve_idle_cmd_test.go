package main

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/asheshgoplani/agent-deck/internal/session"
	"github.com/asheshgoplani/agent-deck/internal/statedb"
)

func seedPreserveIdleCLISession(t *testing.T, home, id, title, status string, ack bool) {
	t.Helper()
	t.Setenv("HOME", home)
	store, err := session.NewStorageWithProfile("default")
	if err != nil {
		t.Fatalf("NewStorageWithProfile: %v", err)
	}
	defer func() { _ = store.Close() }()
	db := store.GetDB()
	if db == nil {
		t.Fatal("nil statedb")
	}
	if err := db.SaveInstance(&statedb.InstanceRow{
		ID:          id,
		Title:       title,
		ProjectPath: home,
		GroupPath:   "AI",
		Tool:        "claude",
		Status:      status,
		TmuxSession: "agentdeck_" + id,
		CreatedAt:   time.Now(),
	}); err != nil {
		t.Fatalf("SaveInstance: %v", err)
	}
	if err := db.SetAcknowledged(id, ack); err != nil {
		t.Fatalf("SetAcknowledged: %v", err)
	}
}

func TestCLISessionPreserveIdle_ArmSkipCancelAndValidation(t *testing.T) {
	home := t.TempDir()
	seedPreserveIdleCLISession(t, home, "sess-idle-1", "idle-worker", "idle", true)
	seedPreserveIdleCLISession(t, home, "sess-wait-1", "unread-main", "waiting", false)

	// 1. Arm idle session.
	stdout, stderr, code := runAgentDeck(t, home, "session", "preserve-idle", "sess-idle-1", "--ttl", "45", "--json")
	if code != 0 {
		t.Fatalf("arm idle exit=%d stderr=%q stdout=%q", code, stderr, stdout)
	}
	var armResp struct {
		ID        string `json:"id"`
		Armed     bool   `json:"armed"`
		Token     string `json:"token"`
		ArmedAt   int64  `json:"armed_at"`
		ExpiresAt int64  `json:"expires_at"`
	}
	if err := json.Unmarshal([]byte(stdout), &armResp); err != nil {
		t.Fatalf("unmarshal armResp: %v (%q)", err, stdout)
	}
	if armResp.ID != "sess-idle-1" || !armResp.Armed || armResp.Token == "" || armResp.ExpiresAt <= armResp.ArmedAt {
		t.Fatalf("unexpected armResp: %+v", armResp)
	}

	// 2. Skip waiting(ack=0) session with exit 0.
	stdout, stderr, code = runAgentDeck(t, home, "session", "preserve-idle", "sess-wait-1", "--json")
	if code != 0 {
		t.Fatalf("skip waiting exit=%d stderr=%q stdout=%q", code, stderr, stdout)
	}
	var skipResp struct {
		Armed  bool   `json:"armed"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal([]byte(stdout), &skipResp); err != nil {
		t.Fatalf("unmarshal skipResp: %v (%q)", err, stdout)
	}
	if skipResp.Armed || skipResp.Reason != "already_waiting" {
		t.Fatalf("unexpected skipResp: %+v", skipResp)
	}

	// 3. Cancel requires --token.
	_, _, code = runAgentDeck(t, home, "session", "preserve-idle", "sess-idle-1", "--cancel", "--json")
	if code == 0 {
		t.Fatal("--cancel without --token should fail")
	}

	// 4. Cancel with valid token succeeds.
	stdout, stderr, code = runAgentDeck(t, home, "session", "preserve-idle", "sess-idle-1", "--cancel", "--token", armResp.Token, "--json")
	if code != 0 {
		t.Fatalf("cancel exit=%d stderr=%q stdout=%q", code, stderr, stdout)
	}
	var cancelResp struct {
		Canceled bool `json:"canceled"`
	}
	if err := json.Unmarshal([]byte(stdout), &cancelResp); err != nil {
		t.Fatalf("unmarshal cancelResp: %v (%q)", err, stdout)
	}
	if !cancelResp.Canceled {
		t.Fatalf("expected canceled=true, got %+v", cancelResp)
	}

	// 5. Invalid TTL and unknown session return non-zero.
	if _, _, code = runAgentDeck(t, home, "session", "preserve-idle", "sess-idle-1", "--ttl", "1", "--json"); code == 0 {
		t.Fatal("too-small ttl should fail")
	}
	if _, _, code = runAgentDeck(t, home, "session", "preserve-idle", "no-such-session", "--json"); code != 2 {
		t.Fatalf("unknown session exit=%d, want 2", code)
	}
}
