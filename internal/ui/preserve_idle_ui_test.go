package ui

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/asheshgoplani/agent-deck/internal/session"
	"github.com/asheshgoplani/agent-deck/internal/statedb"
)

func TestAcknowledgeVisitAndHeadlessVisit_ClearPreserveIdle(t *testing.T) {
	db, err := statedb.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	if err := db.Migrate(); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	prev := statedb.GetGlobal()
	statedb.SetGlobal(db)
	defer statedb.SetGlobal(prev)

	now := time.UnixMilli(1700000000000)
	for _, id := range []string{"ui-visit", "web-visit"} {
		if err := db.SaveInstance(&statedb.InstanceRow{
			ID:          id,
			Title:       id,
			ProjectPath: "/tmp/proj",
			GroupPath:   "AI",
			Tool:        "claude",
			Status:      "idle",
			TmuxSession: "agentdeck_" + id,
			CreatedAt:   now,
		}); err != nil {
			t.Fatalf("SaveInstance(%s): %v", id, err)
		}
		if err := db.SetAcknowledged(id, true); err != nil {
			t.Fatalf("SetAcknowledged(%s): %v", id, err)
		}
		if res, err := db.ArmPreserveIdle(id, 60*time.Second, now); err != nil || !res.Armed {
			t.Fatalf("ArmPreserveIdle(%s) = (%+v, %v)", id, res, err)
		}
	}

	inst := session.NewInstanceWithTool("ui-visit", "/tmp/proj", "claude")
	inst.ID = "ui-visit"
	acknowledgeVisitAt(inst, now.Add(time.Second))

	if _, err := acknowledgeHeadlessVisit("web-visit", now.Add(time.Second)); err != nil {
		t.Fatalf("acknowledgeHeadlessVisit: %v", err)
	}

	arms, err := db.ReadAllPreserveIdle()
	if err != nil {
		t.Fatalf("ReadAllPreserveIdle: %v", err)
	}
	if len(arms) != 0 {
		t.Fatalf("expected all preserve-idle arms cleared after human visits, remaining: %+v", arms)
	}
}
