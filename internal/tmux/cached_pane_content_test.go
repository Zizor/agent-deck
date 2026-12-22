package tmux

import "testing"

func TestPrepareFrame_PopulatesCachedPaneContent(t *testing.T) {
	s := NewSession("agy-cached-frame", "/tmp/proj")
	s.detectedTool = "antigravity"

	raw := "Done reviewing.\n\n>\n"
	got := s.prepareFrame(raw)
	if got != raw {
		t.Fatalf("prepareFrame = %q, want %q", got, raw)
	}
	if cached := s.CachedPaneContent(); cached != raw {
		t.Fatalf("CachedPaneContent() = %q, want %q", cached, raw)
	}
}
