package dashboard

import "testing"

// TestStageOfEveryStatus checks that each unit status gives the stage of
// design-dashboard "阶段" and that an unknown status gives none.
func TestStageOfEveryStatus(t *testing.T) {
	cases := []struct {
		status UnitStatus
		want   Stage
	}{
		{"planning", "queued"},
		{"plan-pending", "queued"},
		{"to-start", "queued"},
		{"implementing", "in-progress"},
		{"in-review", "in-review"},
		{"approved", "ready"},
		{"on-train", "ready"},
		{"boarding-problem", "ready"},
		{"ended", "done"},
	}
	for _, c := range cases {
		got, ok := StageOf(c.status)
		if !ok || got != c.want {
			t.Errorf("StageOf(%q) = %q, %v, want %q, true", c.status, got, ok, c.want)
		}
	}

	for _, s := range []UnitStatus{"", "unknown", "Planning"} {
		if got, ok := StageOf(s); ok || got != "" {
			t.Errorf("StageOf(%q) = %q, %v, want \"\", false", s, got, ok)
		}
	}
}
