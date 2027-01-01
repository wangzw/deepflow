package core_test

import (
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// TestHaltAwaiting checks the two texts, their round trip and that every
// other text is refused.
func TestHaltAwaiting(t *testing.T) {
	for _, tc := range []struct {
		h    core.HaltAwaiting
		text string
	}{
		{core.HaltAwaiting{Waits: true}, "halt/waits"},
		{core.HaltAwaiting{AfterPlan: 0}, "halt/after-plan/0"},
		{core.HaltAwaiting{AfterPlan: 3}, "halt/after-plan/3"},
		{core.HaltAwaiting{AfterPlan: 120}, "halt/after-plan/120"},
	} {
		if got := tc.h.Change(); got != tc.text {
			t.Errorf("%+v.Change() = %q, want %q", tc.h, got, tc.text)
		}
		if got, ok := core.ParseHaltAwaiting(tc.text); !ok || got != tc.h {
			t.Errorf("ParseHaltAwaiting(%q) = %+v, %v, want %+v", tc.text, got, ok, tc.h)
		}
	}
	if got := (core.HaltAwaiting{AfterPlan: 2, Waits: true}).Change(); got != "halt/waits" {
		t.Errorf("Waits with a plan version: Change() = %q", got)
	}
	for _, s := range []string{
		"", "halt", "halt/", "halt/wait", "halt/waits/", "halt/after-plan", "halt/after-plan/",
		"halt/after-plan/-1", "halt/after-plan/+1", "halt/after-plan/01", "halt/after-plan/x",
		"halt/after-plan/1/2", "halt/after-plan/ 1", "plan-change/u", "Halt/waits",
	} {
		if got, ok := core.ParseHaltAwaiting(s); ok {
			t.Errorf("ParseHaltAwaiting(%q) = %+v, true", s, got)
		}
	}
}

// TestPlanChanges checks that the text sorts and deduplicates the units,
// round trips, is empty for no unit, and that other texts are refused.
func TestPlanChanges(t *testing.T) {
	const a, b, c ids.ItemID = "0190a0b2-0000-7000-8000-000000000e01", "0190a0b2-0000-7000-8000-000000000e02", "0190a0b2-0000-7000-8000-000000000e03"
	for _, tc := range []struct {
		name  string
		units []ids.ItemID
		want  []ids.ItemID
	}{
		{"one", []ids.ItemID{b}, []ids.ItemID{b}},
		{"sorted", []ids.ItemID{a, b, c}, []ids.ItemID{a, b, c}},
		{"unsorted", []ids.ItemID{c, a, b}, []ids.ItemID{a, b, c}},
		{"repeated", []ids.ItemID{b, a, b, a}, []ids.ItemID{a, b}},
	} {
		s := core.PlanChanges(tc.units)
		if len(s) < len("plan-change/") || s[:len("plan-change/")] != "plan-change/" {
			t.Errorf("%s: PlanChanges = %q, want the prefix plan-change/", tc.name, s)
		}
		got, ok := core.ParsePlanChanges(s)
		if !ok || !slices.Equal(got, tc.want) {
			t.Errorf("%s: ParsePlanChanges(%q) = %v, %v, want %v", tc.name, s, got, ok, tc.want)
		}
		if again := core.PlanChanges(got); again != s {
			t.Errorf("%s: the text does not round trip: %q, then %q", tc.name, s, again)
		}
	}
	if s := core.PlanChanges(nil); s != "" {
		t.Errorf("PlanChanges(nil) = %q, want empty", s)
	}
	if s := core.PlanChanges([]ids.ItemID{a, b}); s != "plan-change/"+string(a)+","+string(b) {
		t.Errorf("PlanChanges = %q", s)
	}
	for _, s := range []string{
		"", "plan-change", "plan-change/", "plan-changes/" + string(a), string(a), "halt/waits",
		"plan-change/" + string(b) + "," + string(a), "plan-change/" + string(a) + "," + string(a),
		"plan-change/" + string(a) + ",", "plan-change/," + string(a), "plan-change/" + string(a) + ",," + string(b),
	} {
		if got, ok := core.ParsePlanChanges(s); ok {
			t.Errorf("ParsePlanChanges(%q) = %v, true", s, got)
		}
	}
}

// TestRevisitTimerKey checks the key's text and that it is a valid key of at
// most 60 bytes for a unit identifier.
func TestRevisitTimerKey(t *testing.T) {
	const unit ids.ItemID = "0190a0b2-0000-7000-8000-000000000e01"
	got := core.RevisitTimerKey(unit)
	if got != "revisit/"+string(unit) {
		t.Errorf("RevisitTimerKey = %q", got)
	}
	if _, err := ids.ParseKey(got); err != nil {
		t.Errorf("ParseKey: %v", err)
	}
	if len(got) > 60 {
		t.Errorf("key is %d bytes, want at most 60", len(got))
	}
	if core.RevisitTimerKey("0190a0b2-0000-7000-8000-000000000e02") == got {
		t.Error("two units share a key")
	}
}
