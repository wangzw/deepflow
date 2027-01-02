package core_test

import (
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

func matterRule(row string) core.MatterRule {
	return func(*core.Snapshot, core.Input, ids.ItemID, core.QueueEntry, kinds.Conclusion) core.Plan {
		return core.Plan{Row: row}
	}
}

const matterRow = "design-flow#交给 architect 的事和它的结论|写计划"

// TestMatterRulesAdd checks that Add refuses each invalid argument and a
// duplicate origin with the right error, and that Lookup and Origins return
// what was added in the order it was added.
func TestMatterRulesAdd(t *testing.T) {
	var m core.MatterRules
	outcomes := []kinds.Outcome{kinds.OutcomeBreakdown, kinds.OutcomeNoUnits}
	rule := matterRule(matterRow)
	wantErr(t, m.Add(flow.OriginWritePlan, matterRow, outcomes, rule), nil, "first origin")
	wantErr(t, m.Add(flow.OriginVerify, matterRow, []kinds.Outcome{kinds.OutcomeVerify}, rule), nil, "second origin")

	got, ok := m.Lookup(flow.OriginWritePlan)
	switch {
	case !ok || got.Row != matterRow || !slices.Equal(got.Outcomes, outcomes) || got.Rule == nil:
		t.Fatalf("Lookup = %+v, %v", got, ok)
	}
	if plan := got.Rule(nil, core.Input{}, "", core.QueueEntry{}, kinds.Conclusion{}); plan.Row != matterRow {
		t.Errorf("rule returned row %q", plan.Row)
	}
	if want := []flow.QueueOrigin{flow.OriginWritePlan, flow.OriginVerify}; !slices.Equal(m.Origins(), want) {
		t.Errorf("Origins = %v, want %v", m.Origins(), want)
	}

	t.Run("outcomes are copied", func(t *testing.T) {
		outcomes[0] = kinds.OutcomeStop
		if got, _ := m.Lookup(flow.OriginWritePlan); got.Outcomes[0] != kinds.OutcomeBreakdown {
			t.Errorf("stored outcomes changed with the caller's slice: %v", got.Outcomes)
		}
	})

	good := []kinds.Outcome{kinds.OutcomeReply}
	invalid := map[string]error{
		"invalid origin":  m.Add("no-such-origin", matterRow, good, rule),
		"empty origin":    m.Add("", matterRow, good, rule),
		"row not a row":   m.Add(flow.OriginDecompose, "写计划", good, rule),
		"empty row":       m.Add(flow.OriginDecompose, "", good, rule),
		"no outcome":      m.Add(flow.OriginDecompose, matterRow, nil, rule),
		"invalid outcome": m.Add(flow.OriginDecompose, matterRow, []kinds.Outcome{"no-such-outcome"}, rule),
		"nil rule":        m.Add(flow.OriginDecompose, matterRow, good, nil),
	}
	for name, err := range invalid {
		wantErr(t, err, core.ErrInvalid, name)
	}
	wantErr(t, m.Add(flow.OriginWritePlan, matterRow, good, rule), core.ErrDuplicate, "duplicate origin")
	if _, ok := m.Lookup(flow.OriginDecompose); ok {
		t.Error("a refused Add registered the origin")
	}
	if len(m.Origins()) != 2 {
		t.Errorf("Origins = %v after refused adds", m.Origins())
	}
}

// TestMatterRulesAddChecked checks that AddChecked keeps the check with the
// rule, refuses a nil check and validates the rest as Add does, and that Add
// leaves the check nil.
func TestMatterRulesAddChecked(t *testing.T) {
	var m core.MatterRules
	good := []kinds.Outcome{kinds.OutcomeReply}
	check := func(*core.Snapshot, core.Input, ids.ItemID, core.QueueEntry, kinds.Conclusion) ([]ids.ItemID, string) {
		return []ids.ItemID{"u"}, "the issue i1 has no disposition"
	}
	wantErr(t, m.AddChecked(flow.OriginReviewPlanIssues, matterRow, good, matterRule(matterRow), check), nil, "checked origin")
	wantErr(t, m.Add(flow.OriginVerify, matterRow, good, matterRule(matterRow)), nil, "unchecked origin")
	got, ok := m.Lookup(flow.OriginReviewPlanIssues)
	if !ok || got.Check == nil || got.Rule == nil {
		t.Fatalf("Lookup = %+v, %v, want the rule and the check", got, ok)
	}
	if changed, missing := got.Check(nil, core.Input{}, "", core.QueueEntry{}, kinds.Conclusion{}); len(changed) != 1 || missing == "" {
		t.Errorf("check returned %v, %q", changed, missing)
	}
	if e, _ := m.Lookup(flow.OriginVerify); e.Check != nil {
		t.Error("Add registered a check")
	}
	wantErr(t, m.AddChecked(flow.OriginDecompose, matterRow, good, matterRule(matterRow), nil), core.ErrInvalid, "nil check")
	wantErr(t, m.AddChecked(flow.OriginDecompose, matterRow, nil, matterRule(matterRow), check), core.ErrInvalid, "no outcome")
	wantErr(t, m.AddChecked(flow.OriginReviewPlanIssues, matterRow, good, matterRule(matterRow), check), core.ErrDuplicate, "duplicate origin")
	if _, ok := m.Lookup(flow.OriginDecompose); ok {
		t.Error("a refused AddChecked registered the origin")
	}
}

// TestMatterRulesZeroValue checks that the zero Rules has no matter.
func TestMatterRulesZeroValue(t *testing.T) {
	var r core.Rules
	if _, ok := r.Matters.Lookup(flow.OriginVerify); ok {
		t.Error("the zero Rules has a matter")
	}
	if got := r.Matters.Origins(); len(got) != 0 {
		t.Errorf("Origins = %v", got)
	}
}
