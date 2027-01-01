package core_test

import (
	"errors"
	"slices"
	"strconv"
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

func planOf(row string) core.RegisterRule {
	return func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
		return core.Plan{Row: row, Verdict: core.VerdictApply}
	}
}

func nextOf(row string) core.NextRule {
	return func(*core.Snapshot, core.ObjectRef) (core.Next, bool) { return core.Next{Row: row}, true }
}

func checkEntry(t *testing.T, got core.RuleEntry, ok bool, where core.Where, row string) {
	t.Helper()
	switch {
	case !ok:
		t.Fatalf("no entry, want %s %q", where, row)
	case got.Where != where || got.Row != row:
		t.Errorf("entry %s %q, want %s %q", got.Where, got.Row, where, row)
	case (got.Rule == nil) != (where == core.WhereImpossible):
		t.Errorf("rule present: %v for %s", got.Rule != nil, where)
	case got.Rule != nil && got.Rule(nil, core.Input{}, core.ObjectRef{}).Row != row:
		t.Errorf("the entry's rule is not the one added for %q", row)
	}
}

func wantErr(t *testing.T, err, target error, what string) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Errorf("%s: error %v, want %v", what, err, target)
	}
}

// TestUnitRulesCells checks that the unit registry keeps one entry per cell of
// the total table, answers a lookup with the designation and the row, answers
// an impossible cell without a rule, and refuses a second or malformed entry.
func TestUnitRulesCells(t *testing.T) {
	t.Run("designation texts", func(t *testing.T) {
		wheres := core.Where("").Values()
		checkTexts(t, wheres, core.ParseWhere)
		if declared := declaredConstants(t, "rules.go", "Where"); !slices.Equal(declared, texts(wheres)) {
			t.Errorf("Where values %q, declared %q", wheres, declared)
		}
		if core.Where("").Valid() {
			t.Error("the zero Where is valid")
		}
	})

	const (
		checked       = core.TableInput("送审核对的结果")
		halt          = core.TableInput("叫停单元")
		ownRow        = "design-flow#实施中|送审核对的结果"
		impossibleRow = "design-flow#不会出现的输入|送审核对的结果"
		generalRow    = "design-flow#各状态通用的规定|叫停单元"
	)
	var rules core.UnitRules
	for _, err := range []error{
		rules.Add(checked, flow.UnitImplementing, core.WhereOwn, ownRow, planOf(ownRow)),
		rules.Add(checked, flow.UnitInReview, core.WhereImpossible, impossibleRow, nil),
		rules.Add(halt, flow.UnitInReview, core.WhereGeneral, generalRow, planOf(generalRow)),
	} {
		if err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	want := []core.UnitCell{{checked, flow.UnitImplementing}, {checked, flow.UnitInReview}, {halt, flow.UnitInReview}}

	got, ok := rules.Lookup(checked, flow.UnitImplementing)
	checkEntry(t, got, ok, core.WhereOwn, ownRow)
	got, ok = rules.Lookup(checked, flow.UnitInReview)
	checkEntry(t, got, ok, core.WhereImpossible, impossibleRow)
	got, ok = rules.Lookup(halt, flow.UnitInReview)
	checkEntry(t, got, ok, core.WhereGeneral, generalRow)
	if _, found := rules.Lookup(checked, flow.UnitApproved); found {
		t.Error("a cell never added has an entry")
	}

	lateRow := "design-flow#迟到或重复的输入|送审核对的结果"
	wantErr(t, rules.Add(checked, flow.UnitImplementing, core.WhereLate, lateRow, planOf(lateRow)), core.ErrDuplicate, "second entry")
	got, ok = rules.Lookup(checked, flow.UnitImplementing)
	checkEntry(t, got, ok, core.WhereOwn, ownRow)

	for name, err := range map[string]error{
		"empty input":         rules.Add("", flow.UnitApproved, core.WhereOwn, ownRow, planOf(ownRow)),
		"spaced input":        rules.Add(" 叫停单元", flow.UnitApproved, core.WhereGeneral, generalRow, planOf(generalRow)),
		"input with bar":      rules.Add("叫停|单元", flow.UnitApproved, core.WhereGeneral, generalRow, planOf(generalRow)),
		"invalid state":       rules.Add(halt, flow.UnitState("halted"), core.WhereGeneral, generalRow, planOf(generalRow)),
		"invalid where":       rules.Add(halt, flow.UnitApproved, core.Where("here"), generalRow, planOf(generalRow)),
		"bad row":             rules.Add(halt, flow.UnitApproved, core.WhereGeneral, "各状态通用的规定|叫停单元", planOf(generalRow)),
		"nil rule":            rules.Add(halt, flow.UnitApproved, core.WhereGeneral, generalRow, nil),
		"rule for impossible": rules.Add(halt, flow.UnitApproved, core.WhereImpossible, impossibleRow, planOf(impossibleRow)),
	} {
		wantErr(t, err, core.ErrInvalid, name)
	}
	if cells := rules.Cells(); !slices.Equal(cells, want) {
		t.Errorf("Cells() = %v, want %v", cells, want)
	}
}

// TestNextRowsOrder checks that next-step rows come back in the design's
// order whatever order they were added in, and that a second row at one
// position of a state or a malformed row is refused.
func TestNextRowsOrder(t *testing.T) {
	row := func(n string) string { return "design-flow#单元的下一步|" + n }
	var rows core.NextRows[flow.UnitState]
	for _, p := range []int{7, 3, 5} {
		if err := rows.Add(flow.UnitImplementing, p, row(strconv.Itoa(p)), nextOf(row(strconv.Itoa(p)))); err != nil {
			t.Fatalf("Add position %d: %v", p, err)
		}
	}
	if err := rows.Add(flow.UnitOnTrain, 5, row("5"), nextOf(row("5"))); err != nil {
		t.Errorf("the same position under another state: %v", err)
	}
	wantErr(t, rows.Add(flow.UnitImplementing, 5, row("x"), nextOf(row("x"))), core.ErrDuplicate, "second row at a position")
	for name, err := range map[string]error{
		"invalid state": rows.Add(flow.UnitState(""), 1, row("1"), nextOf(row("1"))),
		"position 0":    rows.Add(flow.UnitImplementing, 0, row("0"), nextOf(row("0"))),
		"bad row":       rows.Add(flow.UnitImplementing, 1, "单元的下一步", nextOf(row("1"))),
		"nil rule":      rows.Add(flow.UnitImplementing, 1, row("1"), nil),
	} {
		wantErr(t, err, core.ErrInvalid, name)
	}

	got := rows.Rows(flow.UnitImplementing)
	var positions []int
	for _, e := range got {
		positions = append(positions, e.Position)
		if next, ok := e.Rule(nil, core.ObjectRef{}); !ok || next.Row != e.Row {
			t.Errorf("row at %d gives %q, %v; want its own row %q", e.Position, next.Row, ok, e.Row)
		}
	}
	if !slices.Equal(positions, []int{3, 5, 7}) {
		t.Errorf("positions %v, want [3 5 7]", positions)
	}
	got[0] = core.NextRowEntry{}
	if again := rows.Rows(flow.UnitImplementing); again[0].Position != 3 {
		t.Error("changing the returned rows changed the registry")
	}
	if n := len(rows.Rows(flow.UnitAwaitingPlan)); n != 0 {
		t.Errorf("a state without rows has %d", n)
	}

	var tasks core.NextRows[flow.TaskState]
	taskRow := "design-flow#任务的判定表|拆解中"
	for _, p := range []int{4, 3} {
		if err := tasks.Add(flow.TaskDecomposing, p, taskRow, nextOf(taskRow)); err != nil {
			t.Fatalf("task Add position %d: %v", p, err)
		}
	}
	if got := tasks.Rows(flow.TaskDecomposing); len(got) != 2 || got[0].Position != 3 || got[1].Position != 4 {
		t.Errorf("task rows %v, want positions 3 and 4", got)
	}
}

// checkRegistry checks one registry through add and lookup of one cell: it
// is absent before, answered with its designation and row after, and a
// second entry is refused.
func checkRegistry(t *testing.T, add func(core.Where, string, core.RegisterRule) error, lookup func() (core.RuleEntry, bool), row string) {
	t.Helper()
	if _, ok := lookup(); ok {
		t.Error("an entry before Add")
	}
	if err := add(core.WhereOwn, row, planOf(row)); err != nil {
		t.Fatalf("Add: %v", err)
	}
	got, ok := lookup()
	checkEntry(t, got, ok, core.WhereOwn, row)
	wantErr(t, add(core.WhereOwn, row, planOf(row)), core.ErrDuplicate, "second entry")
}

// TestOtherRegistries checks the task, report, dispatcher and fault
// registries and the single precondition.
func TestOtherRegistries(t *testing.T) {
	const impossible = "design-flow#任务的判定表|验收通过"

	t.Run("task", func(t *testing.T) {
		var r core.TaskRules
		in := core.TableInput("登记任务")
		checkRegistry(t,
			func(w core.Where, row string, rule core.RegisterRule) error {
				return r.Add(in, flow.TaskDecomposing, w, row, rule)
			},
			func() (core.RuleEntry, bool) { return r.Lookup(in, flow.TaskDecomposing) },
			"design-flow#任务的判定表|登记任务")
		if err := r.Add("验收通过", flow.TaskDecomposing, core.WhereImpossible, impossible, nil); err != nil {
			t.Fatalf("Add impossible: %v", err)
		}
		got, ok := r.Lookup("验收通过", flow.TaskDecomposing)
		checkEntry(t, got, ok, core.WhereImpossible, impossible)
		wantErr(t, r.Add(in, flow.TaskState(""), core.WhereOwn, impossible, planOf(impossible)), core.ErrInvalid, "invalid state")
		want := []core.TaskCell{{in, flow.TaskDecomposing}, {"验收通过", flow.TaskDecomposing}}
		if cells := r.Cells(); !slices.Equal(cells, want) {
			t.Errorf("Cells() = %v, want %v", cells, want)
		}
	})

	t.Run("report", func(t *testing.T) {
		var r core.ReportRules
		in := core.TableInput("报告到达")
		checkRegistry(t,
			func(w core.Where, row string, rule core.RegisterRule) error {
				return r.Add(in, flow.ReportTriaging, w, row, rule)
			},
			func() (core.RuleEntry, bool) { return r.Lookup(in, flow.ReportTriaging) },
			"design-flow#跨项目的报告的判定表|报告到达")
		wantErr(t, r.Add(in, flow.ReportProgress("lost"), core.WhereOwn, impossible, planOf(impossible)), core.ErrInvalid, "invalid progress")
		if cells := r.Cells(); !slices.Equal(cells, []core.ReportCell{{in, flow.ReportTriaging}}) {
			t.Errorf("Cells() = %v", cells)
		}
	})

	t.Run("dispatcher", func(t *testing.T) {
		var r core.DispatcherRules
		in := core.TableInput("对照计划的结论")
		checkRegistry(t,
			func(w core.Where, row string, rule core.RegisterRule) error { return r.Add(in, w, row, rule) },
			func() (core.RuleEntry, bool) { return r.Lookup(in) },
			"design-flow#任务的判定表|对照计划的结论")
		wantErr(t, r.Add("", core.WhereOwn, impossible, planOf(impossible)), core.ErrInvalid, "empty input")
		if cells := r.Cells(); !slices.Equal(cells, []core.TableInput{in}) {
			t.Errorf("Cells() = %v", cells)
		}
	})

	t.Run("fault", func(t *testing.T) {
		var r core.FaultRules
		in := core.TableInput("目标分支故障")
		checkRegistry(t,
			func(w core.Where, row string, rule core.RegisterRule) error {
				return r.Add(in, core.FaultInvestigating, w, row, rule)
			},
			func() (core.RuleEntry, bool) { return r.Lookup(in, core.FaultInvestigating) },
			"design-flow#目标分支故障|目标分支故障")
		if _, ok := r.Lookup(in, core.FaultRepairing); ok {
			t.Error("another step of the same input has an entry")
		}
		wantErr(t, r.Add(in, core.FaultStep("fixed"), core.WhereOwn, impossible, planOf(impossible)), core.ErrInvalid, "invalid step")
		if cells := r.Cells(); !slices.Equal(cells, []core.FaultCell{{in, core.FaultInvestigating}}) {
			t.Errorf("Cells() = %v", cells)
		}
	})

	t.Run("precondition", func(t *testing.T) {
		var rules core.Rules
		if _, ok := rules.Precondition(); ok {
			t.Error("a precondition before SetPrecondition")
		}
		wantErr(t, rules.SetPrecondition(nil), core.ErrInvalid, "nil precondition")
		refuse := func(*core.Snapshot, core.ObjectRef, core.ActionKind) bool { return false }
		if err := rules.SetPrecondition(refuse); err != nil {
			t.Fatalf("SetPrecondition: %v", err)
		}
		allow := func(*core.Snapshot, core.ObjectRef, core.ActionKind) bool { return true }
		wantErr(t, rules.SetPrecondition(allow), core.ErrDuplicate, "second precondition")
		p, ok := rules.Precondition()
		if !ok || p(nil, core.ObjectRef{}, core.ActionStartEngineer) {
			t.Error("the registered precondition is not the first one")
		}
	})
}

// TestSetProposalsOnce checks that the proposal function is registered once
// and read back, and that nil is refused.
func TestSetProposalsOnce(t *testing.T) {
	var rules core.Rules
	if _, ok := rules.Proposals(); ok {
		t.Fatal("empty rules have a proposal function")
	}
	f := func(*core.Snapshot, core.Input, []core.ConstraintCheck) (core.ConstraintProposal, bool) {
		return core.ConstraintProposal{Key: core.CheckResult}, true
	}
	wantErr(t, rules.SetProposals(nil), core.ErrInvalid, "nil proposal function")
	if err := rules.SetProposals(f); err != nil {
		t.Fatalf("SetProposals: %v", err)
	}
	wantErr(t, rules.SetProposals(f), core.ErrDuplicate, "second proposal function")
	got, ok := rules.Proposals()
	if !ok {
		t.Fatal("registered proposal function not returned")
	}
	if p, _ := got(nil, core.Input{}, nil); p.Key != core.CheckResult {
		t.Errorf("returned function is another one: key %q", p.Key)
	}
}

// TestSetDispatcherNextOnce checks that the dispatcher queue's rule is
// registered once and read back, and that nil is refused.
func TestSetDispatcherNextOnce(t *testing.T) {
	var rules core.Rules
	if _, ok := rules.DispatcherNext(); ok {
		t.Fatal("empty rules have a dispatcher rule")
	}
	f := func(*core.Snapshot, func(core.ActionKind) bool) (core.Next, bool) {
		return core.Next{Row: "design-flow#任务的判定表|调度的队列"}, true
	}
	wantErr(t, rules.SetDispatcherNext(nil), core.ErrInvalid, "nil dispatcher rule")
	if err := rules.SetDispatcherNext(f); err != nil {
		t.Fatalf("SetDispatcherNext: %v", err)
	}
	wantErr(t, rules.SetDispatcherNext(f), core.ErrDuplicate, "second dispatcher rule")
	got, ok := rules.DispatcherNext()
	if !ok {
		t.Fatal("registered rule not returned")
	}
	if n, _ := got(nil, nil); n.Row == "" {
		t.Error("returned function is another one")
	}
}
