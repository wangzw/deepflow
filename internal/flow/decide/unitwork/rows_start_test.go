package unitwork_test

import (
	"encoding/json"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/unitwork"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	inWorktreeReady core.TableInput = "worktree 备好"
	inIssueOpened   core.TableInput = "补开 issue 的结果"
	inNeedWorktree  core.TableInput = "需要 worktree"
	inMet           core.TableInput = "依赖或等待变为满足"
	inUnmetInput    core.TableInput = "依赖或等待不再满足"
)

func rulesOf(t *testing.T) *core.Rules {
	t.Helper()
	r := &core.Rules{}
	if err := unitwork.Register(r); err != nil {
		t.Fatalf("Register: %v", err)
	}
	return r
}

// nextOf returns the next step of the unit with a stand-in precondition that
// answers allow.
func nextOf(t *testing.T, allow bool, s *core.Snapshot, unit ids.ItemID) (core.Next, bool) {
	t.Helper()
	r := rulesOf(t)
	if err := r.SetPrecondition(func(*core.Snapshot, core.ObjectRef, core.ActionKind) bool { return allow }); err != nil {
		t.Fatalf("SetPrecondition: %v", err)
	}
	n, ok, err := r.NextStep(s, unitRef(unit))
	if err != nil {
		t.Fatalf("NextStep: %v", err)
	}
	return n, ok
}

// registerOf returns the plan of the cell (input, state of the unit).
func registerOf(t *testing.T, s *core.Snapshot, in core.Input, input core.TableInput, unit ids.ItemID) core.Plan {
	t.Helper()
	p, err := rulesOf(t).Register(s, in, core.Route{Table: core.TableUnits, Input: input, Object: unitRef(unit)})
	if err != nil {
		t.Fatalf("Register %s: %v", input, err)
	}
	return p
}

// needs sets what the unit's current plan version says about its worktree.
func needs(needed, changes bool) coretest.UnitEdit {
	return func(u *core.UnitView) {
		u.Ledger.Versions[0].NeedsWorktree, u.Ledger.Versions[0].ChangesCode = needed, changes
	}
}

func titled(title string) coretest.UnitEdit {
	return func(u *core.UnitView) { u.Ledger.Title = title }
}

func withWorktree(w core.WorktreeRecord) coretest.UnitEdit { return coretest.WithWorktree(w) }

func readyWorktree(c port.Commit) core.WorktreeRecord {
	return core.WorktreeRecord{Needed: true, ChangesCode: true, Ready: true, StartCommit: c, Path: "p", Branch: "b"}
}

func decodeBrief(t *testing.T, a *core.Action) core.SessionBrief {
	t.Helper()
	if a == nil {
		t.Fatal("no action")
	}
	b, err := core.DecodeSessionBrief(*a)
	if err != nil {
		t.Fatalf("DecodeSessionBrief: %v", err)
	}
	return b
}

func decodeArgs(t *testing.T, a *core.Action) core.PrepareWorktreeArgs {
	t.Helper()
	if a == nil {
		t.Fatal("no action")
	}
	var args core.PrepareWorktreeArgs
	if err := json.Unmarshal(a.Payload, &args); err != nil {
		t.Fatalf("payload of %s: %v", a.Kind, err)
	}
	return args
}

func TestNextAwaitingStart(t *testing.T) {
	t.Run("start registered with the engineer", func(t *testing.T) {
		s := snap(waiting(unitA))
		n, ok := nextOf(t, true, s, unitA)
		if !ok || n.Action == nil {
			t.Fatalf("next = %+v, %v; want a start", n, ok)
		}
		a := n.Action
		if a.Kind != core.ActionStartEngineer || a.Object != unitRef(unitA) || a.Project != project {
			t.Errorf("action %+v", a)
		}
		if want := s.NextAdvanceKey(core.ActionStartEngineer, unitRef(unitA)); a.Key != want || a.For != "engineer-implement/1" {
			t.Errorf("key %q for %q, want %q for engineer-implement/1", a.Key, a.For, want)
		}
		b := decodeBrief(t, a)
		if b.Purpose != core.PurposeEngineerImplement || b.PlanVersion != 1 || !b.Checkout || b.Worktree || b.Start != nil {
			t.Errorf("brief %+v", b)
		}
		if len(n.Ledger) != 1 {
			t.Fatalf("ledger writes %v", n.Ledger)
		}
		ev, isEvent := n.Ledger[0].(port.RecordEvent)
		if _, started := ev.Payload.(port.Started); !isEvent || !started || ev.Item != unitA {
			t.Errorf("ledger write %+v, want a started event of the unit", n.Ledger[0])
		}
	})
	t.Run("start carries the recorded work branch start", func(t *testing.T) {
		w := readyWorktree(tipA)
		w.StartUnit = unitB
		s := branchSnap(
			counterpart(unitB, submitted("s1", tipA, -time.Hour)),
			waiting(unitA, needs(true, true), withWorktree(w), dependOn(unitB, port.UntilSubmitted, port.ConstraintValueMet)),
		)
		n, _ := nextOf(t, true, s, unitA)
		if n.Action == nil || n.Action.Kind != core.ActionStartEngineer {
			t.Fatalf("next = %+v", n)
		}
		b := decodeBrief(t, n.Action)
		want := &core.BranchStart{Commit: tipA, Source: unitB, Included: []ids.ItemID{unitB}}
		if !b.Worktree || b.Checkout || !reflect.DeepEqual(b.Start, want) || !reflect.DeepEqual(n.Start, want) {
			t.Errorf("brief %+v start %+v, want start %+v", b, n.Start, want)
		}
	})
	t.Run("conditions broken", func(t *testing.T) {
		s := snap(waiting(unitA, func(u *core.UnitView) { u.Ledger.StartableAt = nil }))
		n, ok := nextOf(t, true, s, unitA)
		if !ok || n.Action != nil || n.Wait == "" || len(n.Ledger) != 0 {
			t.Errorf("next = %+v, %v; want a wait", n, ok)
		}
	})
	t.Run("a refused action drops the start with it", func(t *testing.T) {
		n, ok := nextOf(t, false, snap(waiting(unitA)), unitA)
		if !ok || n.Action != nil || len(n.Ledger) != 0 || n.Start != nil {
			t.Errorf("next = %+v, %v; want nothing applied", n, ok)
		}
	})
	t.Run("the key follows the recorded actions", func(t *testing.T) {
		s := snap(waiting(unitA, func(u *core.UnitView) { u.Flow.Advanced = 3 }))
		n, _ := nextOf(t, true, s, unitA)
		if n.Action == nil || n.Action.Key != s.NextAdvanceKey(core.ActionStartEngineer, unitRef(unitA)) {
			t.Fatalf("next = %+v", n)
		}
		first, _ := nextOf(t, true, snap(waiting(unitA)), unitA)
		if first.Action.Key == n.Action.Key {
			t.Errorf("key %q repeats after three recorded actions", n.Action.Key)
		}
	})
	t.Run("the same snapshot gives the same step", func(t *testing.T) {
		s := snap(waiting(unitA, needs(true, true)))
		a, _ := nextOf(t, true, s, unitA)
		b, _ := nextOf(t, true, s, unitA)
		if !reflect.DeepEqual(a, b) {
			t.Errorf("steps differ: %+v and %+v", a, b)
		}
	})
}

func TestQuotaHeldAfterPreparation(t *testing.T) {
	ready := func(prepared time.Duration) coretest.UnitEdit {
		w := readyWorktree(tipA)
		w.PreparedAt = at(prepared)
		return withWorktree(w)
	}
	earlier := func(u *core.UnitView) { u.Ledger.StartableAt = at(-2 * time.Hour) }
	t.Run("prepared in this step keeps its place", func(t *testing.T) {
		s := snap(places(1), waiting(unitA, needs(true, true), ready(0)), waiting(unitB, earlier))
		if n, _ := nextOf(t, true, s, unitA); n.Action == nil || n.Action.Kind != core.ActionStartEngineer {
			t.Errorf("prepared unit: %+v", n)
		}
		if n, _ := nextOf(t, true, s, unitB); n.Action != nil || n.Wait == "" {
			t.Errorf("unit behind it: %+v", n)
		}
	})
	t.Run("prepared earlier takes no place", func(t *testing.T) {
		s := snap(places(1), waiting(unitA, needs(true, true), ready(-time.Minute)), waiting(unitB, earlier))
		if n, _ := nextOf(t, true, s, unitA); n.Action != nil {
			t.Errorf("prepared unit: %+v", n)
		}
		if n, _ := nextOf(t, true, s, unitB); n.Action == nil {
			t.Errorf("unit with the place: %+v", n)
		}
	})
}

func TestRebuildAfterWaiting(t *testing.T) {
	blocked := func(u *core.UnitView) { u.Ledger.StartableAt = nil }
	unmet := dependOn(unitB, port.UntilSubmitted, port.ConstraintValueNotMet)
	rebuild := func(t *testing.T, n core.Next) *core.WorktreeRecord {
		t.Helper()
		for _, w := range n.Flow {
			if ww, ok := w.(core.WorktreeWrite); ok {
				return &ww.Record
			}
		}
		return nil
	}
	t.Run("a prepared worktree waiting for a dependency is rebuilt later", func(t *testing.T) {
		s := snap(waiting(unitA, needs(true, true), withWorktree(readyWorktree(tipA)), blocked, unmet))
		n, ok := nextOf(t, true, s, unitA)
		w := rebuild(t, n)
		if !ok || n.Action != nil || w == nil || !w.Rebuild || !w.Ready || w.StartCommit != tipA {
			t.Errorf("next = %+v, %v; record %+v", n, ok, w)
		}
	})
	t.Run("a wait counts as well", func(t *testing.T) {
		wait := coretest.WaitsOn(unitB)
		s := snap(waiting(unitA, needs(true, true), withWorktree(readyWorktree(tipA)), blocked, wait))
		n, _ := nextOf(t, true, s, unitA)
		if w := rebuild(t, n); w == nil || !w.Rebuild {
			t.Errorf("next = %+v", n)
		}
	})
	t.Run("written once", func(t *testing.T) {
		w := readyWorktree(tipA)
		w.Rebuild = true
		s := snap(waiting(unitA, needs(true, true), withWorktree(w), blocked, unmet))
		if n, _ := nextOf(t, true, s, unitA); len(n.Flow) != 0 {
			t.Errorf("flow writes %v", n.Flow)
		}
	})
	t.Run("other reasons to wait leave it", func(t *testing.T) {
		s := snap(waiting(unitA, needs(true, true), withWorktree(readyWorktree(tipA)), blocked))
		if n, _ := nextOf(t, true, s, unitA); len(n.Flow) != 0 {
			t.Errorf("flow writes %v", n.Flow)
		}
		s = snap(waiting(unitA, needs(true, false), blocked, unmet))
		if n, _ := nextOf(t, true, s, unitA); len(n.Flow) != 0 {
			t.Errorf("flow writes of a unit without a worktree: %v", n.Flow)
		}
	})
	t.Run("prepared again from the new start", func(t *testing.T) {
		w := readyWorktree(tipA)
		w.Rebuild = true
		s := snap(waiting(unitA, needs(true, true), withWorktree(w)))
		n, _ := nextOf(t, true, s, unitA)
		if n.Action == nil || n.Action.Kind != core.ActionPrepareWorktree {
			t.Fatalf("next = %+v", n)
		}
		if args := decodeArgs(t, n.Action); args.Replace != tipA {
			t.Errorf("replace %q, want %q", args.Replace, tipA)
		}
	})
}

func TestPrepareWorktreeArgs(t *testing.T) {
	timeout := coretest.WithProjectView(func(p *core.ProjectView) { p.Policy.StepTimeout = 7 * time.Minute })
	dep := dependOn(unitB, port.UntilSubmitted, port.ConstraintValueMet)
	build := func(edits ...coretest.UnitEdit) *core.Snapshot {
		return branchSnap(timeout, counterpart(unitB, submitted("s1", tipA, -time.Hour)),
			waiting(unitA, append([]coretest.UnitEdit{titled("Add the thing"), dep}, edits...)...))
	}
	t.Run("a unit that changes code", func(t *testing.T) {
		s := build(needs(true, true))
		n, _ := nextOf(t, true, s, unitA)
		if n.Action == nil || n.Action.Kind != core.ActionPrepareWorktree {
			t.Fatalf("next = %+v", n)
		}
		a := n.Action
		if want := s.NextAdvanceKey(core.ActionPrepareWorktree, unitRef(unitA)); a.Key != want || a.Object != unitRef(unitA) || a.For != "1" {
			t.Errorf("action %+v", a)
		}
		want := core.PrepareWorktreeArgs{
			Target: "main", Path: ".workflow/units/" + string(unitA) + "/worktree", Branch: "unit/" + string(unitA),
			Start:     core.BranchStart{Commit: tipA, Source: unitB, Included: []ids.ItemID{unitB}},
			OpenIssue: true, IssueTitle: "Add the thing", Timeout: 7 * time.Minute,
		}
		if got := decodeArgs(t, a); !reflect.DeepEqual(got, want) {
			t.Errorf("args %+v, want %+v", got, want)
		}
		if n.Start == nil || n.Start.Commit != tipA || len(n.Ledger) != 0 {
			t.Errorf("start %+v, ledger %v", n.Start, n.Ledger)
		}
	})
	t.Run("no issue for a checkout", func(t *testing.T) {
		n, _ := nextOf(t, true, build(needs(true, false)), unitA)
		if n.Action == nil || decodeArgs(t, n.Action).OpenIssue {
			t.Errorf("next = %+v", n)
		}
	})
	t.Run("an existing issue is not opened again", func(t *testing.T) {
		issue := func(u *core.UnitView) { u.Ledger.Issue = &port.IssueRef{Ref: "7"} }
		n, _ := nextOf(t, true, build(needs(true, true), issue), unitA)
		if n.Action == nil || decodeArgs(t, n.Action).OpenIssue {
			t.Errorf("next = %+v", n)
		}
	})
	t.Run("on the target branch without a counterpart", func(t *testing.T) {
		s := branchSnap(waiting(unitA, needs(true, true)))
		n, _ := nextOf(t, true, s, unitA)
		if got := decodeArgs(t, n.Action); got.Start.Commit != "" || got.Start.Source != "" || got.Target != "main" {
			t.Errorf("args %+v", got)
		}
	})
	t.Run("a worktree the plan does not need", func(t *testing.T) {
		n, _ := nextOf(t, true, build(needs(false, false)), unitA)
		if n.Action == nil || n.Action.Kind != core.ActionStartEngineer {
			t.Errorf("next = %+v", n)
		}
	})
}

func TestNextPrepareDuringImplementing(t *testing.T) {
	implementing := func(edits ...coretest.UnitEdit) *core.Snapshot {
		return branchSnap(coretest.WithUnit(unitA, flow.UnitImplementing,
			append([]coretest.UnitEdit{coretest.OfTask(task), titled("Unit")}, edits...)...))
	}
	byEngineer := func(changes bool) coretest.UnitEdit {
		return withWorktree(core.WorktreeRecord{Needed: true, ChangesCode: changes, RequestedBy: core.WorktreeByEngineer})
	}
	tests := []struct {
		name  string
		edits []coretest.UnitEdit
		want  bool
		issue bool
	}{
		{"new plan needs it", []coretest.UnitEdit{needs(true, true)}, true, true},
		{"engineer asked for code", []coretest.UnitEdit{needs(false, false), byEngineer(true)}, true, true},
		{"engineer asked for a checkout", []coretest.UnitEdit{needs(false, false), byEngineer(false)}, true, false},
		{"already prepared", []coretest.UnitEdit{needs(true, true), withWorktree(readyWorktree(tipA))}, false, false},
		{"nothing needs it", []coretest.UnitEdit{needs(false, false)}, false, false},
		{"plan no longer needs a worktree it never got", []coretest.UnitEdit{
			needs(false, false),
			withWorktree(core.WorktreeRecord{Needed: true, RequestedBy: core.WorktreeByPlan}),
		}, false, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := implementing(tc.edits...)
			n, ok := nextOf(t, true, s, unitA)
			if !tc.want {
				if ok {
					t.Errorf("next = %+v, want no row", n)
				}
				return
			}
			if !ok || n.Action == nil || n.Action.Kind != core.ActionPrepareWorktree {
				t.Fatalf("next = %+v, %v", n, ok)
			}
			if n.Action.Key != s.NextAdvanceKey(core.ActionPrepareWorktree, unitRef(unitA)) {
				t.Errorf("key %q", n.Action.Key)
			}
			args := decodeArgs(t, n.Action)
			if args.OpenIssue != tc.issue || args.Branch != "unit/"+string(unitA) || args.Target != "main" {
				t.Errorf("args %+v", args)
			}
		})
	}
}

// TestNextPrepareWhileCounterpartUnmet checks that a worktree prepared while
// a same-branch counterpart's dependency is not met starts from the target
// branch and names the counterparts whose changes it lacks.
func TestNextPrepareWhileCounterpartUnmet(t *testing.T) {
	s := branchSnap(
		counterpart(unitB, submitted("sub-b", tipB, -time.Hour)),
		counterpart(unitC, landed),
		coretest.WithUnit(unitA, flow.UnitImplementing, coretest.OfTask(task), titled("Unit"), needs(true, true),
			dependOn(unitB, port.UntilApproved, port.ConstraintValueNotMet),
			dependOn(unitC, port.UntilApproved, port.ConstraintValueMet)),
	)
	n, ok := nextOf(t, true, s, unitA)
	if !ok || n.Action == nil || n.Action.Kind != core.ActionPrepareWorktree {
		t.Fatalf("next = %+v, %v", n, ok)
	}
	want := core.BranchStart{Included: []ids.ItemID{unitC}, NotIncluded: []ids.ItemID{unitB}}
	if args := decodeArgs(t, n.Action); !reflect.DeepEqual(args.Start, want) || n.Start == nil || !reflect.DeepEqual(*n.Start, want) {
		t.Errorf("start %+v, next start %+v; want %+v", args.Start, n.Start, want)
	}
}

func preparedOutcome(p core.WorktreePrepared) core.ActionOutcome {
	raw, _ := json.Marshal(p)
	return core.ActionOutcome{Status: core.StatusDone, Data: raw}
}

func prepareRef(unit ids.ItemID) core.ActionRef {
	return core.ActionRef{Kind: core.ActionPrepareWorktree, Key: "prepare-key", Object: unitRef(unit)}
}

func worktreeWrites(p core.Plan) []core.WorktreeWrite {
	var out []core.WorktreeWrite
	for _, w := range p.Flow {
		if ww, ok := w.(core.WorktreeWrite); ok {
			out = append(out, ww)
		}
	}
	return out
}

func TestWorktreeReadyRows(t *testing.T) {
	data := core.WorktreePrepared{Path: "wt", Branch: "unit/x", StartCommit: tipA, StartUnit: unitB}
	withIssue := data
	withIssue.Issue = &port.IssueRef{Ref: "12", URL: "u"}
	theme := func(u *core.UnitView) { u.Ledger.Theme = true }
	taskIssue := coretest.WithTask(task, flow.TaskAwaitingUnits, func(t *core.TaskView) { t.Ledger.Issue = &port.IssueRef{Ref: "t1"} })
	unitIn := func(state flow.UnitState, edits ...coretest.UnitEdit) *core.Snapshot {
		return snap(taskIssue, coretest.WithUnit(unitA, state, append([]coretest.UnitEdit{coretest.OfTask(task)}, edits...)...))
	}
	result := func(o core.ActionOutcome) core.Input {
		return coretest.ActionResult(project, now, prepareRef(unitA), o)
	}
	wantRecord := core.WorktreeRecord{
		Needed: true, Ready: true, Path: "wt", Branch: "unit/x", StartCommit: tipA, StartUnit: unitB,
		RequestedBy: core.WorktreeByPlan, PreparedAt: &now,
	}

	for _, state := range []flow.UnitState{flow.UnitAwaitingStart, flow.UnitImplementing, flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitEnded} {
		t.Run(string(state)+" records the worktree", func(t *testing.T) {
			p := registerOf(t, unitIn(state), result(preparedOutcome(data)), inWorktreeReady, unitA)
			got := worktreeWrites(p)
			if p.Verdict != core.VerdictApply || len(got) != 1 || got[0].Unit != unitA {
				t.Fatalf("plan %+v", p)
			}
			want := wantRecord
			if !reflect.DeepEqual(got[0].Record, want) {
				t.Errorf("record %+v, want %+v", got[0].Record, want)
			}
			if len(p.Ledger) != 0 || len(p.Actions) != 0 {
				t.Errorf("writes %v, actions %v", p.Ledger, p.Actions)
			}
			for _, a := range p.Actions {
				if a.Kind == core.ActionStartEngineer {
					t.Errorf("the registration starts the engineer")
				}
			}
		})
	}
	t.Run("the rebuild marker is cleared and the request kept", func(t *testing.T) {
		old := core.WorktreeRecord{Needed: true, ChangesCode: true, Ready: true, Rebuild: true, StartCommit: tipC, RequestedBy: core.WorktreeByEngineer}
		p := registerOf(t, unitIn(flow.UnitAwaitingStart, withWorktree(old)), result(preparedOutcome(data)), inWorktreeReady, unitA)
		got := worktreeWrites(p)[0].Record
		if got.Rebuild || !got.Ready || got.StartCommit != tipA || got.RequestedBy != core.WorktreeByEngineer || !got.ChangesCode {
			t.Errorf("record %+v", got)
		}
	})
	t.Run("a new issue is linked", func(t *testing.T) {
		for _, state := range []flow.UnitState{flow.UnitAwaitingStart, flow.UnitImplementing, flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitEnded} {
			p := registerOf(t, unitIn(state, theme), result(preparedOutcome(withIssue)), inWorktreeReady, unitA)
			ev, ok := port.RecordEvent{}, false
			if len(p.Ledger) == 1 {
				ev, ok = p.Ledger[0].(port.RecordEvent)
			}
			linked, isLinked := ev.Payload.(port.IssueLinked)
			if !ok || !isLinked || ev.Item != unitA || linked.Issue.Ref != "12" {
				t.Fatalf("%s: ledger %v", state, p.Ledger)
			}
			links := 0
			for _, a := range p.Actions {
				if a.Kind == core.ActionLinkUnitIssue {
					links++
				}
			}
			if want := 1; state != flow.UnitEnded && links != want || state == flow.UnitEnded && links != 0 {
				t.Errorf("%s: %d link actions", state, links)
			}
		}
		p := registerOf(t, unitIn(flow.UnitAwaitingStart), result(preparedOutcome(withIssue)), inWorktreeReady, unitA)
		if len(p.Ledger) != 1 || len(p.Actions) != 0 {
			t.Errorf("a unit outside a theme: writes %v, actions %v", p.Ledger, p.Actions)
		}
	})
	t.Run("an implementing unit is handed the unfinished work", func(t *testing.T) {
		p := registerOf(t, unitIn(flow.UnitImplementing), result(preparedOutcome(data)), inWorktreeReady, unitA)
		var items []core.EngineerItemWrite
		for _, w := range p.Flow {
			if it, ok := w.(core.EngineerItemWrite); ok {
				items = append(items, it)
			}
		}
		if len(items) != 1 || items[0].Unit != unitA || items[0].Item.Kind != flow.EngineerItemWorkUnfinished || !items[0].Item.Since.Equal(now) || items[0].Removed {
			t.Errorf("items %+v", items)
		}
		p = registerOf(t, unitIn(flow.UnitAwaitingStart), result(preparedOutcome(data)), inWorktreeReady, unitA)
		if len(p.Flow) != 1 {
			t.Errorf("flow writes of a unit before its start: %v", p.Flow)
		}
	})
	t.Run("an outcome that is not done registers nothing", func(t *testing.T) {
		for _, st := range []core.ActionStatus{core.StatusFailed, core.StatusNoSandboxPlace, core.StatusNotExecuted} {
			p := registerOf(t, unitIn(flow.UnitAwaitingStart), result(core.ActionOutcome{Status: st, Detail: "x"}), inWorktreeReady, unitA)
			if p.Verdict != core.VerdictApply || len(p.Flow)+len(p.Ledger)+len(p.Actions) != 0 {
				t.Errorf("%s: plan %+v", st, p)
			}
		}
	})
	t.Run("a done result without data stalls", func(t *testing.T) {
		p := registerOf(t, unitIn(flow.UnitAwaitingStart), result(core.ActionOutcome{Status: core.StatusDone}), inWorktreeReady, unitA)
		if p.Verdict != core.VerdictStall || p.Stall == nil {
			t.Errorf("plan %+v", p)
		}
	})
	t.Run("the result of an issue opened late records the issue only", func(t *testing.T) {
		raw, _ := json.Marshal(struct {
			Issue port.IssueRef `json:"issue"`
		}{port.IssueRef{Ref: "30"}})
		ref := core.ActionRef{Kind: core.ActionOpenUnitIssue, Key: "open-key", Object: unitRef(unitA)}
		in := coretest.ActionResult(project, now, ref, core.ActionOutcome{Status: core.StatusDone, Data: raw})
		p := registerOf(t, unitIn(flow.UnitEnded), in, inIssueOpened, unitA)
		if len(p.Flow) != 0 || len(p.Actions) != 0 || len(p.Ledger) != 1 {
			t.Fatalf("plan %+v", p)
		}
		ev, _ := p.Ledger[0].(port.RecordEvent)
		if l, ok := ev.Payload.(port.IssueLinked); !ok || l.Issue.Ref != "30" || ev.Item != unitA {
			t.Errorf("ledger write %+v", p.Ledger[0])
		}
		failed := coretest.ActionResult(project, now, ref, core.ActionOutcome{Status: core.StatusFailed})
		if p := registerOf(t, unitIn(flow.UnitEnded), failed, inIssueOpened, unitA); len(p.Ledger) != 0 {
			t.Errorf("failed result wrote %v", p.Ledger)
		}
	})
	t.Run("not a worktree of a unit that started", func(t *testing.T) {
		for _, state := range []flow.UnitState{flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport} {
			p := registerOf(t, unitIn(state), result(preparedOutcome(data)), inWorktreeReady, unitA)
			if p.Verdict != core.VerdictStall || p.Row != "design-flow#不会出现的输入|worktree 备好" {
				t.Errorf("%s: plan %+v", state, p)
			}
		}
	})
}

func TestNeedWorktreeRow(t *testing.T) {
	ask := func(mode kinds.WorktreeMode) core.Input {
		res := &kinds.EngineerNeedWorktree{Envelope: kinds.Envelope{Kind: kinds.KindEngineerNeedWorktree}, Mode: mode}
		return coretest.Run(project, now, "run-1", "session-1", "", res)
	}
	s := func(edits ...coretest.UnitEdit) *core.Snapshot {
		return snap(coretest.WithUnit(unitA, flow.UnitImplementing, append([]coretest.UnitEdit{coretest.OfTask(task)}, edits...)...))
	}
	for _, tc := range []struct {
		mode    kinds.WorktreeMode
		changes bool
	}{{kinds.WorktreeModeCode, true}, {kinds.WorktreeModeCheckout, false}} {
		t.Run(string(tc.mode), func(t *testing.T) {
			p := registerOf(t, s(), ask(tc.mode), inNeedWorktree, unitA)
			got := worktreeWrites(p)
			want := core.WorktreeRecord{Needed: true, ChangesCode: tc.changes, RequestedBy: core.WorktreeByEngineer}
			if p.Verdict != core.VerdictApply || len(got) != 1 || got[0].Unit != unitA || !reflect.DeepEqual(got[0].Record, want) {
				t.Errorf("plan %+v", p)
			}
			cleared := 0
			for _, w := range p.Flow {
				if st, ok := w.(core.StallWrite); ok && st.Cleared && st.Run == "run-1" {
					cleared++
				}
			}
			if cleared != 2 || len(p.Actions) != 0 || len(p.Ledger) != 0 {
				t.Errorf("cleared %d, actions %v, ledger %v", cleared, p.Actions, p.Ledger)
			}
		})
	}
	t.Run("the record keeps what it holds", func(t *testing.T) {
		old := core.WorktreeRecord{StartCommit: tipB, Path: "p"}
		p := registerOf(t, s(withWorktree(old)), ask(kinds.WorktreeModeCode), inNeedWorktree, unitA)
		got := worktreeWrites(p)[0].Record
		if got.StartCommit != tipB || got.Path != "p" || !got.Needed || got.RequestedBy != core.WorktreeByEngineer {
			t.Errorf("record %+v", got)
		}
	})
}

func TestQuotaChangeRows(t *testing.T) {
	r := rulesOf(t)
	for _, state := range []flow.UnitState{
		flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart, flow.UnitImplementing,
		flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport,
	} {
		e, ok := r.Units.Lookup("名额或策略参数变化", state)
		if !ok {
			t.Errorf("%s: no cell", state)
			continue
		}
		wantWhere := core.WhereGeneral
		wantRow := "design-flow#各状态通用的规定|名额或策略参数变化"
		if state == flow.UnitAwaitingStart {
			wantWhere, wantRow = core.WhereOwn, "design-flow#待开工|名额或策略参数变化"
		}
		if e.Where != wantWhere || e.Row != wantRow {
			t.Errorf("%s: %s %q", state, e.Where, e.Row)
		}
		if p := e.Rule(snap(), core.Input{}, unitRef(unitA)); p.Verdict != core.VerdictApply || p.Row != wantRow || len(p.Flow)+len(p.Ledger)+len(p.Actions)+len(p.Bound) != 0 {
			t.Errorf("%s: plan %+v", state, p)
		}
	}
	if e, ok := r.Units.Lookup("名额或策略参数变化", flow.UnitEnded); !ok || e.Where != core.WhereLate {
		t.Errorf("the cell for an ended unit is %+v, want the late table's", e)
	}
}

func TestRegisterCells(t *testing.T) {
	r := rulesOf(t)
	type cell struct {
		input core.TableInput
		state flow.UnitState
		where core.Where
		row   string
	}
	var want []cell
	add := func(input core.TableInput, where core.Where, row string, states ...flow.UnitState) {
		for _, s := range states {
			want = append(want, cell{input, s, where, row})
		}
	}
	all8 := []flow.UnitState{
		flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart, flow.UnitImplementing,
		flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport,
	}
	add("worktree 备好", core.WhereOwn, "design-flow#待开工|worktree 备好", flow.UnitAwaitingStart)
	add("名额或策略参数变化", core.WhereOwn, "design-flow#待开工|名额或策略参数变化", flow.UnitAwaitingStart)
	add("需要 worktree", core.WhereOwn, "design-flow#实施中|需要 worktree", flow.UnitImplementing)
	add("worktree 备好", core.WhereOwn, "design-flow#实施中|worktree 备好", flow.UnitImplementing)
	add("worktree 备好", core.WhereOwn, "design-flow#已结束|worktree 备好、补开 issue 的结果", flow.UnitEnded)
	add("补开 issue 的结果", core.WhereOwn, "design-flow#已结束|worktree 备好、补开 issue 的结果", flow.UnitEnded)
	add("worktree 备好", core.WhereGeneral, "design-flow#各状态通用的规定|worktree 备好", flow.UnitAwaitingPlan, flow.UnitPlanPending)
	add("名额或策略参数变化", core.WhereGeneral, "design-flow#各状态通用的规定|名额或策略参数变化",
		flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitImplementing, flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport)
	add("依赖或等待变为满足", core.WhereGeneral, "design-flow#各状态通用的规定|依赖或等待变为满足", all8...)
	add("依赖或等待不再满足", core.WhereGeneral, "design-flow#各状态通用的规定|依赖或等待不再满足", all8...)
	add("worktree 备好", core.WhereImpossible, "design-flow#不会出现的输入|worktree 备好",
		flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport)
	afterStart := []flow.UnitState{flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport}
	beforeImplementing := []flow.UnitState{flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart}
	add(inSubmitOrReport, core.WhereOwn, "design-flow#实施中|可以送审或报告", flow.UnitImplementing)
	add(inCheckResult, core.WhereOwn, "design-flow#实施中|送审核对的结果", flow.UnitImplementing)
	add(inCheckResult, core.WhereImpossible, "design-flow#不会出现的输入|送审核对的结果", append(beforeImplementing, afterStart...)...)
	add(inStuck, core.WhereOwn, "design-flow#实施中|做不下去", flow.UnitImplementing)
	add(inStuck, core.WhereImpossible, "design-flow#不会出现的输入|做不下去", flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain)
	add(inBranchGone, core.WhereGeneral, "design-flow#各状态通用的规定|工作分支不在了", append([]flow.UnitState{flow.UnitImplementing}, afterStart...)...)
	add(inBranchGone, core.WhereImpossible, "design-flow#不会出现的输入|工作分支不在了", beforeImplementing...)
	add(inNeverMet, core.WhereGeneral, "design-flow#各状态通用的规定|依赖或等待不会满足", all8...)
	late := "design-flow#迟到或重复的输入|依赖或等待变为满足、依赖或等待不再满足、依赖或等待不会满足、定义冲突的对方结束、名额或策略参数变化"
	for _, in := range []core.TableInput{inMet, inUnmetInput, inNeverMet, "定义冲突的对方结束", inQuota} {
		add(in, core.WhereLate, late, flow.UnitEnded)
	}

	if got := len(r.Units.Cells()); got != len(want) {
		t.Errorf("%d cells registered, want %d", got, len(want))
	}
	for _, c := range want {
		e, ok := r.Units.Lookup(c.input, c.state)
		switch {
		case !ok:
			t.Errorf("%s/%s: no cell", c.input, c.state)
		case e.Where != c.where || e.Row != c.row || (e.Rule == nil) != (c.where == core.WhereImpossible):
			t.Errorf("%s/%s: %s %q rule %v", c.input, c.state, e.Where, e.Row, e.Rule != nil)
		}
	}
	for state, positions := range map[flow.UnitState][]int{flow.UnitAwaitingStart: {5, 6, 7}, flow.UnitImplementing: {8, 9, 10, 11, 12, 13, 14}} {
		var got []int
		for _, e := range r.UnitNext.Rows(state) {
			got = append(got, e.Position)
			if e.Row[:len("design-flow#单元的下一步|")] != "design-flow#单元的下一步|" {
				t.Errorf("%s row %d: %q", state, e.Position, e.Row)
			}
		}
		if !slices.Equal(got, positions) {
			t.Errorf("%s: rows %v, want %v", state, got, positions)
		}
	}
	if err := unitwork.Register(r); err == nil {
		t.Error("a second Register succeeded")
	}
}
