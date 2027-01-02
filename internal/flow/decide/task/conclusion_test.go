package task_test

import (
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	otherRun = ids.RunID("0190a0b2-0000-7000-8000-0000000000d2")
	holdID   = port.HoldID("hold-1")
)

var unitObj = func(u ids.ItemID) core.ObjectRef { return core.ObjectRef{Kind: core.ObjectUnit, ID: string(u)} }

func conclusionIn(matter string, o kinds.Outcome, edit func(*kinds.ArchitectResult)) core.Input {
	return archResult(func(a *kinds.ArchitectResult) {
		a.Conclusion = kinds.Conclusion{Matter: matter, Outcome: o}
		if edit != nil {
			edit(a)
		}
	})
}

// conclude runs the unit cell of state for unit, or the Other rule when unit
// is empty.
func conclude(t *testing.T, r *core.Rules, s *core.Snapshot, in core.Input, unit ids.ItemID, state flow.UnitState) core.Plan {
	t.Helper()
	var e core.RuleEntry
	var ok bool
	object := taskObj
	if unit == "" {
		e, ok = r.Other.Lookup("对交办的事的结论")
	} else {
		e, ok = r.Units.Lookup("对交办的事的结论", state)
		object = unitObj(unit)
	}
	if !ok || e.Rule == nil {
		t.Fatalf("no rule for the conclusion of %q/%s", unit, state)
	}
	p := e.Rule(s, in, object)
	if err := p.Validate(); err != nil {
		t.Fatalf("plan invalid: %v", err)
	}
	return p
}

func taken(no int64, origin flow.QueueOrigin, run ids.RunID, units ...ids.ItemID) core.QueueEntry {
	e := entry(no, origin, 1, units...)
	e.Taken = run
	return e
}

func awaitingHold(id port.HoldID) coretest.UnitEdit {
	return func(u *core.UnitView) {
		u.Ledger.Holds = append(u.Ledger.Holds, port.Hold{ID: id, Item: u.Ledger.ID, Reason: flow.HoldAwaitingArchitect.String()})
	}
}

func conclusionSnap(q []core.QueueEntry, opts ...coretest.Option) *core.Snapshot {
	opts = append([]coretest.Option{
		withSession(), coretest.WithSessionRun(architect, archRun),
		coretest.WithUnit(unitA, flow.UnitAwaitingPlan, coretest.OfTask(theTask), awaitingHold(holdID)),
		coretest.WithUnit(unitB, flow.UnitAwaitingPlan, coretest.OfTask(theTask)),
	}, opts...)
	return taskSnap(flow.TaskAwaitingUnits, []coretest.TaskEdit{withQueue(q...)}, opts...)
}

func removed(p core.Plan) []core.QueueWrite {
	var out []core.QueueWrite
	for _, w := range queueWrites(p.Flow) {
		if w.Removed {
			out = append(out, w)
		}
	}
	return out
}

func recordOf(p core.Plan) (core.TaskRecordWrite, bool) {
	for _, w := range p.Flow {
		if r, ok := w.(core.TaskRecordWrite); ok {
			return r, true
		}
	}
	return core.TaskRecordWrite{}, false
}

// TestTaskConclusionCells checks that the conclusion has a rule in each of
// the nine states of a unit, the late one in 已结束, and one for the Other
// route.
func TestTaskConclusionCells(t *testing.T) {
	r := rules(t, true)
	states := 0
	for _, c := range r.Units.Cells() {
		if c.Input != "对交办的事的结论" {
			continue
		}
		states++
		e, _ := r.Units.Lookup(c.Input, c.State)
		want := core.WhereGeneral
		if c.State == flow.UnitEnded {
			want = core.WhereLate
		}
		if e.Where != want || e.Rule == nil {
			t.Errorf("%s: where %s, rule nil %v, want %s", c.State, e.Where, e.Rule == nil, want)
		}
	}
	if states != 9 {
		t.Errorf("%d unit cells, want 9", states)
	}
	if e, ok := r.Other.Lookup("对交办的事的结论"); !ok || e.Rule == nil {
		t.Error("no rule for the Other route")
	}
}

// TestTaskConclusionDispatch checks that the conclusion of an entry the run
// took removes it, runs the matter's rule, sets that the architect returned
// and lets the unit routes after the first register nothing.
func TestTaskConclusionDispatch(t *testing.T) {
	r := rules(t, true)
	marker := port.RecordEvent{Item: unitA, Payload: port.Reopened{}}
	if err := r.Matters.Add(flow.OriginNeverMet, "design-flow#交给 architect 的事和它的结论|依赖或等待不会满足",
		[]kinds.Outcome{kinds.OutcomeCancel}, func(*core.Snapshot, core.Input, ids.ItemID, core.QueueEntry, kinds.Conclusion) core.Plan {
			return core.Plan{Ledger: []port.LedgerWrite{marker}}
		}); err != nil {
		t.Fatal(err)
	}
	q := []core.QueueEntry{taken(7, flow.OriginNeverMet, archRun, unitA, unitB)}
	in := conclusionIn("7", kinds.OutcomeCancel, nil)

	p := conclude(t, r, conclusionSnap(q), in, unitA, flow.UnitAwaitingPlan)
	if p.Row != "design-flow#交给 architect 的事和它的结论|依赖或等待不会满足" || p.Verdict != core.VerdictApply {
		t.Errorf("row %q verdict %s", p.Row, p.Verdict)
	}
	if rm := removed(p); len(rm) != 1 || rm[0].Entry.No != 7 || rm[0].Entry.Taken != archRun {
		t.Errorf("removals %+v, want entry 7 taken by the run", rm)
	}
	if !slices.Contains(p.Ledger, port.LedgerWrite(marker)) {
		t.Error("the matter's rule did not run")
	}
	if rec, ok := recordOf(p); !ok || !rec.ArchitectReturned || len(rec.Unconcluded) != 0 {
		t.Errorf("task record %+v, want returned with no unconcluded run", rec)
	}
	var rel []port.ReleaseHold
	for _, w := range p.Ledger {
		if h, ok := w.(port.ReleaseHold); ok {
			rel = append(rel, h)
		}
	}
	if len(rel) != 1 || rel[0].Hold != holdID {
		t.Errorf("released %+v, want hold %s", rel, holdID)
	}

	second := conclude(t, r, conclusionSnap(q), in, unitB, flow.UnitAwaitingPlan)
	if len(second.Ledger)+len(second.Flow)+len(second.Actions) != 0 || second.Verdict != core.VerdictApply {
		t.Errorf("second unit route plan %+v, want nothing", second)
	}

	// Taken is not recorded yet: the matter number finds the entry.
	q[0].Taken = ""
	p = conclude(t, r, conclusionSnap(q), in, "", "")
	if rm := removed(p); len(rm) != 1 || rm[0].Entry.Taken != archRun {
		t.Errorf("removals %+v, want entry 7 with the run as its taker", rm)
	}
}

// TestTaskConclusionBeforeStartResult checks a conclusion read before the
// result of the start that handed its entry again: the entry, still taken by
// the earlier run that did not conclude it, is found by its number and by
// its origin, and is concluded, not handed back.
func TestTaskConclusionBeforeStartResult(t *testing.T) {
	r := rules(t, true)
	passed := func(a *kinds.ArchitectResult) {
		a.Verification = &kinds.Verification{Result: kinds.VerificationResultPassed, Text: "ok"}
	}
	s := taskSnap(flow.TaskVerifying, []coretest.TaskEdit{withQueue(taken(4, flow.OriginVerify, otherRun))},
		withSession(), coretest.WithSessionRun(architect, archRun))
	for _, matter := range []string{"4", "verify"} {
		p := conclude(t, r, s, conclusionIn(matter, kinds.OutcomeVerify, passed), "", "")
		if rm := removed(p); len(rm) != 1 || rm[0].Entry.No != 4 || rm[0].Entry.Taken != archRun {
			t.Errorf("matter %s: removals %+v, want entry 4 taken by the run", matter, rm)
		}
		if rec, ok := recordOf(p); !ok || len(rec.Unconcluded) != 0 {
			t.Errorf("matter %s: task record %+v, want no unconcluded run", matter, rec)
		}
	}
}

// TestTaskConclusionReleasesHolds checks when the awaiting-architect holds
// of the entry's units go: at once, at the settling of the plan changes the
// result carries, and not while another entry of the unit still awaits the
// architect.
func TestTaskConclusionReleasesHolds(t *testing.T) {
	r := rules(t, true)
	q := []core.QueueEntry{taken(3, flow.OriginWritePlan, archRun, unitA)}
	in := conclusionIn("3", kinds.OutcomeChangePlan, func(a *kinds.ArchitectResult) {
		a.Plans = []kinds.PlanFile{{Unit: unitA, Path: "p"}, {Unit: unitB, Path: "q"}}
	})
	p := conclude(t, r, conclusionSnap(q), in, unitA, flow.UnitAwaitingPlan)
	var upd []port.UpdateHold
	for _, w := range p.Ledger {
		switch w := w.(type) {
		case port.UpdateHold:
			upd = append(upd, w)
		case port.ReleaseHold:
			t.Errorf("hold released at once: %+v", w)
		}
	}
	if len(upd) != 1 || upd[0].Hold != holdID || upd[0].Awaiting.Change != core.PlanChanges([]ids.ItemID{unitA, unitB}) {
		t.Errorf("updates %+v, want the hold to await the changes of both units", upd)
	}

	q = append(q, entry(4, flow.OriginEngineerStuck, 2, unitA))
	p = conclude(t, r, conclusionSnap(q), conclusionIn("3", kinds.OutcomeChangePlan, nil), unitA, flow.UnitAwaitingPlan)
	for _, w := range p.Ledger {
		t.Errorf("write %+v while another entry of the unit awaits the architect", w)
	}
}

// TestTaskConclusionRefused checks that an outcome the matter does not
// accept leaves the entry, taken by the run, and marks the run with what
// was missing.
func TestTaskConclusionRefused(t *testing.T) {
	r := rules(t, true)
	q := []core.QueueEntry{taken(3, flow.OriginWritePlan, archRun, unitA)}
	s := conclusionSnap(q, coretest.WithTask(theTask, flow.TaskAwaitingUnits, withQueue(q...), func(tv *core.TaskView) { tv.Unconcluded = []ids.RunID{otherRun} }))
	p := conclude(t, r, s, conclusionIn("3", kinds.OutcomeVerify, nil), unitA, flow.UnitAwaitingPlan)
	if len(removed(p)) != 0 || len(p.Ledger) != 0 {
		t.Errorf("plan %+v, want the entry left and nothing written to the ledger", p)
	}
	rec, ok := recordOf(p)
	if !ok || !rec.ArchitectReturned || !slices.Equal(rec.Unconcluded, []ids.RunID{otherRun, archRun}) {
		t.Errorf("task record %+v, want both unconcluded runs", rec)
	}
	if want := "the outcome verify is not a conclusion of this matter"; rec.Missing != want {
		t.Errorf("missing %q, want %q", rec.Missing, want)
	}
	if w := queueWrites(p.Flow); len(w) != 1 || w[0].Entry.No != 3 || w[0].Entry.Taken != archRun {
		t.Errorf("queue writes %+v, want entry 3 kept for the run", w)
	}
}

// TestTaskConclusionMissing checks a conclusion on a matter not handed and a
// conclusion that lacks what its outcome needs: the run is marked with what
// is missing.
func TestTaskConclusionMissing(t *testing.T) {
	r := rules(t, true)
	q := []core.QueueEntry{taken(3, flow.OriginWritePlan, archRun, unitA)}
	p := conclude(t, r, conclusionSnap(q), conclusionIn("99", kinds.OutcomeChangePlan, nil), unitA, flow.UnitAwaitingPlan)
	if rec, ok := recordOf(p); !ok || !slices.Equal(rec.Unconcluded, []ids.RunID{archRun}) || len(removed(p)) != 0 ||
		rec.Missing != "the result does not conclude the matter the run was given" {
		t.Errorf("plan %+v, want the run marked with the conclusion missing and the entry kept", p)
	}

	failed := func(a *kinds.ArchitectResult) {
		a.Verification = &kinds.Verification{Result: kinds.VerificationResultFailed, Text: "no"}
	}
	s := taskSnap(flow.TaskVerifying, nil, withSession(), coretest.WithSessionRun(architect, archRun))
	p = conclude(t, r, s, conclusionIn("verify", kinds.OutcomeVerify, failed), "", "")
	w := queueWrites(p.Flow)
	if len(w) != 1 || w[0].Entry.Origin != flow.OriginVerify || w[0].Entry.Taken != archRun || w[0].Removed || w[0].Entry.No != 0 {
		t.Errorf("queue writes %+v, want a new verify entry handed to the run", w)
	}
	if rec, _ := recordOf(p); !slices.Equal(rec.Unconcluded, []ids.RunID{archRun}) ||
		rec.Missing != "the verification conclusion is missing, or it failed without new units" {
		t.Errorf("task record %+v, want the run marked with what the check found missing", rec)
	}

	withUnits := func(a *kinds.ArchitectResult) { failed(a); a.AddUnits = []kinds.NewUnit{{Ref: "u", Title: "u"}} }
	p = conclude(t, r, s, conclusionIn("verify", kinds.OutcomeVerify, withUnits), "", "")
	if rec, _ := recordOf(p); len(rec.Unconcluded) != 0 || len(queueWrites(p.Flow)) != 0 {
		t.Errorf("plan %+v, want a conclusion of a state matter with nothing queued", p)
	}

	// A state matter the state no longer hands is not handed.
	p = conclude(t, r, taskSnap(flow.TaskAwaitingUnits, nil), conclusionIn("decompose", kinds.OutcomeBreakdown, nil), "", "")
	if rec, _ := recordOf(p); !slices.Equal(rec.Unconcluded, []ids.RunID{archRun}) ||
		rec.Missing != "the result does not conclude the matter the run was given" || len(queueWrites(p.Flow)) != 0 {
		t.Errorf("plan %+v, want only the mark", p)
	}
}

// TestTaskConclusionWaiting checks that a waiting conclusion and pending
// items the run raised hold the entry back, and that nothing is concluded.
func TestTaskConclusionWaiting(t *testing.T) {
	r := rules(t, true)
	q := []core.QueueEntry{taken(3, flow.OriginWritePlan, archRun, unitA)}
	p := conclude(t, r, conclusionSnap(q), conclusionIn("3", kinds.OutcomeWaiting, nil), unitA, flow.UnitAwaitingPlan)
	w := queueWrites(p.Flow)
	if len(w) != 1 || w[0].Removed || w[0].Entry.Taken != "" || w[0].Entry.HeldBack == nil ||
		*w[0].Entry.HeldBack != (flow.HeldBack{Kind: flow.HeldBackQuestion, Ref: string(archRun)}) {
		t.Errorf("queue writes %+v, want entry 3 held for a question of the run", w)
	}
	if len(p.Ledger) != 0 {
		t.Errorf("ledger writes %+v, want none: the hold stays", p.Ledger)
	}
	if rec, _ := recordOf(p); !rec.ArchitectReturned || len(rec.Unconcluded) != 0 {
		t.Errorf("task record %+v", rec)
	}

	pending := func(id ids.PendingID, run ids.RunID, when int, answered bool) port.PendingValue {
		return port.PendingValue{ID: id, Raiser: run, RaisedAt: at(when), Answered: answered}
	}
	s := conclusionSnap(q, coretest.WithTask(theTask, flow.TaskAwaitingUnits, withQueue(q...), func(tv *core.TaskView) {
		tv.Ledger.Pendings = []port.PendingValue{pending("p-3", archRun, 3, false), pending("p-1", archRun, 1, true), pending("p-2", otherRun, 2, false)}
	}), coretest.WithUnit(unitA, flow.UnitAwaitingPlan, coretest.OfTask(theTask), func(u *core.UnitView) {
		u.Ledger.Pendings = []port.PendingValue{pending("p-4", archRun, 2, false)}
	}))
	p = conclude(t, r, s, conclusionIn("3", kinds.OutcomeChangePlan, nil), unitA, flow.UnitAwaitingPlan)
	w = queueWrites(p.Flow)
	if len(w) != 1 || w[0].Removed || w[0].Entry.HeldBack == nil || *w[0].Entry.HeldBack != (flow.HeldBack{Kind: flow.HeldBackPending, Ref: "p-4"}) {
		t.Errorf("queue writes %+v, want entry 3 held for the first pending of the run", w)
	}
}

// TestTaskConclusionEndedUnit checks the late cell: the entry is taken out,
// the matter's rule does not run.
func TestTaskConclusionEndedUnit(t *testing.T) {
	r := rules(t, true)
	if err := r.Matters.Add(flow.OriginNeverMet, "design-flow#交给 architect 的事和它的结论|依赖或等待不会满足", []kinds.Outcome{kinds.OutcomeCancel},
		func(*core.Snapshot, core.Input, ids.ItemID, core.QueueEntry, kinds.Conclusion) core.Plan {
			return core.Plan{Ledger: []port.LedgerWrite{port.RecordEvent{Item: unitA, Payload: port.Reopened{}}}}
		}); err != nil {
		t.Fatal(err)
	}
	q := []core.QueueEntry{taken(7, flow.OriginNeverMet, archRun, unitA)}
	s := conclusionSnap(q, coretest.WithUnit(unitA, flow.UnitEnded, coretest.OfTask(theTask)),
		coretest.WithTask(theTask, flow.TaskAwaitingUnits, withQueue(q...), func(tv *core.TaskView) {
			tv.Unconcluded, tv.Missing = []ids.RunID{otherRun}, "the matter 7 is not concluded"
		}))
	p := conclude(t, r, s, conclusionIn("7", kinds.OutcomeCancel, nil), unitA, flow.UnitEnded)
	if len(removed(p)) != 1 || len(p.Ledger) != 0 {
		t.Errorf("plan %+v, want the entry taken out and no rule run", p)
	}
	if rec, ok := recordOf(p); !ok || !rec.ArchitectReturned || len(rec.Unconcluded) != 0 || rec.Missing != "" {
		t.Errorf("task record %+v, %v, want returned with the marks and what was missing cleared", rec, ok)
	}
}

// TestTaskConclusionOtherMatter checks that a conclusion naming a matter
// other than the entry the run took is no conclusion: the entry it took is
// handed back to it, the run is marked, and the matter it named is left as
// it is.
func TestTaskConclusionOtherMatter(t *testing.T) {
	r := rules(t, true)
	if err := r.Matters.Add(flow.OriginNeverMet, "design-flow#交给 architect 的事和它的结论|依赖或等待不会满足", []kinds.Outcome{kinds.OutcomeCancel},
		func(*core.Snapshot, core.Input, ids.ItemID, core.QueueEntry, kinds.Conclusion) core.Plan {
			return core.Plan{Ledger: []port.LedgerWrite{port.RecordEvent{Item: unitB, Payload: port.Reopened{}}}}
		}); err != nil {
		t.Fatal(err)
	}
	q := []core.QueueEntry{taken(3, flow.OriginWritePlan, archRun, unitA), entry(5, flow.OriginNeverMet, 2, unitB)}
	for _, unit := range []ids.ItemID{unitA, ""} {
		p := conclude(t, r, conclusionSnap(q), conclusionIn("5", kinds.OutcomeCancel, nil), unit, flow.UnitAwaitingPlan)
		if len(removed(p)) != 0 || len(p.Ledger) != 0 {
			t.Errorf("route %q: plan %+v, want nothing concluded", unit, p)
		}
		if w := queueWrites(p.Flow); len(w) != 1 || w[0].Entry.No != 3 || w[0].Entry.Taken != archRun {
			t.Errorf("route %q: queue writes %+v, want entry 3 handed back to the run", unit, w)
		}
		if rec, _ := recordOf(p); !slices.Equal(rec.Unconcluded, []ids.RunID{archRun}) || rec.Missing != "the result does not conclude the matter the run was given" {
			t.Errorf("route %q: task record %+v, want the run marked with the conclusion missing", unit, rec)
		}
	}
}

// TestTaskConclusionCheck checks that the dispatcher takes from the matter's
// check, not from the plans the result carries, which units the conclusion
// changes the plan of, and that a conclusion the check finds lacking is
// handed back with the entry and the hold left, the run marked with what the
// check found missing.
func TestTaskConclusionCheck(t *testing.T) {
	const row = "design-flow#交给 architect 的事和它的结论|依赖或等待不会满足"
	marker := port.RecordEvent{Item: unitB, Payload: port.Reopened{}}
	q := []core.QueueEntry{taken(7, flow.OriginNeverMet, archRun, unitA)}
	withPlan := func(a *kinds.ArchitectResult) { a.Plans = []kinds.PlanFile{{Unit: unitA, Path: "p"}} }
	holdWrites := func(p core.Plan) (upd []port.UpdateHold, rel []port.ReleaseHold) {
		for _, w := range p.Ledger {
			switch w := w.(type) {
			case port.UpdateHold:
				upd = append(upd, w)
			case port.ReleaseHold:
				rel = append(rel, w)
			}
		}
		return upd, rel
	}
	for _, tc := range []struct {
		name    string
		changed []ids.ItemID
		missing string
		edit    func(*kinds.ArchitectResult)
	}{
		{"missing", nil, "the issue i1 has no disposition", withPlan},
		{"changed without a plan file", []ids.ItemID{unitA}, "", nil},
		{"nothing changed with a plan file", nil, "", withPlan},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := rules(t, true)
			var seen []core.QueueEntry
			check := func(_ *core.Snapshot, _ core.Input, task ids.ItemID, e core.QueueEntry, c kinds.Conclusion) ([]ids.ItemID, string) {
				if task == theTask && c.Outcome == kinds.OutcomeCancel {
					seen = append(seen, e)
				}
				return tc.changed, tc.missing
			}
			if err := r.Matters.AddChecked(flow.OriginNeverMet, row, []kinds.Outcome{kinds.OutcomeCancel},
				func(*core.Snapshot, core.Input, ids.ItemID, core.QueueEntry, kinds.Conclusion) core.Plan {
					return core.Plan{Ledger: []port.LedgerWrite{marker}}
				}, check); err != nil {
				t.Fatal(err)
			}
			p := conclude(t, r, conclusionSnap(q), conclusionIn("7", kinds.OutcomeCancel, tc.edit), unitA, flow.UnitAwaitingPlan)
			if len(seen) != 1 || seen[0].No != 7 {
				t.Errorf("check saw %+v, want entry 7 once", seen)
			}
			upd, rel := holdWrites(p)
			switch {
			case tc.missing != "":
				rec, _ := recordOf(p)
				w := queueWrites(p.Flow)
				if len(removed(p)) != 0 || len(w) != 1 || w[0].Entry.No != 7 || w[0].Entry.Taken != archRun || !slices.Equal(rec.Unconcluded, []ids.RunID{archRun}) {
					t.Errorf("plan %+v, want entry 7 handed back to the run and the run marked", p)
				}
				if rec.Missing != tc.missing {
					t.Errorf("missing %q, want the check's %q", rec.Missing, tc.missing)
				}
				if len(p.Ledger) != 0 {
					t.Errorf("ledger writes %+v, want none: the hold stays and the rule does not run", p.Ledger)
				}
			case len(tc.changed) > 0:
				if len(rel) != 0 || len(upd) != 1 || upd[0].Hold != holdID || upd[0].Awaiting.Change != core.PlanChanges([]ids.ItemID{unitA}) {
					t.Errorf("updates %+v, releases %+v, want the hold to await the change of %s", upd, rel, unitA)
				}
			default:
				if len(upd) != 0 || len(rel) != 1 || rel[0].Hold != holdID {
					t.Errorf("updates %+v, releases %+v, want the hold released now", upd, rel)
				}
			}
			if ran := slices.Contains(p.Ledger, port.LedgerWrite(marker)); ran != (tc.missing == "") {
				t.Errorf("the matter's rule ran: %v", ran)
			}
		})
	}
}

// TestTaskConclusionNoRule checks that a matter of an origin without a rule
// stalls, so the conclusion is not lost silently.
func TestTaskConclusionNoRule(t *testing.T) {
	q := []core.QueueEntry{taken(7, flow.OriginNeverMet, archRun, unitA)}
	p := conclude(t, rules(t, true), conclusionSnap(q), conclusionIn("7", kinds.OutcomeCancel, nil), unitA, flow.UnitAwaitingPlan)
	if p.Verdict != core.VerdictStall || p.Stall == nil {
		t.Errorf("verdict %s, want a stall", p.Verdict)
	}
}

// TestTaskRehand checks the exported re-hand: the entry stays with the run
// and the run is marked once, with what was missing.
func TestTaskRehand(t *testing.T) {
	q := []core.QueueEntry{entry(3, flow.OriginWritePlan, 1, unitA)}
	s := conclusionSnap(q)
	f := task.Rehand(s, theTask, q[0], archRun, "the plan is missing")
	if len(f.Flow) != 2 {
		t.Fatalf("flow writes %+v", f.Flow)
	}
	if w := queueWrites(f.Flow); len(w) != 1 || w[0].Entry.Taken != archRun || w[0].Entry.No != 3 {
		t.Errorf("queue writes %+v", w)
	}
	if rec, ok := recordOf(core.Plan{Flow: f.Flow}); !ok || rec.Missing != "the plan is missing" {
		t.Errorf("task record %+v, want what was missing beside the mark", rec)
	}
	s.Tasks[theTask].Unconcluded = []ids.RunID{archRun}
	f = task.Rehand(s, theTask, q[0], archRun, "")
	for _, w := range f.Flow {
		if rec, ok := w.(core.TaskRecordWrite); ok && !slices.Equal(rec.Unconcluded, []ids.RunID{archRun}) {
			t.Errorf("unconcluded %v, want the run once", rec.Unconcluded)
		}
	}
}

// TestTaskRehandAtLimit checks that a re-hand whose mark brings the runs of
// the architect without a valid result to the limit only marks the run and
// gives the matter back, the dispatcher's re-hand too: the stall is recorded
// by the task's next step, which reads the count with the mark
// (TestTaskNextStallsAtLimit).
func TestTaskRehandAtLimit(t *testing.T) {
	q := []core.QueueEntry{entry(3, flow.OriginWritePlan, 1, unitA)}
	atLimit := []coretest.Option{
		limits(0, 2),
		coretest.WithTask(theTask, flow.TaskAwaitingUnits, withQueue(q...), func(tv *core.TaskView) { tv.Unconcluded = []ids.RunID{otherRun} }),
		coretest.WithSession(architect, port.SessionKindArchitect, taskObj, func(v *core.SessionView) { v.InvalidRuns = 2 }),
		coretest.WithSessionRun(architect, archRun),
	}
	f := task.Rehand(conclusionSnap(q, atLimit...), theTask, q[0], archRun, "")
	if got := stallWrites(f.Flow); len(got) != 0 {
		t.Errorf("stalls %+v at the limit, want none", got)
	}
	if rec, ok := recordOf(core.Plan{Flow: f.Flow}); !ok || !slices.Equal(rec.Unconcluded, []ids.RunID{otherRun, archRun}) {
		t.Errorf("record %+v, want the run marked after the earlier one", rec)
	}

	took := []core.QueueEntry{taken(3, flow.OriginWritePlan, archRun, unitA)}
	atLimit[1] = coretest.WithTask(theTask, flow.TaskAwaitingUnits, withQueue(took...), func(tv *core.TaskView) { tv.Unconcluded = []ids.RunID{otherRun} })
	p := conclude(t, rules(t, true), conclusionSnap(took, atLimit...), conclusionIn("3", kinds.OutcomeVerify, nil), unitA, flow.UnitAwaitingPlan)
	if got := stallWrites(p.Flow); len(got) != 0 {
		t.Errorf("dispatcher's re-hand: stalls %+v, want none", got)
	}
	if rec, ok := recordOf(p); !ok || !slices.Equal(rec.Unconcluded, []ids.RunID{otherRun, archRun}) {
		t.Errorf("dispatcher's re-hand: record %+v, want the run marked after the earlier one", rec)
	}
}
