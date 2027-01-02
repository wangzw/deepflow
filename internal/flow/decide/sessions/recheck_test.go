package sessions_test

import (
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/sessions"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	project ids.ProjectID = "0190a0b2-0000-7000-8000-000000000e01"
	unit    ids.ItemID    = "0190a0b2-0000-7000-8000-000000000e02"
	task    ids.ItemID    = "0190a0b2-0000-7000-8000-000000000e03"
	report  ids.ReportID  = "0190a0b2-0000-7000-8000-000000000e04"
)

var now = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

var (
	unitObj    = core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}
	taskObj    = core.ObjectRef{Kind: core.ObjectTask, ID: string(task)}
	reportObj  = core.ObjectRef{Kind: core.ObjectReport, ID: string(report)}
	projectObj = core.ObjectRef{Kind: core.ObjectProject}
)

// refuses is the fixture precondition: it refuses while the object has an
// unfinished advancing action, a hold, the project is paused, or dispatch
// stops and the action starts a session.
func refuses(s *core.Snapshot, o core.ObjectRef, k core.ActionKind) bool {
	if s.ProjectView.PausedSince != nil || !core.DispatchAllows(s, o, k) {
		return true
	}
	switch o.Kind {
	case core.ObjectUnit:
		u := s.Units[ids.ItemID(o.ID)]
		return u.Flow.Advancing != nil || len(u.Ledger.Holds) > 0
	case core.ObjectTask:
		return s.Tasks[ids.ItemID(o.ID)].Advancing != nil
	case core.ObjectReport:
		return s.Reports[ids.ReportID(o.ID)].Advancing != nil
	case core.ObjectProject:
		return s.ProjectView.Advancing != nil
	}
	return false
}

func step(s *core.Snapshot, o core.ObjectRef, k core.ActionKind, forWhat string) core.Next {
	return core.Next{Object: o, Row: "design-flow#fixture|row", Action: &core.Action{
		Kind: k, Project: s.Project, Object: o, Key: s.NextAdvanceKey(k, o), For: forWhat,
	}}
}

// fixture returns rules whose implementing unit first prepares a worktree
// it lacks, then resumes its engineer while there is something to hand; an
// in-review unit starts a review of the current version; a decomposing task
// starts its architect.
func fixture(t *testing.T) *core.Rules {
	t.Helper()
	r := &core.Rules{}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(r.SetPrecondition(func(s *core.Snapshot, o core.ObjectRef, k core.ActionKind) bool { return !refuses(s, o, k) }))
	must(r.UnitNext.Add(flow.UnitImplementing, 1, "design-flow#fixture|worktree", func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		if s.Units[ids.ItemID(o.ID)].Flow.Worktree != nil {
			return core.Next{}, false
		}
		return step(s, o, core.ActionPrepareWorktree, ""), true
	}))
	must(r.UnitNext.Add(flow.UnitImplementing, 2, "design-flow#fixture|resume", func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		if len(s.Units[ids.ItemID(o.ID)].Flow.ForEngineer) == 0 {
			return core.Next{}, false
		}
		return step(s, o, core.ActionStartEngineer, "items"), true
	}))
	must(r.UnitNext.Add(flow.UnitInReview, 1, "design-flow#fixture|review", func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		return step(s, o, core.ActionStartReview, strconv.Itoa(s.Units[ids.ItemID(o.ID)].Ledger.Current)), true
	}))
	must(r.TaskNext.Add(flow.TaskDecomposing, 1, "design-flow#fixture|architect", func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		return step(s, o, core.ActionStartArchitect, "decompose"), true
	}))
	return r
}

func handing(u *core.UnitView) {
	u.Flow.Worktree = &core.WorktreeRecord{Needed: true, ChangesCode: true, Ready: true}
	u.Flow.ForEngineer = []core.EngineerItem{{Kind: flow.EngineerItemWorkUnfinished, Since: now}}
}

func implementing(opts ...coretest.Option) *core.Snapshot {
	return coretest.NewSnapshot(project, now, append(opts, coretest.WithUnit(unit, flow.UnitImplementing, handing))...)
}

// start is the action the fixture rules record for obj at snapshot s.
func start(s *core.Snapshot, obj core.ObjectRef, k core.ActionKind, forWhat string) core.Action {
	return *step(s, obj, k, forWhat).Action
}

func recheck(t *testing.T, r *core.Rules, s *core.Snapshot, a core.Action) bool {
	t.Helper()
	due, err := sessions.Recheck(r, s, a)
	if err != nil {
		t.Fatalf("Recheck: %v", err)
	}
	return due
}

func TestRecheckDueWhenNothingChanged(t *testing.T) {
	r := fixture(t)
	s := implementing()
	a := start(s, unitObj, core.ActionStartEngineer, "items")
	if !recheck(t, r, s, a) {
		t.Fatal("a start nothing changed for is not due")
	}
}

func TestRecheckNotDueWhenPreconditionRefuses(t *testing.T) {
	r := fixture(t)
	for _, tc := range []struct {
		name string
		opts []coretest.Option
		edit func(*core.UnitView)
	}{
		{name: "hold", edit: func(u *core.UnitView) {
			u.Ledger.Holds = []port.Hold{{ID: "h1", Reason: string(flow.HoldHalted), PlacedAt: now}}
		}},
		{name: "project pause", opts: []coretest.Option{coretest.WithProjectView(func(p *core.ProjectView) { p.PausedSince = &now })}},
		{name: "dispatch stop", opts: []coretest.Option{coretest.WithProjectView(func(p *core.ProjectView) {
			p.DispatchStops = []core.DispatchStop{{Reason: flow.DispatchStopLoginExpired, Since: now}}
		})}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := implementing()
			a := start(s, unitObj, core.ActionStartEngineer, "items")
			s = implementing(tc.opts...)
			if tc.edit != nil {
				tc.edit(s.Units[unit])
			}
			if recheck(t, r, s, a) {
				t.Fatal("a start the precondition refuses is due")
			}
		})
	}
}

func TestRecheckOwnUnfinishedRecordDoesNotRefuse(t *testing.T) {
	r := fixture(t)
	s := implementing()
	a := start(s, unitObj, core.ActionStartEngineer, "items")
	s.Units[unit].Flow.Advancing = &core.ActionRef{Kind: a.Kind, Key: a.Key, Object: a.Object}
	s.Units[unit].Flow.Advanced = 1
	if !recheck(t, r, s, a) {
		t.Fatal("the action's own unfinished record made it not due")
	}
	if s.Units[unit].Flow.Advancing == nil {
		t.Fatal("Recheck changed the snapshot it was given")
	}
}

func TestRecheckOtherUnfinishedActionRefuses(t *testing.T) {
	r := fixture(t)
	s := implementing()
	a := start(s, unitObj, core.ActionStartEngineer, "items")
	s.Units[unit].Flow.Advancing = &core.ActionRef{Kind: core.ActionPrepareWorktree, Key: "other-key", Object: unitObj}
	if recheck(t, r, s, a) {
		t.Fatal("another unfinished advancing action did not make the start not due")
	}
}

func TestRecheckNextStepChanged(t *testing.T) {
	r := fixture(t)
	t.Run("a new plan needs a worktree first", func(t *testing.T) {
		s := implementing()
		a := start(s, unitObj, core.ActionStartEngineer, "items")
		s.Units[unit].Flow.Worktree = nil
		if recheck(t, r, s, a) {
			t.Fatal("a start is due though the next step prepares a worktree")
		}
	})
	t.Run("nothing to hand any more", func(t *testing.T) {
		s := implementing()
		a := start(s, unitObj, core.ActionStartEngineer, "items")
		s.Units[unit].Flow.ForEngineer = nil
		if recheck(t, r, s, a) {
			t.Fatal("a start is due though the next step gives no action")
		}
	})
	t.Run("a re-review's version is no longer current", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, coretest.WithUnit(unit, flow.UnitInReview))
		a := start(s, unitObj, core.ActionStartReview, "1")
		if !recheck(t, r, s, a) {
			t.Fatal("a review of the current version is not due")
		}
		s.Units[unit].Ledger.Current = 2
		if recheck(t, r, s, a) {
			t.Fatal("a review of a version no longer current is due")
		}
	})
}

func TestRecheckObjectGoneOrEnded(t *testing.T) {
	r := fixture(t)
	s := implementing()
	a := start(s, unitObj, core.ActionStartEngineer, "items")
	t.Run("unit gone", func(t *testing.T) {
		if recheck(t, r, coretest.NewSnapshot(project, now), a) {
			t.Fatal("a start about a unit the snapshot lacks is due")
		}
	})
	t.Run("unit ended", func(t *testing.T) {
		s := implementing()
		s.Units[unit].Ledger.Status = port.StatusCompleted
		if recheck(t, r, s, a) {
			t.Fatal("a start about an ended unit is due")
		}
	})
	t.Run("task ended", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, coretest.WithTask(task, flow.TaskDecomposing))
		ta := start(s, taskObj, core.ActionStartArchitect, "decompose")
		if !recheck(t, r, s, ta) {
			t.Fatal("a start of an architect is not due")
		}
		s.Tasks[task].Ledger.Status = port.StatusCompleted
		if recheck(t, r, s, ta) {
			t.Fatal("a start about an ended task is due")
		}
	})
	t.Run("task gone", func(t *testing.T) {
		if recheck(t, r, coretest.NewSnapshot(project, now), core.Action{
			Kind: core.ActionStartArchitect, Project: project, Object: taskObj, Key: "k", For: "decompose",
		}) {
			t.Fatal("a start about a task the snapshot lacks is due")
		}
	})
}

// TestRecheckReportComparesNextStep checks that a report's start is due only
// when the next step of the report is the same action: NextStep gives a
// report none until a rule registry for reports exists, so a triage start is
// not due, whatever the precondition says.
func TestRecheckReportComparesNextStep(t *testing.T) {
	r := fixture(t)
	s := coretest.NewSnapshot(project, now, coretest.WithReport(report, flow.ReportTriaging))
	a := core.Action{Kind: core.ActionStartTriage, Project: project, Object: reportObj, Key: "k", For: "1"}
	if recheck(t, r, s, a) {
		t.Fatal("a report start is due though the report's next step gives no such action")
	}
	t.Run("report gone", func(t *testing.T) {
		if recheck(t, r, coretest.NewSnapshot(project, now), a) {
			t.Fatal("a start about a report the snapshot lacks is due")
		}
	})
	t.Run("own record and precondition are still read first", func(t *testing.T) {
		s.ProjectView.PausedSince = &now
		if recheck(t, r, s, a) {
			t.Fatal("a start is due in a paused project")
		}
	})
}

// projectStart is a start of a dispatcher session with brief b.
func projectStart(t *testing.T, b core.SessionBrief) core.Action {
	t.Helper()
	raw, err := core.EncodeSessionBrief(b)
	if err != nil {
		t.Fatalf("EncodeSessionBrief: %v", err)
	}
	return core.Action{Kind: core.ActionStartDispatcher, Project: project, Object: projectObj, Key: "k", For: "entry/1", Payload: raw}
}

// TestRecheckProjectJudgedByPrecondition checks the project object, which has
// no next-step registry: for a fault investigation the precondition alone
// decides.
func TestRecheckProjectJudgedByPrecondition(t *testing.T) {
	r := fixture(t)
	s := coretest.NewSnapshot(project, now)
	a := projectStart(t, core.SessionBrief{
		Purpose: core.PurposeDispatcherInvestigate, DispatcherKind: flow.DispatcherFaultInvestigation, Checkout: true,
		Carried: []core.CarriedItem{{Kind: core.CarriedDispatcherEntry, No: 1}},
	})
	if !recheck(t, r, s, a) {
		t.Fatal("a dispatcher start is not due")
	}
	s.ProjectView.Advancing = &core.ActionRef{Kind: a.Kind, Key: a.Key, Object: projectObj}
	if !recheck(t, r, s, a) {
		t.Fatal("the dispatcher start's own record made it not due")
	}
	s.ProjectView.PausedSince = &now
	if recheck(t, r, s, a) {
		t.Fatal("a dispatcher start is due in a paused project")
	}
}

// TestRecheckCollationWithEmptiedBatch checks the start of a collation
// recorded before its batch was emptied, the only member's plan withdrawn:
// the batch holds no unit and no interface list, so the start is not due
// (design-flow "处理一条输入"). It is due while the batch holds a unit, and a
// resume of the collation's session is not judged by its batches.
func TestRecheckCollationWithEmptiedBatch(t *testing.T) {
	r := fixture(t)
	brief := core.SessionBrief{
		Purpose: core.PurposeDispatcherCollate, DispatcherKind: flow.DispatcherCollation, Batches: []int64{1},
		Carried: []core.CarriedItem{{Kind: core.CarriedDispatcherEntry, No: 1}},
	}
	a := projectStart(t, brief)
	snapshot := func(members ...flow.BatchUnit) *core.Snapshot {
		return coretest.NewSnapshot(project, now,
			coretest.WithBatch(core.Batch{No: 1, Task: task, Stage: flow.BatchCollating, Members: members}),
			coretest.WithDispatcherEntry(core.DispatcherEntry{No: 1, Kind: flow.DispatcherCollation, Batches: []int64{1}, Since: now, Running: true}),
			coretest.WithProjectView(func(p *core.ProjectView) {
				p.Advancing = &core.ActionRef{Kind: a.Kind, Key: a.Key, Object: projectObj}
			}))
	}
	if recheck(t, r, snapshot(), a) {
		t.Error("the start of a collation whose batch was emptied is due")
	}
	if !recheck(t, r, snapshot(flow.BatchUnit{Unit: unit, Version: 1}), a) {
		t.Error("the start of a collation whose batch holds a unit is not due")
	}
	brief.Session = "0190a0b2-0000-7000-8000-000000000e05"
	if !recheck(t, r, snapshot(), projectStart(t, brief)) {
		t.Error("the resume of a collation's session is not due")
	}
}

func TestRecheckErrors(t *testing.T) {
	t.Run("next step error comes back", func(t *testing.T) {
		bad := &core.Rules{}
		if err := bad.SetPrecondition(func(*core.Snapshot, core.ObjectRef, core.ActionKind) bool { return true }); err != nil {
			t.Fatal(err)
		}
		if err := bad.UnitNext.Add(flow.UnitImplementing, 1, "design-flow#fixture|bad", func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
			return core.Next{Object: o, Row: "not a row"}, true
		}); err != nil {
			t.Fatal(err)
		}
		s := implementing()
		a := start(s, unitObj, core.ActionStartEngineer, "items")
		if _, err := sessions.Recheck(bad, s, a); !errors.Is(err, core.ErrInvalid) {
			t.Fatalf("error = %v, want ErrInvalid", err)
		}
	})
	t.Run("no precondition", func(t *testing.T) {
		s := implementing()
		a := start(s, unitObj, core.ActionStartEngineer, "items")
		if _, err := sessions.Recheck(&core.Rules{}, s, a); !errors.Is(err, core.ErrInvalid) {
			t.Fatalf("error = %v, want ErrInvalid", err)
		}
	})
}
