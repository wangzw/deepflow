package decidetest_test

import (
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/decide/decidetest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// TestResolverReads checks each read of the resolver against a snapshot and
// recorded actions that hold what the router reads from the store and the
// ports: Items leaves out the items they do not know, as the ledger does,
// and any other lookup they cannot answer is an error naming what it looked
// for.
func TestResolverReads(t *testing.T) {
	const (
		work      ids.ItemID    = "0190a0b2-0000-7000-8000-0000000000c4"
		fromRep   ids.ItemID    = "0190a0b2-0000-7000-8000-0000000000c5"
		closing   ids.ItemID    = "0190a0b2-0000-7000-8000-0000000000c6"
		closed    ids.ItemID    = "0190a0b2-0000-7000-8000-0000000000c7"
		pending   ids.PendingID = "0190a0b2-0000-7000-8000-0000000000e1"
		architect ids.SessionID = "0190a0b2-0000-7000-8000-0000000000d3"
		archRun   ids.RunID     = "0190a0b2-0000-7000-8000-0000000000d4"
		dispatch  ids.SessionID = "0190a0b2-0000-7000-8000-0000000000d5"
		missing                 = "0190a0b2-0000-7000-8000-0000000000ff"
	)
	issue := port.IssueRef{Ref: "issue-unit"}
	pend := port.PendingValue{ID: pending, Subject: port.PendingSubject{Item: unit}, Raiser: engineerRun, RaisedAt: t0}
	s := coretest.NewSnapshot(project, t0,
		coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) {
			v.Queue = []core.QueueEntry{{No: 5, Units: []ids.ItemID{unit}, Since: t0, Taken: archRun}}
		}),
		coretest.WithTask(fromRep, flow.TaskDecomposing, func(v *core.TaskView) { v.Ledger.Origin = port.Origin{Report: report} }),
		coretest.WithUnit(unit, flow.UnitOnTrain, coretest.OfTask(task), coretest.Advancing(core.ActionHandOver), func(u *core.UnitView) {
			u.Ledger.OpenWorkItems, u.Ledger.Issue, u.Ledger.Pendings = []ids.ItemID{work}, &issue, []port.PendingValue{pend}
			u.Flow.Train.Answered = []core.TrainReport{{No: 2}}
			u.Flow.Train.Open = &core.TrainReport{No: 3}
		}),
		coretest.WithUnit(closing, flow.UnitEnded, func(u *core.UnitView) { u.Flow.Worktree = &core.WorktreeRecord{} }),
		coretest.WithUnit(closed, flow.UnitEnded),
		coretest.WithReport(report, flow.ReportExistingItem, func(r *core.ReportView) {
			r.Conclusion, r.Tasks = &kinds.TriagerExisting{Item: unit}, []ids.ItemID{fromRep}
		}),
		coretest.WithSession(engineer, port.SessionKindEngineer, unitRef), coretest.WithSessionRun(engineer, engineerRun),
		coretest.WithSession(architect, port.SessionKindArchitect, taskRef), coretest.WithSessionRun(architect, archRun),
		coretest.WithSession(dispatch, port.SessionKindDispatcher, projectRef),
		coretest.WithFault("main", core.FaultRepairing),
		coretest.WithProjectView(func(p *core.ProjectView) {
			p.Faults["main"] = core.FaultRecord{Step: core.FaultRepairing, Task: task, RepairUnits: []ids.ItemID{unit}}
			p.Batches = []core.Batch{{No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{{Unit: unit, Version: 1}}}}
			p.DispatcherQueue = []core.DispatcherEntry{
				{No: 1, Kind: flow.DispatcherCollation, Batches: []int64{1}, Session: dispatch},
				{No: 2, Kind: flow.DispatcherFaultInvestigation, Branch: "main", Session: dispatch},
			}
		}),
	)
	stop := core.StopRunAction(project, architect, archRun)
	v := decidetest.Resolver(s, []modelcheck.ActionRecord{{Action: stop, Phase: modelcheck.PhaseFinished, Status: core.StatusDone}})
	two := func(a, b any) any { return []any{a, b} }
	owner := func(item ids.ItemID) port.Owner { return port.Owner{Project: project, Item: item} }
	info := func(id ids.ItemID, kind port.ItemKind, parent, tk, u ids.ItemID, st port.Status) port.ItemInfo {
		return port.ItemInfo{ID: id, Kind: kind, Project: project, Parent: parent, Task: tk, Unit: u, Status: st}
	}
	reads := []struct {
		name string
		read func() (any, error)
		want any
	}{
		{"Items", func() (any, error) { return v.Items([]ids.ItemID{unit, missing, work, task}) }, []port.ItemInfo{
			info(unit, port.ItemKindUnit, "", task, unit, port.StatusStarted), info(work, port.ItemKindWorkItem, unit, task, unit, port.StatusStarted),
			info(task, port.ItemKindTask, "", task, "", port.StatusRegistered),
		}},
		{"Origin", func() (any, error) { return v.Origin(task) }, port.Origin{Requirement: coretest.Requirement}},
		{"OriginTasks", func() (any, error) {
			a, err := v.OriginTasks(port.Origin{Report: report})
			b, err2 := v.OriginTasks(port.Origin{Requirement: coretest.Requirement})
			return two(a, b), firstErr(err, err2)
		}, two([]ids.ItemID{fromRep}, []ids.ItemID{task})},
		{"Pending", func() (any, error) { return v.Pending(pending) }, pend},
		{"Session", func() (any, error) { k, o, err := v.Session(engineer); return two(k, o), err }, two(port.SessionKindEngineer, owner(unit))},
		{"Run", func() (any, error) {
			id, k, o, err := v.Run(archRun)
			return []any{id, k, o}, err
		}, []any{architect, port.SessionKindArchitect, owner(task)}},
		{"Action", func() (any, error) {
			a, err := v.Action(ids.IdempotencyKey("advancing-" + string(unit)))
			b, err2 := v.Action(stop.Key)
			return two(a, b), firstErr(err, err2)
		}, two(unitRef, stop.Object)},
		{"Issue", func() (any, error) {
			a, ok, err := v.Issue(issue)
			b, other, err2 := v.Issue(port.IssueRef{Ref: "issue-other"})
			return []any{a, ok, b, other}, firstErr(err, err2)
		}, []any{unit, true, ids.ItemID(""), false}},
		{"ReportTask", func() (any, error) { return v.ReportTask(report) }, coretest.OtherTask},
		{"Collating", func() (any, error) {
			a, err := v.Collating(unit)
			b, err2 := v.Collating(closing)
			return two(a, b), firstErr(err, err2)
		}, two(true, false)},
		{"Objects", func() (any, error) { u, tk, err := v.Objects(); return two(u, tk), err }, two([]ids.ItemID{unit, closing}, []ids.ItemID{task, fromRep})},
		{"Reports", func() (any, error) { return v.Reports() }, []core.ReportRef{{ID: report, Progress: flow.ReportExistingItem, Item: unit}}},
		{"Faults", func() (any, error) { return v.Faults() }, []core.FaultRef{{Branch: "main", Task: task, RepairUnits: []ids.ItemID{unit}}}},
		{"Matter", func() (any, error) {
			a, err := v.Matter(task, archRun)
			b, err2 := v.Matter(task, engineerRun)
			return two(a, b), firstErr(err, err2)
		}, two([]ids.ItemID{unit}, []ids.ItemID(nil))},
		{"TrainReport", func() (any, error) {
			a, err := v.TrainReport(3)
			b, err2 := v.TrainReport(2)
			return two(a, b), firstErr(err, err2)
		}, two(unit, unit)},
		{"Investigation", func() (any, error) { return v.Investigation(dispatch) }, "main"},
	}
	for _, r := range reads {
		got, err := r.read()
		if err != nil {
			t.Errorf("%s: %v", r.name, err)
			continue
		}
		equal(t, r.name, got, r.want)
	}

	lookups := map[string]func() error{
		"Origin":        func() error { _, err := v.Origin(missing); return err },
		"OriginTasks":   func() error { _, err := v.OriginTasks(port.Origin{Report: missing}); return err },
		"Pending":       func() error { _, err := v.Pending(missing); return err },
		"Session":       func() error { _, _, err := v.Session(missing); return err },
		"Run":           func() error { _, _, _, err := v.Run(missing); return err },
		"Action":        func() error { _, err := v.Action(missing); return err },
		"ReportTask":    func() error { _, err := v.ReportTask(missing); return err },
		"Matter":        func() error { _, err := v.Matter(missing, archRun); return err },
		"TrainReport":   func() error { _, err := v.TrainReport(9); return err },
		"Investigation": func() error { _, err := v.Investigation(engineer); return err },
	}
	for name, lookup := range lookups {
		want := missing
		switch name {
		case "TrainReport":
			want = "9"
		case "Investigation":
			want = string(engineer)
		}
		if err := lookup(); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s of what the snapshot lacks: %v, want an error naming %s", name, err, want)
		}
	}
}

// TestResolverObjectsRecordedTasks checks that Objects gives the ended tasks
// whose engine record remains, as the router gives the tasks with a task
// record, and leaves out the ended ones without.
func TestResolverObjectsRecordedTasks(t *testing.T) {
	const (
		closing ids.ItemID = "0190a0b2-0000-7000-8000-0000000000c8"
		closed  ids.ItemID = "0190a0b2-0000-7000-8000-0000000000c9"
	)
	s := coretest.NewSnapshot(project, t0,
		coretest.WithTask(task, flow.TaskDecomposing),
		coretest.WithTask(closing, flow.TaskEnded, func(v *core.TaskView) { v.Recorded = true }),
		coretest.WithTask(closed, flow.TaskEnded),
	)
	units, tasks, err := decidetest.Resolver(s, nil).Objects()
	must(t, err)
	equal(t, "units and tasks", []any{units, tasks}, []any{[]ids.ItemID(nil), []ids.ItemID{task, closing}})
}

// TestResolverRecordedAction checks that routing the user's retry of an
// action reads the object of any action the world recorded, as the router
// reads it from flow's store: here one that finished at the retry limit,
// which the snapshot no longer shows as advancing.
func TestResolverRecordedAction(t *testing.T) {
	w := newWorld(t, coretest.WithUnit(unit, flow.UnitImplementing))
	a := core.Action{Kind: core.ActionStartEngineer, Project: project, Object: unitRef, Key: "start-engineer/limit"}
	w.Actions = append(w.Actions, modelcheck.ActionRecord{Action: a, Phase: modelcheck.PhaseFinished, Status: core.StatusRetryLimit})
	in := coretest.Control(project, t0, "retry/limit", flow.Retry{Target: flow.RetryTarget{Action: a.Key}})
	w.Pending = append(w.Pending, in)
	m := &modelcheck.Model{Actions: decidetest.SessionStarts(), Stages: decidetest.Stages(gateRules(t), nil)}
	var routes []core.Route
	must(t, m.Moves(w, func(mv modelcheck.Move) {
		if mv.Step != nil && mv.Step.Input.Identity == in.Identity {
			routes = mv.Step.Routes
		}
	}))
	equal(t, "routes of the retry", routes, []core.Route{{Table: core.TableUnits, Input: rowStop, Object: unitRef}})
}

func firstErr(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
