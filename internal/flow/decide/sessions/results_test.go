package sessions_test

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const nameStart core.TableInput = "启动、恢复和结束会话，其中启动和恢复另有没有名额、沙箱后端连不上和凭证取不到这几种没有启动，以及启动的结果未知"

const (
	rowStart = "design-flow#输入的清单|启动、恢复和结束会话"

	newSession ids.SessionID = "0190a0b2-0000-7000-8000-000000000e21"
	newRun     ids.RunID     = "0190a0b2-0000-7000-8000-000000000e22"
)

var earlier = now.Add(-time.Hour)

func startRef(kind core.ActionKind, o core.ObjectRef) core.ActionRef {
	return core.ActionRef{Kind: kind, Key: "key-1", Object: o}
}

func doneWith(t *testing.T, st core.SessionStarted) core.ActionOutcome {
	t.Helper()
	st.Session, st.Run = newSession, newRun
	raw, err := core.EncodeSessionStarted(st)
	if err != nil {
		t.Fatalf("EncodeSessionStarted: %v", err)
	}
	return core.ActionOutcome{Status: core.StatusDone, Data: raw}
}

func registerStart(t *testing.T, r *core.Rules, s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	t.Helper()
	p, err := r.Register(s, in, core.Route{Table: core.TableOther, Input: nameStart, Object: o})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	return p
}

func result(kind core.ActionKind, o core.ObjectRef, out core.ActionOutcome) core.Input {
	return coretest.ActionResult(project, now, startRef(kind, o), out)
}

func stopNew() []core.Action { return []core.Action{core.StopRunAction(project, newSession, newRun)} }

// withRun returns p with the new run recorded first as the current run of
// the sessions of role on o.
func withRun(p core.Plan, o core.ObjectRef, role port.SessionKind) core.Plan {
	p.Flow = append([]core.FlowWrite{core.RunWrite{Object: o, Role: role, Run: newRun}}, p.Flow...)
	return p
}

// engineerRun is withRun for the engineer sessions of the unit.
func engineerRun(p core.Plan) core.Plan { return withRun(p, unitObj, port.SessionKindEngineer) }

var startKinds = []struct {
	kind core.ActionKind
	obj  core.ObjectRef
}{
	{core.ActionStartEngineer, unitObj},
	{core.ActionStartReview, unitObj},
	{core.ActionStartArchitect, taskObj},
	{core.ActionStartDispatcher, projectObj},
	{core.ActionStartTriage, reportObj},
}

// TestOtherRowsRegistered checks that Register registers the one input of this package
// outside the decision tables, as its own rule.
func TestOtherRowsRegistered(t *testing.T) {
	r := registered(t)
	cells := r.Other.Cells()
	if len(cells) != 1 || cells[0] != nameStart {
		t.Fatalf("other inputs %v, want only %q", cells, nameStart)
	}
	e, _ := r.Other.Lookup(nameStart)
	if e.Where != core.WhereOwn || e.Row != rowStart || e.Rule == nil {
		t.Errorf("entry %+v", e)
	}
}

// TestOtherRowsNothingToRegister checks that the statuses the executor or
// another unit handles leave the plan empty for each start kind and for end-session.
func TestOtherRowsNothingToRegister(t *testing.T) {
	r := registered(t)
	kinds := append([]struct {
		kind core.ActionKind
		obj  core.ObjectRef
	}{{core.ActionEndSession, core.ObjectRef{Kind: core.ObjectSession, ID: string(newSession)}}}, startKinds...)
	for _, k := range kinds {
		for _, st := range []core.ActionStatus{
			core.StatusFailed, core.StatusNoSandboxPlace, core.StatusNotExecuted,
			core.StatusSandboxBackendUnreachable, core.StatusStartUnknown,
		} {
			t.Run(string(k.kind)+"/"+string(st), func(t *testing.T) {
				s := unitIn(flow.UnitImplementing, 0)
				got := registerStart(t, r, s, result(k.kind, k.obj, core.ActionOutcome{Status: st, Detail: "x"}), k.obj)
				samePlan(t, got, core.Plan{Row: rowStart, Verdict: core.VerdictApply})
			})
		}
		if k.kind == core.ActionEndSession {
			t.Run("end-session/done", func(t *testing.T) {
				got := registerStart(t, r, unitIn(flow.UnitImplementing, 0),
					result(k.kind, k.obj, core.ActionOutcome{Status: core.StatusDone}), k.obj)
				samePlan(t, got, core.Plan{Row: rowStart, Verdict: core.VerdictApply})
			})
		}
	}
}

// TestOtherRowsRunNotStarted checks that a run that did not start, which arrives as a run
// input as well, changes nothing.
func TestOtherRowsRunNotStarted(t *testing.T) {
	r := registered(t)
	in := runOutcome(engineerSession, port.Outcome{Kind: port.OutcomeNotStarted, NotStartedReason: port.NotStartedNoCapacity})
	got := registerStart(t, r, unitIn(flow.UnitImplementing, 0), in, unitObj)
	samePlan(t, got, core.Plan{Row: rowStart, Verdict: core.VerdictApply})
}

// TestOtherRowsDefects checks that an input of another shape, an action that starts no
// session, credentials missing and a done start without data are stall plans.
func TestOtherRowsDefects(t *testing.T) {
	r := registered(t)
	s := unitIn(flow.UnitImplementing, 0)
	for name, in := range map[string]core.Input{
		"run that started":        runOutcome(engineerSession, port.Outcome{Kind: port.OutcomeNoResult}),
		"other action":            result(core.ActionCheckSubmission, unitObj, core.ActionOutcome{Status: core.StatusDone}),
		"credentials missing":     result(core.ActionStartArchitect, taskObj, core.ActionOutcome{Status: core.StatusCredentialsMissing}),
		"done start without data": result(core.ActionStartEngineer, unitObj, core.ActionOutcome{Status: core.StatusDone}),
	} {
		t.Run(name, func(t *testing.T) {
			got := registerStart(t, r, s, in, unitObj)
			if got.Verdict != core.VerdictStall || got.Stall == nil || got.Stall.Detail == "" || len(got.Flow) != 0 {
				t.Errorf("plan %+v, want a stall with a detail and no writes", got)
			}
		})
	}
}

// TestOtherRowsRetryLimit checks that a retry limit about an object that is not a unit
// gives the retry-limit stall naming the action.
func TestOtherRowsRetryLimit(t *testing.T) {
	r := registered(t)
	in := result(core.ActionStartArchitect, taskObj, core.ActionOutcome{Status: core.StatusRetryLimit})
	got := registerStart(t, r, unitIn(flow.UnitImplementing, 0), in, taskObj)
	samePlan(t, got, core.Plan{Row: rowStart, Verdict: core.VerdictApply, Flow: []core.FlowWrite{
		core.StallWrite{Kind: flow.StallRetryLimit, Object: taskObj, Detail: string(core.ActionStartArchitect)},
	}})
}

// TestOtherRowsCopyMismatch checks that a failure with cause plan-copy-mismatch writes
// the stall once, and another cause writes none.
func TestOtherRowsCopyMismatch(t *testing.T) {
	r := registered(t)
	mismatch := result(core.ActionStartEngineer, unitObj, core.ActionOutcome{
		Status: core.StatusFailed, Cause: string(flow.StallPlanCopyMismatch), Uncounted: true,
	})
	got := registerStart(t, r, unitIn(flow.UnitImplementing, 0), mismatch, unitObj)
	if len(got.Flow) != 1 {
		t.Fatalf("flow writes %+v, want one stall", got.Flow)
	}
	w, ok := got.Flow[0].(core.StallWrite)
	if !ok || w.Kind != flow.StallPlanCopyMismatch || w.Object != unitObj || w.Cleared || w.Detail == "" {
		t.Errorf("write %+v", got.Flow[0])
	}
	again := unitIn(flow.UnitImplementing, 0, coretest.WithStall(core.StallView{
		Kind: flow.StallPlanCopyMismatch, Object: unitObj, Since: earlier,
	}))
	samePlan(t, registerStart(t, r, again, mismatch, unitObj), core.Plan{Row: rowStart, Verdict: core.VerdictApply})
}

// TestOtherRowsDoneClearsMismatch checks that a done start clears an open plan-copy
// mismatch stall of the object and not one of another object.
func TestOtherRowsDoneClearsMismatch(t *testing.T) {
	r := registered(t)
	done := result(core.ActionStartEngineer, unitObj, doneWith(t, core.SessionStarted{Purpose: core.PurposeEngineerCollate}))
	open := func(o core.ObjectRef) *core.Snapshot {
		return unitIn(flow.UnitImplementing, 0, coretest.WithStall(core.StallView{
			Kind: flow.StallPlanCopyMismatch, Object: o, Since: earlier,
		}))
	}
	samePlan(t, registerStart(t, r, open(unitObj), done, unitObj), engineerRun(core.Plan{
		Row: rowStart, Verdict: core.VerdictApply,
		Flow: []core.FlowWrite{core.StallWrite{Kind: flow.StallPlanCopyMismatch, Object: unitObj, Cleared: true}},
	}))
	samePlan(t, registerStart(t, r, open(taskObj), done, unitObj), engineerRun(core.Plan{Row: rowStart, Verdict: core.VerdictApply}))
}

// TestOtherRowsPlanVersion checks that the plan version is recorded in the engine
// record for an implementation start only, and not again when it is there.
func TestOtherRowsPlanVersion(t *testing.T) {
	r := registered(t)
	withRecord := func(v int) coretest.UnitEdit {
		return func(u *core.UnitView) {
			u.Flow.Engine.HandedPlanVersion = v
			u.Flow.Engine.UrgentBranch = "main"
		}
	}
	for _, c := range []struct {
		name    string
		purpose core.RunPurpose
		version int
		held    int
		want    []core.FlowWrite
	}{
		{"implement", core.PurposeEngineerImplement, 3, 2, []core.FlowWrite{core.EngineRecordWrite{
			Unit: unit, Record: core.EngineRecord{HandedPlanVersion: 3, UrgentBranch: "main"},
		}}},
		{"implement, already recorded", core.PurposeEngineerImplement, 3, 3, nil},
		{"implement, none handed", core.PurposeEngineerImplement, 0, 2, nil},
		{"collate", core.PurposeEngineerCollate, 3, 2, nil},
		{"handle report", core.PurposeEngineerHandleReport, 0, 2, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := unitIn(flow.UnitImplementing, 0, coretest.WithUnit(unit, flow.UnitImplementing, withRecord(c.held)))
			out := doneWith(t, core.SessionStarted{Purpose: c.purpose, PlanVersion: c.version})
			got := registerStart(t, r, s, result(core.ActionStartEngineer, unitObj, out), unitObj)
			samePlan(t, got, engineerRun(core.Plan{Row: rowStart, Verdict: core.VerdictApply, Flow: c.want}))
		})
	}
}

// TestOtherRowsRetakenStart checks that a re-taken start is written to the worktree
// record, taking the commit the handler resolved when the start names none.
func TestOtherRowsRetakenStart(t *testing.T) {
	r := registered(t)
	record := core.WorktreeRecord{Needed: true, ChangesCode: true, Ready: true, StartCommit: "old"}
	s := unitIn(flow.UnitImplementing, 0, coretest.WithUnit(unit, flow.UnitImplementing, func(u *core.UnitView) {
		u.Flow.Worktree = &record
	}))
	for _, c := range []struct {
		name  string
		start core.BranchStart
		want  core.WorktreeRecord
	}{
		{
			"on a submission",
			core.BranchStart{Commit: "abc", Source: task},
			core.WorktreeRecord{Needed: true, ChangesCode: true, Ready: true, StartCommit: "abc", StartUnit: task},
		},
		{"on the target branch", core.BranchStart{}, core.WorktreeRecord{Needed: true, ChangesCode: true, Ready: true, StartCommit: "resolved"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			out := doneWith(t, core.SessionStarted{
				Purpose: core.PurposeEngineerImplement, Start: &c.start, StartCommit: "resolved",
			})
			got := registerStart(t, r, s, result(core.ActionStartEngineer, unitObj, out), unitObj)
			samePlan(t, got, engineerRun(core.Plan{Row: rowStart, Verdict: core.VerdictApply, Flow: []core.FlowWrite{
				core.WorktreeWrite{Unit: unit, Record: c.want},
			}}))
		})
	}
	if record.StartCommit != "old" {
		t.Errorf("snapshot record changed to %+v", record)
	}
}

// TestOtherRowsCarriedUnit checks that the engineer items and deliveries a start carried
// go when still open, and are not written again when they have gone.
func TestOtherRowsCarriedUnit(t *testing.T) {
	r := registered(t)
	item := core.EngineerItem{Kind: flow.EngineerItemIssueList, Since: earlier}
	other := core.EngineerItem{Kind: flow.EngineerItemIssueList, Since: earlier.Add(time.Minute)}
	d := core.Delivery{Kind: core.DeliveryWords, Ref: "ctl-1", Session: engineerSession}
	carried := []core.CarriedItem{
		{Kind: core.CarriedEngineerItem, Engineer: item.Kind, Since: item.Since},
		{Kind: core.CarriedEngineerItem, Engineer: other.Kind, Since: other.Since},
		{Kind: core.CarriedDelivery, Delivery: d.Kind, Ref: d.Ref},
	}
	out := doneWith(t, core.SessionStarted{Purpose: core.PurposeEngineerCollate, Carried: carried})
	in := result(core.ActionStartEngineer, unitObj, out)
	open := unitIn(flow.UnitImplementing, 0, coretest.WithUnit(unit, flow.UnitImplementing, func(u *core.UnitView) {
		u.Flow.ForEngineer = []core.EngineerItem{item}
		u.Flow.Deliveries = []core.Delivery{d}
	}))
	delivered := d
	delivered.Delivered, delivered.DeliveredRun = true, newRun
	samePlan(t, registerStart(t, r, open, in, unitObj), engineerRun(core.Plan{Row: rowStart, Verdict: core.VerdictApply, Flow: []core.FlowWrite{
		core.EngineerItemWrite{Unit: unit, Item: item, Removed: true},
		core.DeliveryWrite{State: delivered, Item: unit},
	}}))
	gone := unitIn(flow.UnitImplementing, 0, coretest.WithUnit(unit, flow.UnitImplementing, func(u *core.UnitView) {
		u.Flow.Deliveries = []core.Delivery{delivered}
	}))
	samePlan(t, registerStart(t, r, gone, in, unitObj), engineerRun(core.Plan{Row: rowStart, Verdict: core.VerdictApply}))
}

// TestOtherRowsCarriedDeliveredRun checks that the questions, answers and
// user's words a done start carried are recorded as delivered to the run the
// start began, on a unit and on a task.
func TestOtherRowsCarriedDeliveredRun(t *testing.T) {
	r := registered(t)
	for _, c := range []struct {
		name    string
		kind    core.ActionKind
		obj     core.ObjectRef
		role    port.SessionKind
		purpose core.RunPurpose
		first   core.DeliveryKind
		in      func(ds []core.Delivery) *core.Snapshot
	}{
		{
			"unit", core.ActionStartEngineer, unitObj, port.SessionKindEngineer, core.PurposeEngineerImplement, core.DeliveryAnswer,
			func(ds []core.Delivery) *core.Snapshot {
				return unitIn(flow.UnitImplementing, 0, coretest.WithUnit(unit, flow.UnitImplementing, func(u *core.UnitView) { u.Flow.Deliveries = ds }))
			},
		},
		{
			"task", core.ActionStartArchitect, taskObj, port.SessionKindArchitect, core.PurposeArchitectWork, core.DeliveryQuestion,
			func(ds []core.Delivery) *core.Snapshot {
				return coretest.NewSnapshot(project, now, coretest.WithTask(task, flow.TaskDecomposing, func(v *core.TaskView) { v.Deliveries = ds }))
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			open := []core.Delivery{{Kind: c.first, Ref: "q-1"}, {Kind: core.DeliveryWords, Ref: "ctl-1"}}
			var carried []core.CarriedItem
			var want []core.FlowWrite
			for _, d := range open {
				carried = append(carried, core.CarriedItem{Kind: core.CarriedDelivery, Delivery: d.Kind, Ref: d.Ref})
				d.Delivered, d.DeliveredRun = true, newRun
				want = append(want, core.DeliveryWrite{State: d, Item: ids.ItemID(c.obj.ID)})
			}
			in := result(c.kind, c.obj, doneWith(t, core.SessionStarted{Purpose: c.purpose, Carried: carried}))
			got := registerStart(t, r, c.in(open), in, c.obj)
			samePlan(t, got, withRun(core.Plan{Row: rowStart, Verdict: core.VerdictApply, Flow: want}, c.obj, c.role))
		})
	}
}

// TestOtherRowsCarriedRunEnded checks that a done start whose run has already
// ended without a valid result leaves the engineer items it carried, as what
// that run was to do remains, while one whose run still runs or ended with a
// valid result takes them.
func TestOtherRowsCarriedRunEnded(t *testing.T) {
	r := registered(t)
	item := core.EngineerItem{Kind: flow.EngineerItemWorkUnfinished, Since: earlier}
	carried := []core.CarriedItem{{Kind: core.CarriedEngineerItem, Engineer: item.Kind, Since: item.Since}}
	in := result(core.ActionStartEngineer, unitObj, doneWith(t, core.SessionStarted{Purpose: core.PurposeEngineerImplement, Carried: carried}))
	taken := engineerRun(core.Plan{Row: rowStart, Verdict: core.VerdictApply, Flow: []core.FlowWrite{core.EngineerItemWrite{Unit: unit, Item: item, Removed: true}}})
	left := engineerRun(core.Plan{Row: rowStart, Verdict: core.VerdictApply})
	endedWith := func(o port.Outcome) func(*core.RunView) {
		return func(v *core.RunView) { v.Ended, v.Outcome = true, &o }
	}
	valid := port.Outcome{Kind: port.OutcomeValidResult, Result: &port.Result{Kind: "engineer.blocked"}}
	for _, c := range []struct {
		name string
		run  func(*core.RunView)
		want core.Plan
	}{
		{"running", func(*core.RunView) {}, taken},
		{"ended without a result", endedWith(port.Outcome{Kind: port.OutcomeNoResult}), left},
		{"lost", endedWith(port.Outcome{Kind: port.OutcomeLost}), left},
		{"stopped without a result", endedWith(port.Outcome{Kind: port.OutcomeStopped}), left},
		{"ended with a valid result", endedWith(valid), taken},
	} {
		s := unitIn(flow.UnitImplementing, 0,
			coretest.WithUnit(unit, flow.UnitImplementing, func(u *core.UnitView) { u.Flow.ForEngineer = []core.EngineerItem{item} }),
			coretest.WithSession(newSession, port.SessionKindEngineer, unitObj), coretest.WithSessionRun(newSession, newRun, c.run))
		t.Run(c.name, func(t *testing.T) { samePlan(t, registerStart(t, r, s, in, unitObj), c.want) })
	}
}

// TestOtherRowsCarriedTask checks that the queue entry an architect start carried is
// recorded as taken by the new run, the mailbox entries go, and a taken entry is left.
func TestOtherRowsCarriedTask(t *testing.T) {
	r := registered(t)
	entry := core.QueueEntry{No: 7, Origin: flow.OriginQuestion, Since: earlier}
	taken := core.QueueEntry{No: 8, Origin: flow.OriginQuestion, Since: earlier, Taken: "0190a0b2-0000-7000-8000-000000000e23"}
	mail := core.MailboxEntry{Kind: flow.MailboxLanded, Units: []ids.ItemID{unit}, Since: earlier}
	carried := []core.CarriedItem{
		{Kind: core.CarriedQueueEntry, No: 7},
		{Kind: core.CarriedQueueEntry, No: 8},
		{Kind: core.CarriedMailboxEntry, Mailbox: mail.Kind, Since: mail.Since},
	}
	out := doneWith(t, core.SessionStarted{Purpose: core.PurposeArchitectWork, Carried: carried})
	s := coretest.NewSnapshot(project, now, coretest.WithTask(task, flow.TaskDecomposing, func(v *core.TaskView) {
		v.Queue = []core.QueueEntry{entry, taken}
		v.Mailbox = []core.MailboxEntry{mail}
	}))
	got := registerStart(t, r, s, result(core.ActionStartArchitect, taskObj, out), taskObj)
	want := entry
	want.Taken = newRun
	samePlan(t, got, withRun(core.Plan{Row: rowStart, Verdict: core.VerdictApply, Flow: []core.FlowWrite{
		core.QueueWrite{Task: task, Entry: want},
		core.MailboxWrite{Task: task, Entry: mail, Removed: true},
	}}, taskObj, port.SessionKindArchitect))
}

// TestOtherRowsCarriedTaskRunProcessed checks that a done architect start
// whose run's outcome, without a valid result, was processed before its
// result, as the task's run record shows, leaves the queue entry it carried
// untaken and the mailbox entry in place for the next run, while one whose
// run still runs, has ended with its outcome not processed yet, or gave a
// valid result processed first takes them.
func TestOtherRowsCarriedTaskRunProcessed(t *testing.T) {
	r := registered(t)
	entry := core.QueueEntry{No: 7, Origin: flow.OriginQuestion, Since: earlier}
	mail := core.MailboxEntry{Kind: flow.MailboxLanded, Units: []ids.ItemID{unit}, Since: earlier}
	carried := []core.CarriedItem{
		{Kind: core.CarriedQueueEntry, No: entry.No},
		{Kind: core.CarriedMailboxEntry, Mailbox: mail.Kind, Since: mail.Since},
	}
	in := result(core.ActionStartArchitect, taskObj, doneWith(t, core.SessionStarted{Purpose: core.PurposeArchitectWork, Carried: carried}))
	handed := entry
	handed.Taken = newRun
	takenLate := core.Plan{Row: rowStart, Verdict: core.VerdictApply, Flow: []core.FlowWrite{
		core.QueueWrite{Task: task, Entry: handed},
		core.MailboxWrite{Task: task, Entry: mail, Removed: true},
	}}
	taken := withRun(takenLate, taskObj, port.SessionKindArchitect)
	left := core.Plan{Row: rowStart, Verdict: core.VerdictApply}
	endedWith := func(o port.Outcome) func(*core.RunView) {
		return func(v *core.RunView) { v.Ended, v.Outcome = true, &o }
	}
	valid := port.Outcome{Kind: port.OutcomeValidResult, Result: &port.Result{Kind: "architect.result"}}
	for _, c := range []struct {
		name      string
		processed bool
		run       func(*core.RunView)
		want      core.Plan
	}{
		{"running", false, func(*core.RunView) {}, taken},
		{"ended, outcome not processed", false, endedWith(port.Outcome{Kind: port.OutcomeNoResult}), taken},
		{"processed without a result", true, endedWith(port.Outcome{Kind: port.OutcomeNoResult}), left},
		{"processed stopped", true, endedWith(port.Outcome{Kind: port.OutcomeStopped}), left},
		{"processed lost", true, endedWith(port.Outcome{Kind: port.OutcomeLost}), left},
		{"processed with a valid result", true, endedWith(valid), takenLate},
	} {
		s := coretest.NewSnapshot(project, now,
			coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) {
				v.Queue, v.Mailbox = []core.QueueEntry{entry}, []core.MailboxEntry{mail}
				if c.processed {
					v.RunRecords = map[port.SessionKind]core.RunRecord{port.SessionKindArchitect: {Processed: newRun}}
				}
			}),
			coretest.WithSession(newSession, port.SessionKindArchitect, taskObj), coretest.WithSessionRun(newSession, newRun, c.run))
		t.Run(c.name, func(t *testing.T) { samePlan(t, registerStart(t, r, s, in, taskObj), c.want) })
	}
}

// TestOtherRowsCarriedDeliveryRunProcessed checks, on a unit, a task and
// the reply-only resume of an ended task, that a done start whose run's
// outcome, without a valid result, was processed before its result, as the
// run record of its role shows, leaves the deliveries it carried undelivered
// for the next run, while one whose run still runs, has ended with its
// outcome not processed yet, or gave a valid result processed first records
// them as delivered to that run.
func TestOtherRowsCarriedDeliveryRunProcessed(t *testing.T) {
	r := registered(t)
	endedWith := func(o port.Outcome) func(*core.RunView) {
		return func(v *core.RunView) { v.Ended, v.Outcome = true, &o }
	}
	type snap func(ds []core.Delivery, recs map[port.SessionKind]core.RunRecord, opts ...coretest.Option) *core.Snapshot
	onTask := func(state flow.TaskState) snap {
		return func(ds []core.Delivery, recs map[port.SessionKind]core.RunRecord, opts ...coretest.Option) *core.Snapshot {
			return coretest.NewSnapshot(project, now, append([]coretest.Option{coretest.WithTask(task, state, func(v *core.TaskView) {
				v.Deliveries, v.RunRecords = ds, recs
			})}, opts...)...)
		}
	}
	for _, o := range []struct {
		name    string
		kind    core.ActionKind
		obj     core.ObjectRef
		role    port.SessionKind
		purpose core.RunPurpose
		first   core.DeliveryKind
		result  string
		in      snap
	}{
		{
			"unit", core.ActionStartEngineer, unitObj, port.SessionKindEngineer, core.PurposeEngineerImplement, core.DeliveryAnswer, "engineer.blocked",
			func(ds []core.Delivery, recs map[port.SessionKind]core.RunRecord, opts ...coretest.Option) *core.Snapshot {
				return unitIn(flow.UnitImplementing, 0, append([]coretest.Option{coretest.WithUnit(unit, flow.UnitImplementing, func(u *core.UnitView) {
					u.Flow.Deliveries, u.Flow.RunRecords = ds, recs
				})}, opts...)...)
			},
		},
		{
			"task", core.ActionStartArchitect, taskObj, port.SessionKindArchitect, core.PurposeArchitectWork, core.DeliveryAnswer, "architect.result",
			onTask(flow.TaskAwaitingUnits),
		},
		{
			"ended task", core.ActionStartArchitect, taskObj, port.SessionKindArchitect, core.PurposeArchitectReplyOnly, core.DeliveryQuestion, "architect.reply_only",
			onTask(flow.TaskEnded),
		},
	} {
		open := []core.Delivery{{Kind: o.first, Ref: "q-1"}, {Kind: core.DeliveryWords, Ref: "ctl-1"}}
		var carried []core.CarriedItem
		var handed []core.FlowWrite
		for _, d := range open {
			carried = append(carried, core.CarriedItem{Kind: core.CarriedDelivery, Delivery: d.Kind, Ref: d.Ref})
			d.Delivered, d.DeliveredRun = true, newRun
			handed = append(handed, core.DeliveryWrite{State: d, Item: ids.ItemID(o.obj.ID)})
		}
		in := result(o.kind, o.obj, doneWith(t, core.SessionStarted{Purpose: o.purpose, Carried: carried}))
		late := core.Plan{Row: rowStart, Verdict: core.VerdictApply, Flow: handed}
		left := core.Plan{Row: rowStart, Verdict: core.VerdictApply}
		valid := port.Outcome{Kind: port.OutcomeValidResult, Result: &port.Result{Kind: o.result}}
		for _, c := range []struct {
			name      string
			processed bool
			run       func(*core.RunView)
			want      core.Plan
		}{
			{"running", false, func(*core.RunView) {}, withRun(late, o.obj, o.role)},
			{"ended, outcome not processed", false, endedWith(port.Outcome{Kind: port.OutcomeNoResult}), withRun(late, o.obj, o.role)},
			{"processed without a result", true, endedWith(port.Outcome{Kind: port.OutcomeNoResult}), left},
			{"processed stopped", true, endedWith(port.Outcome{Kind: port.OutcomeStopped}), left},
			{"processed lost", true, endedWith(port.Outcome{Kind: port.OutcomeLost}), left},
			{"processed with a valid result", true, endedWith(valid), late},
		} {
			var recs map[port.SessionKind]core.RunRecord
			if c.processed {
				recs = map[port.SessionKind]core.RunRecord{o.role: {Processed: newRun}}
			}
			s := o.in(open, recs, coretest.WithSession(newSession, o.role, o.obj), coretest.WithSessionRun(newSession, newRun, c.run))
			t.Run(o.name+"/"+c.name, func(t *testing.T) { samePlan(t, registerStart(t, r, s, in, o.obj), c.want) })
		}
	}
}

// dispatcherQueue returns the snapshot of the project whose dispatcher queue
// holds entries and whose last dispatcher run processed is processed.
func dispatcherQueue(processed ids.RunID, entries ...core.DispatcherEntry) *core.Snapshot {
	return coretest.NewSnapshot(project, now, coretest.WithProjectView(func(p *core.ProjectView) {
		p.DispatcherQueue, p.ProcessedDispatcherRun = entries, processed
	}))
}

// dispatcherStart returns the done result of a dispatcher start that
// carried c.
func dispatcherStart(t *testing.T, c core.CarriedItem) core.Input {
	t.Helper()
	c.Kind = core.CarriedDispatcherEntry
	out := doneWith(t, core.SessionStarted{Purpose: core.PurposeDispatcherCollate, Carried: []core.CarriedItem{c}})
	return result(core.ActionStartDispatcher, projectObj, out)
}

// TestOtherRowsCarriedDispatcher checks that the dispatcher entry a start
// carried, by its number or, for a new collation entry, by "batches/" and
// its batches, is given the new session while it is in progress and names
// none, and is left once it has a session or is no longer in progress.
func TestOtherRowsCarriedDispatcher(t *testing.T) {
	r := registered(t)
	entry := core.DispatcherEntry{No: 4, Kind: flow.DispatcherCollation, Batches: []int64{2, 3}, Since: earlier, Running: true}
	given, waiting, other := entry, entry, entry
	given.Session, waiting.Running = newSession, false
	other.No, other.Batches = 5, []int64{2}
	for _, c := range []struct {
		name    string
		carried core.CarriedItem
		queue   []core.DispatcherEntry
		want    []core.FlowWrite
	}{
		{"by number", core.CarriedItem{No: 4}, []core.DispatcherEntry{other, entry}, []core.FlowWrite{core.DispatcherWrite{Entry: given}}},
		{"by batches", core.CarriedItem{Ref: "batches/2,3"}, []core.DispatcherEntry{other, entry}, []core.FlowWrite{core.DispatcherWrite{Entry: given}}},
		{"other batches", core.CarriedItem{Ref: "batches/3"}, []core.DispatcherEntry{other, entry}, nil},
		{"has a session", core.CarriedItem{No: 4}, []core.DispatcherEntry{given}, nil},
		{"no longer in progress", core.CarriedItem{No: 4}, []core.DispatcherEntry{waiting}, nil},
		{"settled", core.CarriedItem{Ref: "batches/2,3"}, nil, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			want := core.Plan{Row: rowStart, Verdict: core.VerdictApply, Flow: append([]core.FlowWrite{core.DispatcherRunWrite{Run: newRun}}, c.want...)}
			samePlan(t, registerStart(t, r, dispatcherQueue("", c.queue...), dispatcherStart(t, c.carried), projectObj), want)
		})
	}
}

// TestOtherRowsDispatcherRun checks that a done start or resume of a
// dispatcher session records its run as the project's dispatcher run unless
// that run is the last one whose outcome was processed, the outcome having
// come first, and that a dispatcher run that did not start is recorded as
// processed.
func TestOtherRowsDispatcherRun(t *testing.T) {
	r := registered(t)
	resumed := core.DispatcherEntry{No: 4, Kind: flow.DispatcherCollation, Batches: []int64{2}, Since: earlier, Running: true, Session: newSession}
	run := []core.FlowWrite{core.DispatcherRunWrite{Run: newRun}}
	for _, c := range []struct {
		name      string
		processed ids.RunID
		want      []core.FlowWrite
	}{
		{"resume", "", run},
		{"after another run's outcome", endedRun, run},
		{"after its own outcome", newRun, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := registerStart(t, r, dispatcherQueue(c.processed, resumed), dispatcherStart(t, core.CarriedItem{No: 4}), projectObj)
			samePlan(t, got, core.Plan{Row: rowStart, Verdict: core.VerdictApply, Flow: c.want})
		})
	}
	t.Run("not started", func(t *testing.T) {
		in := runOutcome(newSession, port.Outcome{Kind: port.OutcomeNotStarted, NotStartedReason: port.NotStartedNoCapacity})
		samePlan(t, registerStart(t, r, dispatcherQueue("", resumed), in, projectObj), core.Plan{
			Row: rowStart, Verdict: core.VerdictApply, Flow: []core.FlowWrite{core.DispatcherRunWrite{Run: endedRun, Processed: true}},
		})
	})
}

// TestOtherRowsStopAfterStart checks that a done start gets a stop-run for the new run
// when the object should stop, for each reason of core.RunShouldStop that a fixture
// reaches, and none for a stop of dispatch or when nothing stops it.
func TestOtherRowsStopAfterStart(t *testing.T) {
	r := registered(t)
	out := doneWith(t, core.SessionStarted{Purpose: core.PurposeEngineerCollate})
	in := result(core.ActionStartEngineer, unitObj, out)
	paused := coretest.WithProjectView(func(p *core.ProjectView) { p.PausedSince = &earlier })
	dispatchStop := coretest.WithProjectView(func(p *core.ProjectView) {
		p.DispatchStops = []core.DispatchStop{{Reason: flow.DispatchStopSandboxBackend, Since: earlier}}
	})
	for _, c := range []struct {
		name  string
		state flow.UnitState
		opt   coretest.Option
		stop  bool
	}{
		{"project paused", flow.UnitImplementing, paused, true},
		{"unit ended", flow.UnitEnded, coretest.WithProjectView(func(*core.ProjectView) {}), true},
		{"task paused by the user", flow.UnitImplementing, coretest.WithTask(task, flow.TaskAwaitingUnits,
			func(v *core.TaskView) { v.Ledger.Holds = userPause() }), true},
		{"dispatch stop only", flow.UnitImplementing, dispatchStop, false},
		{"nothing", flow.UnitImplementing, coretest.WithProjectView(func(*core.ProjectView) {}), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := unitIn(c.state, 0, c.opt, coretest.WithUnit(unit, c.state, coretest.OfTask(task)))
			want := engineerRun(core.Plan{Row: rowStart, Verdict: core.VerdictApply})
			if c.stop {
				want.Actions = stopNew()
			}
			samePlan(t, registerStart(t, r, s, in, unitObj), want)
		})
	}
}

// TestOtherRowsNoStopForEndedRun checks that a done start whose object
// should stop gets no stop-run for a run that no longer runs: its outcome was
// processed before the start's result, as the engine's run record of the
// role or the project's dispatcher run shows, or the run has ended. A run
// that still runs gets one.
func TestOtherRowsNoStopForEndedRun(t *testing.T) {
	r := registered(t)
	paused := coretest.WithProjectView(func(p *core.ProjectView) { p.PausedSince = &earlier })
	processed := func(role port.SessionKind) map[port.SessionKind]core.RunRecord {
		return map[port.SessionKind]core.RunRecord{role: {Processed: newRun}}
	}
	unitWith := func(state flow.UnitState, role port.SessionKind) coretest.Option {
		return coretest.WithUnit(unit, state, coretest.OfTask(task), func(u *core.UnitView) { u.Flow.RunRecords = processed(role) })
	}
	run := func(edits ...func(*core.RunView)) []coretest.Option {
		return []coretest.Option{
			coretest.WithSession(newSession, port.SessionKindEngineer, unitObj), coretest.WithSessionRun(newSession, newRun, edits...),
		}
	}
	apply := core.Plan{Row: rowStart, Verdict: core.VerdictApply}
	stopped := engineerRun(apply)
	stopped.Actions = stopNew()
	for _, c := range []struct {
		name    string
		kind    core.ActionKind
		purpose core.RunPurpose
		obj     core.ObjectRef
		s       *core.Snapshot
		want    core.Plan
	}{
		{
			"engineer outcome processed, unit ended", core.ActionStartEngineer, core.PurposeEngineerImplement, unitObj,
			unitIn(flow.UnitEnded, 0, unitWith(flow.UnitEnded, port.SessionKindEngineer)), apply,
		},
		{
			"review outcome processed, project paused", core.ActionStartReview, core.PurposeReview, unitObj,
			unitIn(flow.UnitInReview, 0, paused, unitWith(flow.UnitInReview, port.SessionKindReviewer)), apply,
		},
		{
			"architect outcome processed, task paused", core.ActionStartArchitect, core.PurposeArchitectWork, taskObj,
			coretest.NewSnapshot(project, now, coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) {
				v.Ledger.Holds, v.RunRecords = userPause(), processed(port.SessionKindArchitect)
			})), apply,
		},
		{
			"dispatcher outcome processed, project paused", core.ActionStartDispatcher, core.PurposeDispatcherInvestigate, projectObj,
			coretest.NewSnapshot(project, now, coretest.WithProjectView(func(p *core.ProjectView) {
				p.PausedSince, p.ProcessedDispatcherRun = &earlier, newRun
			})), apply,
		},
		{
			"engineer run ended, project paused", core.ActionStartEngineer, core.PurposeEngineerImplement, unitObj,
			unitIn(flow.UnitImplementing, 0, append(run(func(v *core.RunView) { v.Ended = true }), paused)...), engineerRun(apply),
		},
		{
			"engineer run running, project paused", core.ActionStartEngineer, core.PurposeEngineerImplement, unitObj,
			unitIn(flow.UnitImplementing, 0, append(run(), paused)...), stopped,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			in := result(c.kind, c.obj, doneWith(t, core.SessionStarted{Purpose: c.purpose}))
			samePlan(t, registerStart(t, r, c.s, in, c.obj), c.want)
		})
	}
}

func userPause() []port.Hold {
	return []port.Hold{{Reason: string(flow.HoldUserPause)}}
}

// TestOtherRowsStopKeepsKey checks that the stop action of the new run is valid and
// equal on a repeat, so a second result keeps one record.
func TestOtherRowsStopKeepsKey(t *testing.T) {
	r := registered(t)
	out := doneWith(t, core.SessionStarted{Purpose: core.PurposeEngineerCollate})
	in := result(core.ActionStartEngineer, unitObj, out)
	s := unitIn(flow.UnitImplementing, 0, coretest.WithProjectView(func(p *core.ProjectView) { p.PausedSince = &earlier }))
	a, b := registerStart(t, r, s, in, unitObj), registerStart(t, r, s, in, unitObj)
	if !reflect.DeepEqual(a.Actions, b.Actions) || len(a.Actions) != 1 {
		t.Fatalf("actions %+v and %+v", a.Actions, b.Actions)
	}
	if err := a.Actions[0].Validate(); err != nil {
		t.Errorf("Validate: %v", err)
	}
	var p core.StopRunPayload
	if err := json.Unmarshal(a.Actions[0].Payload, &p); err != nil || p.Run != newRun {
		t.Errorf("payload %s names run %q, want %s", a.Actions[0].Payload, p.Run, newRun)
	}
}

// TestOtherRowsEveryStartKind checks that each start kind gets its done result handled:
// the new run is stopped when the project is paused, and a dispatcher's is
// recorded as the project's dispatcher run.
func TestOtherRowsEveryStartKind(t *testing.T) {
	r := registered(t)
	purposes := map[core.ActionKind]core.RunPurpose{
		core.ActionStartEngineer: core.PurposeEngineerImplement, core.ActionStartReview: core.PurposeReview,
		core.ActionStartArchitect: core.PurposeArchitectWork, core.ActionStartDispatcher: core.PurposeDispatcherInvestigate,
		core.ActionStartTriage: core.PurposeTriage,
	}
	for _, k := range startKinds {
		t.Run(string(k.kind), func(t *testing.T) {
			s := coretest.NewSnapshot(project, now, coretest.WithProjectView(func(p *core.ProjectView) { p.PausedSince = &earlier }))
			out := doneWith(t, core.SessionStarted{Purpose: purposes[k.kind]})
			got := registerStart(t, r, s, result(k.kind, k.obj, out), k.obj)
			want := core.Plan{Row: rowStart, Verdict: core.VerdictApply, Actions: stopNew()}
			if k.kind == core.ActionStartDispatcher {
				want.Flow = []core.FlowWrite{core.DispatcherRunWrite{Run: newRun}}
			}
			samePlan(t, got, want)
		})
	}
}

// TestOtherRowsRunRecord checks that a done start of a unit's engineer or
// review session, a task's architect or a report's triage session records
// the new run as the current run of that role's sessions on the object, that
// a dispatcher start records it as the project's dispatcher run instead
// (TestOtherRowsDispatcherRun), and that a start whose run's outcome was
// processed before its result records none.
func TestOtherRowsRunRecord(t *testing.T) {
	r := registered(t)
	held := func(opts ...coretest.Option) *core.Snapshot {
		return coretest.NewSnapshot(project, now, append([]coretest.Option{
			coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task)), coretest.WithTask(task, flow.TaskAwaitingUnits),
			coretest.WithReport(report, flow.ReportTriaging),
		}, opts...)...)
	}
	for _, c := range []struct {
		kind    core.ActionKind
		purpose core.RunPurpose
		obj     core.ObjectRef
		role    port.SessionKind
	}{
		{core.ActionStartEngineer, core.PurposeEngineerImplement, unitObj, port.SessionKindEngineer},
		{core.ActionStartReview, core.PurposeReview, unitObj, port.SessionKindReviewer},
		{core.ActionStartArchitect, core.PurposeArchitectWork, taskObj, port.SessionKindArchitect},
		{core.ActionStartTriage, core.PurposeTriage, reportObj, port.SessionKindTriager},
		{core.ActionStartDispatcher, core.PurposeDispatcherInvestigate, projectObj, ""},
	} {
		t.Run(string(c.kind), func(t *testing.T) {
			in := result(c.kind, c.obj, doneWith(t, core.SessionStarted{Purpose: c.purpose}))
			want := core.Plan{Row: rowStart, Verdict: core.VerdictApply}
			if c.role != "" {
				want = withRun(want, c.obj, c.role)
			} else {
				want.Flow = []core.FlowWrite{core.DispatcherRunWrite{Run: newRun}}
			}
			samePlan(t, registerStart(t, r, held(), in, c.obj), want)
		})
	}
	processed := held(coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task), func(u *core.UnitView) {
		u.Flow.RunRecords = map[port.SessionKind]core.RunRecord{port.SessionKindEngineer: {Processed: newRun}}
	}))
	in := result(core.ActionStartEngineer, unitObj, doneWith(t, core.SessionStarted{Purpose: core.PurposeEngineerImplement}))
	samePlan(t, registerStart(t, r, processed, in, unitObj), core.Plan{Row: rowStart, Verdict: core.VerdictApply})
}

// stopsTried returns the option of the dispatch stops for the sandbox
// backend and for an expired login whose latest retry dispatched trial.
func stopsTried(trial core.ObjectRef) coretest.Option {
	retry := now.Add(time.Minute)
	return coretest.WithProjectView(func(p *core.ProjectView) {
		p.DispatchStops = []core.DispatchStop{
			{Reason: flow.DispatchStopSandboxBackend, Since: earlier, RetryAt: &retry, Trial: &trial, TrialAt: &earlier},
			{Reason: flow.DispatchStopLoginExpired, Since: earlier, RetryAt: &retry, Trial: &trial, TrialAt: &earlier},
		}
	})
}

// lifted returns the reasons of the dispatch stops ws ends.
func lifted(ws []core.FlowWrite) []flow.DispatchStopReason {
	var out []flow.DispatchStopReason
	for _, w := range ws {
		if d, ok := w.(core.DispatchStopWrite); ok && d.End != nil {
			out = append(out, d.Stop.Reason)
		}
	}
	return out
}

// TestOtherRowsStartTrial checks that a done start of the object a retry
// dispatched lifts the stop for the sandbox backend, which a start that
// happened shows reachable, and leaves the stop for an expired login to the
// run's end (dispatch.Succeeded with started true); a done start of another
// object lifts nothing.
func TestOtherRowsStartTrial(t *testing.T) {
	r := registered(t)
	in := result(core.ActionStartEngineer, unitObj, doneWith(t, core.SessionStarted{Purpose: core.PurposeEngineerImplement}))
	s := unitIn(flow.UnitImplementing, 0, stopsTried(unitObj))
	got := registerStart(t, r, s, in, unitObj)
	if reasons := lifted(got.Flow); !reflect.DeepEqual(reasons, []flow.DispatchStopReason{flow.DispatchStopSandboxBackend}) {
		t.Errorf("stops lifted %v, want only the sandbox backend's", reasons)
	}
	samePlan(t, got, engineerRun(core.Plan{Row: rowStart, Verdict: core.VerdictApply, Flow: dispatch.Succeeded(s, unitObj, true)}))

	other := unitIn(flow.UnitImplementing, 0, stopsTried(taskObj))
	samePlan(t, registerStart(t, r, other, in, unitObj), engineerRun(core.Plan{Row: rowStart, Verdict: core.VerdictApply}))
}

// TestOtherRowsWithheldCredentials checks that the credentials a done start
// of an engineer withheld are marked in the unit's engine record for the
// current plan version, in one write with the plan version a start of
// implementation handed, and that names not yet marked for that version put
// an entry into the architect's mailbox while names marked already do not.
func TestOtherRowsWithheldCredentials(t *testing.T) {
	r := registered(t)
	entry := core.MailboxWrite{Task: task, Entry: core.MailboxEntry{
		Kind: flow.MailboxWithheldCredential, Units: []ids.ItemID{unit}, Since: now,
	}}
	marked := func(version int, names ...string) core.WithheldCredentials {
		return core.WithheldCredentials{Version: version, Names: names}
	}
	for _, c := range []struct {
		name    string
		purpose core.RunPurpose
		before  core.WithheldCredentials
		want    []core.FlowWrite
	}{
		{"names new with implementation", core.PurposeEngineerImplement, core.WithheldCredentials{}, []core.FlowWrite{
			core.EngineRecordWrite{Unit: unit, Record: core.EngineRecord{HandedPlanVersion: 2, Withheld: marked(2, "A", "B")}}, entry,
		}},
		{"names marked already", core.PurposeEngineerCollate, marked(2, "A", "B"), nil},
		{"one name more", core.PurposeEngineerCollate, marked(2, "A"), []core.FlowWrite{
			core.EngineRecordWrite{Unit: unit, Record: core.EngineRecord{HandedPlanVersion: 1, Withheld: marked(2, "A", "B")}}, entry,
		}},
		{"names of an earlier version", core.PurposeEngineerReplyOnly, marked(1, "A", "B"), []core.FlowWrite{
			core.EngineRecordWrite{Unit: unit, Record: core.EngineRecord{HandedPlanVersion: 1, Withheld: marked(2, "A", "B")}}, entry,
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := unitIn(flow.UnitImplementing, 0, coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task), func(u *core.UnitView) {
				u.Ledger.Current = 2
				u.Ledger.Versions = []port.PlanVersion{{Version: 2, State: port.PlanVersionStateCurrent}}
				u.Flow.Engine = core.EngineRecord{HandedPlanVersion: 1, Withheld: c.before}
			}))
			out := doneWith(t, core.SessionStarted{Purpose: c.purpose, PlanVersion: 2, Withheld: []string{"A", "B"}})
			got := registerStart(t, r, s, result(core.ActionStartEngineer, unitObj, out), unitObj)
			samePlan(t, got, engineerRun(core.Plan{Row: rowStart, Verdict: core.VerdictApply, Flow: c.want}))
		})
	}
}
