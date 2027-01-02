package records_test

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

func triager(id ids.RunID, session ids.SessionID, p ids.ProjectID, report ids.ReportID) port.RunInfo {
	return port.RunInfo{ID: id, Session: session, Kind: port.SessionKindTriager, Owner: port.Owner{Project: p, Report: report}, StartedAt: at(10)}
}

func taskInfo(id ids.ItemID, status port.Status) port.ItemInfo {
	return port.ItemInfo{ID: id, Kind: port.ItemKindTask, Project: project, Task: id, Status: status}
}

func constraint(kind port.ConstraintKind, waiting, counterpart ids.ItemID, of port.ItemKind) port.DependencyValue {
	return port.DependencyValue{Dependency: port.Dependency{Kind: kind, Waiting: waiting, Counterpart: counterpart}, CounterpartKind: of}
}

// TestLoadReports checks that a load holds each report of its scope as the
// writer stores it, with every task registered for it, ended ones included,
// each held by the load, the run records of its triage sessions and the run
// state they give, its unfinished advancing action, and no other report.
func TestLoadReports(t *testing.T) {
	r := open(t)
	accepted := core.ReportView{
		ID: "report-a", FromProject: otherProject, FromTask: "task-o", Follows: "report-0", Content: "add an option",
		Known: []ids.ItemID{"unit-k"}, Basis: []ids.DecisionID{"decision-a", "decision-b"},
		Conclusion: &kinds.TriagerAccept{
			Envelope: kinds.Envelope{Kind: kinds.KindTriagerAccept}, Scope: "an option", DoneCriteria: "it works",
			TargetBranch: "main", Grant: "grant-a",
		},
		UserAnswer: &flow.AnswerPending{Pending: "pending-a", Choice: "agree"}, Progress: flow.ReportAccepted, Completions: 1,
	}
	triaging := core.ReportView{ID: "report-b", FromProject: otherProject, FromTask: "task-o", Content: "fix", Progress: flow.ReportTriaging}
	other := core.ReportView{ID: "report-c", FromProject: otherProject, FromTask: "task-o", Content: "rename", Progress: flow.ReportTriaging}
	unread := core.ReportView{ID: "report-d", FromProject: otherProject, FromTask: "task-o", Content: "drop", Progress: flow.ReportTriaging}
	r.apply(at(1), core.ReportWrite{Record: accepted}, core.ReportWrite{Record: triaging}, core.ReportWrite{Record: other},
		core.ReportWrite{Record: unread})
	r.action("start-triage:report-b", core.ActionStartTriage, obj(flow.ObjectReport, "report-b"), 2, false)
	stop := core.StopRunAction(project, "session-b", "run-b")
	r.action(string(stop.Key), core.ActionStopRun, obj(flow.ObjectSession, "session-b"), 12, true)
	triage := func(report ids.ReportID, run ids.RunID) core.RunWrite {
		return core.RunWrite{Object: core.ObjectRef{Kind: core.ObjectReport, ID: string(report)}, Role: port.SessionKindTriager, Run: run}
	}
	r.apply(at(2), triage("report-a", "run-a"), triage("report-b", "run-b"))
	agent := agentRuns(triager("run-a", "session-a", project, "report-a"), triager("run-b", "session-b", project, "report-b"),
		triager("run-c", "session-c", otherProject, "report-c"))
	fromReport := func(id ids.ItemID, status port.Status) port.TaskValues {
		tv := taskValues(id, project)
		tv.Status, tv.Origin = status, port.Origin{Report: "report-a"}
		return tv
	}
	l := ledgerItems{
		tasks: map[ids.ItemID]port.TaskValues{
			"task-r": fromReport("task-r", port.StatusStarted), "task-e": fromReport("task-e", port.StatusCompleted),
			"task-n": taskValues("task-n", project),
		},
		open: []port.ItemInfo{taskInfo("task-r", port.StatusStarted), taskInfo("task-n", port.StatusStarted)},
	}

	s := r.load(l, agent, core.Scope{Reports: []ids.ReportID{"report-a", "report-b", "report-c"}})
	accepted.Tasks, accepted.Run = []ids.ItemID{"task-e", "task-r"}, flow.RunRunning
	triaging.Run, other.Run = flow.RunStopRequested, flow.RunNone
	accepted.RunRecords = map[port.SessionKind]core.RunRecord{port.SessionKindTriager: {Current: "run-a"}}
	triaging.RunRecords = map[port.SessionKind]core.RunRecord{port.SessionKindTriager: {Current: "run-b"}}
	triaging.Advancing = &core.ActionRef{
		Kind: core.ActionStartTriage, Key: "start-triage:report-b", Object: core.ObjectRef{Kind: core.ObjectReport, ID: "report-b"},
	}
	sameJSON(t, "reports", s.Reports, map[ids.ReportID]*core.ReportView{"report-a": &accepted, "report-b": &triaging, "report-c": &other})
	sameJSON(t, "tasks", slices.Sorted(maps.Keys(s.Tasks)), []ids.ItemID{"task-e", "task-r"})
}

// TestLoadProjectView checks that a load of any scope holds the project's
// own state as the writer stores it: the pause in force, the stops of
// dispatch in force, the policy, the unfinished start of a dispatcher
// session, the dispatcher queue and the plan batches not settled, the current
// faults and the urgent units that have not ended; and train's target
// branches.
func TestLoadProjectView(t *testing.T) {
	r := open(t)
	policy := flow.Policy{Engineers: 3, Retention: 24 * time.Hour, BuildCredentials: []string{"npm"}}
	login := core.DispatchStop{Reason: flow.DispatchStopLoginExpired, Since: at(2)}
	usage := core.DispatchStop{Reason: flow.DispatchStopUsageLimit, Since: at(3), RetryAt: ptr(at(40))}
	collate := core.DispatcherEntry{Kind: flow.DispatcherCollation, Batches: []int64{2}, Since: at(4)}
	investigate := core.DispatcherEntry{Kind: flow.DispatcherFaultInvestigation, Branch: "main", Since: at(4)}
	members := []flow.BatchUnit{{Unit: "unit-a", Version: 2}, {Unit: "unit-b", Version: 1}}
	pending := core.Batch{Task: "task-a", Stage: flow.BatchCollating, Members: members, Failed: []ids.ItemID{"unit-b"}, Since: at(4)}
	passed := core.Batch{Task: "task-a", Stage: flow.BatchPassed, Members: members[:1], Since: at(4)}
	fault := core.FaultRecord{
		Step: core.FaultRepairing, Evidence: port.TargetBrokenPayload{Target: "main", FailedCommit: "bad", LandedSince: []ids.ItemID{"unit-l"}},
		InvestigatedAt: ptr(at(5)), Task: "task-a", RepairUnits: []ids.ItemID{"unit-u"}, Pending: "pending-f", Since: at(4),
	}
	urgent := func(unit ids.ItemID, branch string) core.EngineRecordWrite {
		return core.EngineRecordWrite{Unit: unit, Record: core.EngineRecord{UrgentBranch: branch}}
	}
	r.apply(at(1), core.PauseWrite{At: at(1)}, core.PauseWrite{At: at(2), Resumed: true}, core.PauseWrite{At: at(3)},
		core.PolicyWrite{Policy: policy}, core.DispatchStopWrite{Stop: login}, core.DispatchStopWrite{Stop: usage},
		core.DispatchStopWrite{Stop: login, End: ptr(at(5))}, core.DispatcherWrite{Entry: collate},
		core.DispatcherWrite{Entry: investigate}, core.BatchWrite{Batch: pending}, core.BatchWrite{Batch: passed},
		core.FaultWrite{Branch: "main", Record: fault}, core.FaultWrite{Branch: "release", Record: fault},
		urgent("unit-u", "main"), urgent("unit-w", "main"), urgent("unit-v", "release"), urgent("unit-n", ""))
	collate.No, investigate.No, investigate.Session, pending.No, passed.No = 1, 2, "session-d", 1, 2
	r.apply(at(6), core.DispatcherWrite{Entry: collate, Settled: true}, core.DispatcherWrite{Entry: investigate},
		core.BatchWrite{Batch: passed, Settled: true}, core.FaultWrite{Branch: "release", Ended: true})
	r.action("start-dispatcher:a", core.ActionStartDispatcher, obj(flow.ObjectProject, ""), 7, false)
	r.actionIn(otherProject, "start-dispatcher:b", core.ActionStartDispatcher, obj(flow.ObjectProject, ""), 8, false)
	r.action("fetch-target-branch/a", core.ActionFetchTargetBranch, obj(flow.ObjectProject, ""), 9, false)
	r.action("set-observation/a", core.ActionSetObservation, obj(flow.ObjectProject, ""), 10, true)
	r.action("update-remote-refs/a", core.ActionUpdateRemoteRefs, obj(flow.ObjectTargetBranch, "main"), 11, false)
	r.actionIn(otherProject, "fetch-target-branch/b", core.ActionFetchTargetBranch, obj(flow.ObjectProject, ""), 12, false)
	grantTerms := &flow.GrantTerms{Scope: "push", Until: ptr(at(90)), Credentials: []string{"deploy"}}
	r.apply(at(2),
		core.GrantWrite{Grant: "grant-a", Terms: grantTerms, Words: "may push", Control: "conv-a:grant"},
		core.GrantWrite{Grant: "grant-b", Terms: &flow.GrantTerms{Scope: "comment", UntilRevoked: true}, Words: "may comment", Control: "conv-a:grant-b"},
		core.GrantWrite{Grant: "grant-a", Revoked: true, Control: "conv-a:revoke"},
		core.InstructionWrite{Instruction: "instruction-a", Words: "prefer small units", Control: "conv-a:add"},
		core.InstructionWrite{Instruction: "instruction-b", Words: "prefer review", Control: "conv-a:add-b"},
		core.InstructionWrite{Instruction: "instruction-a", Deleted: true, Control: "conv-a:delete"})
	for _, stmt := range []string{
		"INSERT INTO flow_grants (tenant_id, project_id, no, words, source, granted_at) VALUES ('tenant-one', ?, 90, 'old', 'user', ?)",
		"INSERT INTO flow_directives (tenant_id, project_id, no, words, added_at) VALUES ('tenant-one', ?, 90, 'old', ?)",
	} {
		err := r.tx(func(_ context.Context, tx *gorm.DB) error { return tx.Exec(stmt, project, at(1)).Error })
		if err != nil {
			t.Fatalf("store a row from before identifiers: %v", err)
		}
	}
	err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		if werr := r.w.Write(ctx, tx, otherProject, core.GrantWrite{Grant: "grant-o", Terms: grantTerms, Words: "other", Control: "conv-o:grant"}, at(2)); werr != nil {
			return werr
		}
		return r.w.Write(ctx, tx, otherProject, core.InstructionWrite{Instruction: "instruction-o", Words: "other", Control: "conv-o:add"}, at(2))
	})
	if err != nil {
		t.Fatalf("write another project's rows: %v", err)
	}
	l := ledgerItems{units: map[ids.ItemID]port.UnitValues{
		"unit-u": unitValues("unit-u", "task-a", project, port.StatusStarted),
		"unit-w": unitValues("unit-w", "task-a", project, port.StatusRegistered),
		"unit-v": unitValues("unit-v", "task-a", project, port.StatusLanded),
	}}
	main := port.TargetBranchState{Target: "main", Exists: true, Tip: "tip", Broken: true, FailedCommit: "bad", BrokenSince: at(4)}
	release := port.TargetBranchState{Target: "release", Exists: true, Tip: "rel"}

	s := r.loadIn(project, l.port(), agentRuns(), branches(main, release), core.Scope{})
	sameJSON(t, "project view", s.ProjectView, core.ProjectView{
		PausedSince: ptr(at(3)), DispatchStops: []core.DispatchStop{usage}, Policy: policy,
		Advancing:       &core.ActionRef{Kind: core.ActionStartDispatcher, Key: "start-dispatcher:a", Object: core.ObjectRef{Kind: core.ObjectProject}},
		DispatcherQueue: []core.DispatcherEntry{investigate}, Batches: []core.Batch{pending},
		Faults: map[string]core.FaultRecord{"main": fault}, Urgent: map[string][]ids.ItemID{"main": {"unit-u", "unit-w"}},
		Grants: []core.GrantRecord{
			{ID: "grant-a", Until: ptr(at(90)), Credentials: []string{"deploy"}, Revoked: true},
			{ID: "grant-b"},
		},
		Instructions: []core.InstructionRecord{{ID: "instruction-a", Deleted: true}, {ID: "instruction-b"}},
		Unfinished: []core.ActionRef{
			{Kind: core.ActionFetchTargetBranch, Key: "fetch-target-branch/a", Object: core.ObjectRef{Kind: core.ObjectProject}},
		},
	})
	sameJSON(t, "branches", s.Branches, map[string]port.TargetBranchState{"main": main, "release": release})
	if len(s.Units)+len(s.Tasks)+len(s.Reports) != 0 {
		t.Errorf("empty scope holds units %v, tasks %v and reports %v, want none", s.Units, s.Tasks, s.Reports)
	}
}

// TestLoadWholeProject checks that a whole-project load holds every open unit
// and task of the project, its ended units whose records remain, the ended
// units of its open tasks, and every report the project received.
func TestLoadWholeProject(t *testing.T) {
	r := open(t)
	report := func(id ids.ReportID, progress flow.ReportProgress) core.ReportWrite {
		return core.ReportWrite{Record: core.ReportView{ID: id, FromProject: otherProject, FromTask: "task-o", Content: "x", Progress: progress}}
	}
	r.apply(at(1), core.EngineRecordWrite{Unit: "unit-e", Record: core.EngineRecord{HandedPlanVersion: 1}},
		core.WorktreeWrite{Unit: "unit-g", Record: core.WorktreeRecord{Needed: true}},
		core.TrainRecordWrite{Unit: "unit-h", Record: core.TrainRecord{
			Approval: "approval-h", Hold: core.TrainHoldNone, Unboard: core.UnboardNone, Worktree: core.WorktreeWithEngine,
		}},
		report("report-a", flow.ReportTriaging), report("report-b", flow.ReportCompleted))
	err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		return r.w.Write(ctx, tx, otherProject, report("report-x", flow.ReportTriaging), at(1))
	})
	if err != nil {
		t.Fatalf("Write of another project's report: %v", err)
	}
	statuses := map[ids.ItemID]port.Status{
		"unit-a": port.StatusStarted, "unit-e": port.StatusLanded, "unit-f": port.StatusCompleted,
		"unit-g": port.StatusCancelled, "unit-h": port.StatusLanded,
	}
	l := ledgerItems{units: map[ids.ItemID]port.UnitValues{}}
	var infos []port.ItemInfo
	for _, id := range slices.Sorted(maps.Keys(statuses)) {
		l.units[id] = unitValues(id, "task-a", project, statuses[id])
		infos = append(infos, info(id, "task-a", statuses[id]))
	}
	l.tasks = map[ids.ItemID]port.TaskValues{"task-a": taskValues("task-a", project, infos...)}
	l.open = []port.ItemInfo{infos[0], taskInfo("task-a", port.StatusStarted)}

	s := r.load(l, agentRuns(), core.Scope{Whole: true})
	sameJSON(t, "units", slices.Sorted(maps.Keys(s.Units)), []ids.ItemID{"unit-a", "unit-e", "unit-f", "unit-g", "unit-h"})
	sameJSON(t, "tasks", slices.Sorted(maps.Keys(s.Tasks)), []ids.ItemID{"task-a"})
	sameJSON(t, "reports", slices.Sorted(maps.Keys(s.Reports)), []ids.ReportID{"report-a", "report-b"})
}

// TestLoadWholeEndedTasksToAnswer checks that a whole-project load also holds
// each ended task of the project that has a question or the user's words
// neither delivered to its architect nor answered, with its deliveries
// (design-flow "处理一条输入"), and no other ended task: not one whose
// question was delivered, whose words were answered or that has only an
// answer not delivered, nor the task of another project's question; words
// for a unit add no task.
func TestLoadWholeEndedTasksToAnswer(t *testing.T) {
	r := open(t)
	d := func(kind core.DeliveryKind, ref string) core.Delivery {
		return core.Delivery{Kind: kind, Ref: ref, Session: ids.SessionID("session-" + ref)}
	}
	delivered := d(core.DeliveryQuestion, "question-d")
	delivered.Delivered, delivered.DeliveredRun = true, "run-d"
	answered := d(core.DeliveryWords, "words-e")
	answered.Answered = true
	r.apply(at(1),
		core.DeliveryWrite{State: d(core.DeliveryQuestion, "question-q"), Item: "task-q"},
		core.DeliveryWrite{State: d(core.DeliveryWords, "words-w"), Item: "task-w"},
		core.DeliveryWrite{State: delivered, Item: "task-d"},
		core.DeliveryWrite{State: answered, Item: "task-e", ByEngine: true, Answer: "The session has ended."},
		core.DeliveryWrite{State: d(core.DeliveryAnswer, "question-n"), Item: "task-n"},
		core.DeliveryWrite{State: d(core.DeliveryWords, "words-u"), Item: "unit-u"})
	err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		return r.w.Write(ctx, tx, otherProject, core.DeliveryWrite{State: d(core.DeliveryQuestion, "question-o"), Item: "task-o"}, at(1))
	})
	if err != nil {
		t.Fatalf("Write of another project's question: %v", err)
	}
	l := ledgerItems{
		units: map[ids.ItemID]port.UnitValues{"unit-u": unitValues("unit-u", "task-u", project, port.StatusLanded)},
		tasks: map[ids.ItemID]port.TaskValues{"task-a": taskValues("task-a", project)},
		open:  []port.ItemInfo{taskInfo("task-a", port.StatusStarted)},
	}
	for _, id := range []ids.ItemID{"task-q", "task-w", "task-d", "task-e", "task-n", "task-o", "task-u"} {
		v := taskValues(id, project)
		if id == "task-o" {
			v.Project = otherProject
		}
		v.Status = port.StatusCompleted
		l.tasks[id] = v
	}

	s := r.load(l, agentRuns(), core.Scope{Whole: true})
	sameJSON(t, "tasks", slices.Sorted(maps.Keys(s.Tasks)), []ids.ItemID{"task-a", "task-q", "task-w"})
	if len(s.Units) != 0 {
		t.Errorf("units %v, want none", slices.Sorted(maps.Keys(s.Units)))
	}
	if v := s.Tasks["task-q"]; v != nil {
		sameJSON(t, "deliveries of task-q", v.Deliveries, []core.Delivery{d(core.DeliveryQuestion, "question-q")})
	}
}

// TestLoadUrgentChain checks that a load follows the dependencies, waits and
// unreleased holds of each unfinished urgent unit of the project in its
// scope from one counterpart to the next, in any project, a work item
// standing for its unit and a task for its units that have not ended, and
// follows those of other units one step only.
func TestLoadUrgentChain(t *testing.T) {
	r := open(t)
	l := ledgerItems{
		units: map[ids.ItemID]port.UnitValues{},
		tasks: map[ids.ItemID]port.TaskValues{
			"task-a": taskValues("task-a", project),
			"task-t": taskValues("task-t", otherProject, info("unit-z", "task-t", port.StatusStarted), info("unit-zz", "task-t", port.StatusLanded)),
		},
		work: map[ids.ItemID]port.ItemInfo{"work-y": {ID: "work-y", Kind: port.ItemKindWorkItem, Project: otherProject, Parent: "unit-y", Task: "task-y", Unit: "unit-y"}},
	}
	add := func(id ids.ItemID, p ids.ProjectID, status port.Status, urgent bool, deps, waits []port.DependencyValue) {
		v := unitValues(id, "task-a", p, status)
		v.Urgent, v.Dependencies, v.Waits = urgent, deps, waits
		l.units[id] = v
	}
	on := func(waiting, counterpart ids.ItemID, of port.ItemKind) []port.DependencyValue {
		return []port.DependencyValue{constraint(port.ConstraintKindDependency, waiting, counterpart, of)}
	}
	add("unit-u", project, port.StatusStarted, true, on("unit-u", "unit-x", port.ItemKindUnit), nil)
	add("unit-x", project, port.StatusStarted, false, nil, []port.DependencyValue{
		constraint(port.ConstraintKindWait, "unit-x", "work-y", port.ItemKindWorkItem),
	})
	add("unit-y", otherProject, port.StatusRegistered, false, on("unit-y", "task-t", port.ItemKindTask), nil)
	add("unit-z", otherProject, port.StatusStarted, false, on("unit-z", "unit-end", port.ItemKindUnit), nil)
	add("unit-zz", otherProject, port.StatusLanded, false, nil, nil)
	add("unit-end", otherProject, port.StatusStarted, false, nil, nil)
	add("unit-n", project, port.StatusStarted, false, on("unit-n", "unit-m", port.ItemKindUnit), nil)
	add("unit-m", project, port.StatusStarted, false, on("unit-m", "unit-mm", port.ItemKindUnit), nil)
	add("unit-mm", project, port.StatusStarted, false, nil, nil)
	add("unit-v", project, port.StatusLanded, true, on("unit-v", "unit-q", port.ItemKindUnit), nil)
	add("unit-q", project, port.StatusStarted, false, on("unit-q", "unit-qq", port.ItemKindUnit), nil)
	add("unit-qq", project, port.StatusStarted, false, nil, nil)

	s := r.load(l, agentRuns(), core.Scope{Units: []ids.ItemID{"unit-u", "unit-n", "unit-v"}})
	sameJSON(t, "units", slices.Sorted(maps.Keys(s.Units)), []ids.ItemID{
		"unit-end", "unit-m", "unit-n", "unit-q", "unit-u", "unit-v", "unit-x", "unit-y", "unit-z",
	})
	sameJSON(t, "tasks", slices.Sorted(maps.Keys(s.Tasks)), []ids.ItemID{"task-a", "task-t"})
}

// TestLoadServiceLevel checks that a load of the service level, whose
// project is empty, holds the service level's policy and no item, report or
// target branch, and reads neither the ledger nor agent nor train.
func TestLoadServiceLevel(t *testing.T) {
	r := open(t)
	policy := flow.Policy{Retention: time.Hour}
	err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		return r.w.Write(ctx, tx, "", core.PolicyWrite{Policy: policy}, at(1))
	})
	if err != nil {
		t.Fatalf("Write of the service level's policy: %v", err)
	}
	s := r.loadIn("", &porttest.Ledger{}, &porttest.Agent{}, &porttest.Train{}, core.Scope{Whole: true})
	sameJSON(t, "policy", s.ProjectView.Policy, policy)
	if len(s.Units)+len(s.Tasks)+len(s.Reports)+len(s.Branches) != 0 {
		t.Errorf("service level holds units %v, tasks %v, reports %v and branches %v, want none", s.Units, s.Tasks, s.Reports, s.Branches)
	}
}

// TestLoadProjectPlanFields checks that a batch is read back with its run,
// reasons, notes and interface list version, the task's member row kept out of the
// members, that an entry running is read as running, and that the project's
// dispatcher run and the last run processed are read in every scope, another
// project's left out.
func TestLoadProjectPlanFields(t *testing.T) {
	r := open(t)
	batch := core.Batch{
		Task: "task-a", Stage: flow.BatchCollating, Since: at(4), Run: "run-d", Interfaces: 2, Reasons: []string{"no file"},
		Members: []flow.BatchUnit{{Unit: "unit-a", Version: 2}, {Unit: "unit-b", Version: 1}}, Failed: []ids.ItemID{"unit-b"},
		Notes: []core.MemberNote{
			{Unit: "unit-a", Depth: 1, Conclusion: kinds.PlanConclusionWait, On: []ids.ItemID{"unit-b"}, Explanation: "waits", Missing: []string{"api"}, Handled: true},
			{Unit: "unit-b", Depth: 3, Conclusion: kinds.PlanConclusionStart},
		},
	}
	entry := core.DispatcherEntry{Kind: flow.DispatcherCollation, Batches: []int64{1}, Since: at(4), Running: true}
	r.apply(at(5), core.BatchWrite{Batch: batch}, core.DispatcherWrite{Entry: entry},
		core.DispatcherRunWrite{Run: "run-p", Processed: true}, core.DispatcherRunWrite{Run: "run-e"})
	err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		return r.w.Write(ctx, tx, otherProject, core.DispatcherRunWrite{Run: "run-o"}, at(5))
	})
	if err != nil {
		t.Fatalf("Write of another project's dispatcher run: %v", err)
	}
	batch.No, entry.No = 1, 1

	s := r.loadIn(project, ledgerItems{}.port(), agentRuns(), branches(), core.Scope{})
	sameJSON(t, "batches", s.ProjectView.Batches, []core.Batch{batch})
	sameJSON(t, "dispatcher queue", s.ProjectView.DispatcherQueue, []core.DispatcherEntry{entry})
	if p := s.ProjectView; p.DispatcherRun != "run-e" || p.ProcessedDispatcherRun != "run-p" {
		t.Errorf("dispatcher run %q, last processed %q; want run-e and run-p", p.DispatcherRun, p.ProcessedDispatcherRun)
	}
}

// TestLoadHeldDeliveries checks that the project's held deliveries are read
// in every scope with the object each is for, those of another project and
// those released are left out, and a unit's delivery carries what it is held
// for.
func TestLoadHeldDeliveries(t *testing.T) {
	r := open(t)
	held := func(ref, text string, session ids.SessionID) core.Delivery {
		return core.Delivery{Kind: core.DeliveryAnswer, Ref: ref, Session: session, Held: true, HeldFor: text}
	}
	unitHeld, taskHeld := held("q-u", "unit change", "session-u"), held("q-t", "task change", "session-t")
	released := core.Delivery{Kind: core.DeliveryAnswer, Ref: "q-r", Session: "session-u"}
	r.apply(at(1), core.DeliveryWrite{State: unitHeld, Item: "unit-a"})
	r.apply(at(2), core.DeliveryWrite{State: taskHeld, Item: "task-a"})
	r.apply(at(4), core.DeliveryWrite{State: released, Item: "unit-a"})
	err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		return r.w.Write(ctx, tx, otherProject, core.DeliveryWrite{State: held("q-o", "other change", "session-o"), Item: "unit-o"}, at(1))
	})
	if err != nil {
		t.Fatalf("Write in the other project: %v", err)
	}
	tv := taskValues("task-a", project, info("unit-a", "task-a", port.StatusStarted))
	l := ledgerItems{
		units: map[ids.ItemID]port.UnitValues{"unit-a": unitValues("unit-a", "task-a", project, port.StatusStarted)},
		tasks: map[ids.ItemID]port.TaskValues{"task-a": tv},
	}
	want := []core.HeldDelivery{
		{Owner: unitRef("unit-a"), Delivery: unitHeld},
		{Owner: core.ObjectRef{Kind: core.ObjectTask, ID: "task-a"}, Delivery: taskHeld},
	}
	for _, scope := range []core.Scope{{}, {Units: []ids.ItemID{"unit-a"}}, {Whole: true}} {
		s := r.load(l, agentRuns(), scope)
		sameJSON(t, "held deliveries", s.ProjectView.Held, want)
	}
	s := r.load(l, agentRuns(), core.Scope{Units: []ids.ItemID{"unit-a"}})
	sameJSON(t, "deliveries of unit-a", s.Units["unit-a"].Flow.Deliveries, []core.Delivery{unitHeld, released})
}

// TestLoadHeldDeliveryWithoutItem checks that a held delivery stored under no
// item is refused as a defect that names the delivery, in every scope: no
// session asks a question without a unit or task, so it is not the project's.
func TestLoadHeldDeliveryWithoutItem(t *testing.T) {
	r := open(t)
	r.apply(at(1), core.DeliveryWrite{State: core.Delivery{Kind: core.DeliveryAnswer, Ref: "q-none", Session: "session-p", Held: true, HeldFor: "project change"}})
	loader := records.NewLoader(r.s, ledgerItems{}.port(), agentRuns(), branches(), clocktest.New(at(0)))
	for _, scope := range []core.Scope{{}, {Whole: true}} {
		err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
			_, err := loader.Load(ctx, tx, project, scope, at(50))
			return err
		})
		if !errors.Is(err, core.ErrInvalid) || !strings.Contains(err.Error(), "q-none") {
			t.Errorf("Load %+v: %v, want an invalid-class error naming the delivery q-none", scope, err)
		}
	}
}

// TestLoadNamedRecords checks that a load holds the action records its scope
// names, on a project line and on the service line, each with its kind, key,
// object, purpose, latest status and whether it finished; that a named key
// the store does not hold is left out; and that a scope naming none holds
// none.
func TestLoadNamedRecords(t *testing.T) {
	r := open(t)
	stop := store.Action{
		Key: "stop-run/run-a", Project: project, Kind: string(core.ActionStopRun), Object: obj(flow.ObjectSession, "session-a"),
		Purpose: "run-a", Status: string(core.StatusDone), Tries: 1, RecordedAt: at(1), FinishedAt: ptr(at(2)),
	}
	end := store.Action{
		Key: "end-session/session-b", Kind: string(core.ActionEndSession), Object: obj(flow.ObjectSession, "session-b"),
		Status: "pending", RecordedAt: at(3),
	}
	for _, a := range []store.Action{stop, end} {
		if err := r.tx(func(ctx context.Context, tx *gorm.DB) error { _, _, err := r.s.AddAction(ctx, tx, a); return err }); err != nil {
			t.Fatalf("AddAction %s: %v", a.Key, err)
		}
	}
	session := func(id string) core.ObjectRef { return core.ObjectRef{Kind: core.ObjectSession, ID: id} }

	s := r.loadIn(project, ledgerItems{}.port(), agentRuns(), branches(), core.Scope{Actions: []ids.IdempotencyKey{stop.Key, "stop-run/run-gone"}})
	sameJSON(t, "actions of the project line", s.Actions, map[ids.IdempotencyKey]*core.ActionView{stop.Key: {
		Ref: core.ActionRef{Kind: core.ActionStopRun, Key: stop.Key, Object: session("session-a")}, For: "run-a",
		Status: core.StatusDone, Finished: true,
	}})
	s = r.loadIn("", &porttest.Ledger{}, &porttest.Agent{}, &porttest.Train{}, core.Scope{Actions: []ids.IdempotencyKey{end.Key}})
	sameJSON(t, "actions of the service line", s.Actions, map[ids.IdempotencyKey]*core.ActionView{end.Key: {
		Ref: core.ActionRef{Kind: core.ActionEndSession, Key: end.Key, Object: session("session-b")},
	}})
	if s = r.loadIn(project, ledgerItems{}.port(), agentRuns(), branches(), core.Scope{}); len(s.Actions) != 0 {
		t.Errorf("a scope naming no action holds actions %v, want none", s.Actions)
	}
}

// TestLoadProjectPendings checks that a project's view holds the pending
// items about the project itself as the ledger gives them, an answered one
// with its answer and a withdrawn one included.
func TestLoadProjectPendings(t *testing.T) {
	r := open(t)
	pendings := []port.PendingValue{
		{
			ID: "pending-a", Subject: port.PendingSubject{Project: project, Credential: "npm"}, Kind: port.PendingKindBlocker, RaisedAt: at(1),
			Answered: true, AnsweredAt: ptr(at(3)), Answer: "placed",
		},
		{ID: "pending-b", Subject: port.PendingSubject{Project: project}, Kind: port.PendingKindDecision, RaisedAt: at(2)},
		{ID: "pending-c", Subject: port.PendingSubject{Project: project, TargetBranch: "main"}, Kind: port.PendingKindBlocker, RaisedAt: at(2), Withdrawn: true},
	}
	s := r.loadIn(project, ledgerItems{pendings: pendings}.port(), agentRuns(), branches(), core.Scope{})
	sameJSON(t, "pending items of the project", s.ProjectView.Pendings, pendings)
}
