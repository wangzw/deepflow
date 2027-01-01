package records_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"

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

const otherProject ids.ProjectID = "project-b"

// ledgerItems answers the ledger's reads from the items it holds and fails
// for any other item; open are the project's open items, pendings its
// pending items about the project itself.
type ledgerItems struct {
	units    map[ids.ItemID]port.UnitValues
	tasks    map[ids.ItemID]port.TaskValues
	work     map[ids.ItemID]port.ItemInfo
	open     []port.ItemInfo
	pendings []port.PendingValue
}

func (l ledgerItems) port() *porttest.Ledger {
	task := func(id ids.ItemID, t port.TaskValues) port.ItemInfo {
		return port.ItemInfo{ID: id, Kind: port.ItemKindTask, Project: t.Project, Task: id, Status: t.Status}
	}
	return &porttest.Ledger{
		OpenItemsFunc: func(context.Context, *gorm.DB, ids.ProjectID) ([]port.ItemInfo, error) { return l.open, nil },
		ProjectPendingsFunc: func(_ context.Context, _ *gorm.DB, p ids.ProjectID) ([]port.PendingValue, error) {
			if p != project {
				return nil, fmt.Errorf("pending items of project %q, want %q", p, project)
			}
			return l.pendings, nil
		},
		UnitsFunc: func(_ context.Context, _ *gorm.DB, list []ids.ItemID) ([]port.UnitValues, error) {
			return lookup(l.units, list)
		},
		TasksFunc: func(_ context.Context, _ *gorm.DB, list []ids.ItemID) ([]port.TaskValues, error) {
			return lookup(l.tasks, list)
		},
		OriginTasksFunc: func(_ context.Context, _ *gorm.DB, origin port.Origin) ([]port.ItemInfo, error) {
			var out []port.ItemInfo
			for _, id := range slices.Sorted(maps.Keys(l.tasks)) {
				if l.tasks[id].Origin == origin {
					out = append(out, task(id, l.tasks[id]))
				}
			}
			return out, nil
		},
		ItemsFunc: func(_ context.Context, _ *gorm.DB, list []ids.ItemID) ([]port.ItemInfo, error) {
			var out []port.ItemInfo
			for _, id := range list {
				if u, ok := l.units[id]; ok {
					out = append(out, port.ItemInfo{ID: id, Kind: port.ItemKindUnit, Project: u.Project, Task: u.Task, Unit: id, Status: u.Status})
				} else if t, ok := l.tasks[id]; ok {
					out = append(out, task(id, t))
				} else if w, ok := l.work[id]; ok {
					out = append(out, w)
				}
			}
			return out, nil
		},
	}
}

func lookup[V any](m map[ids.ItemID]V, list []ids.ItemID) ([]V, error) {
	out := make([]V, 0, len(list))
	for _, id := range list {
		v, ok := m[id]
		if !ok {
			return nil, &port.NotFoundError{Kind: port.RecordKindItem, ID: string(id)}
		}
		out = append(out, v)
	}
	return out, nil
}

// agentRuns answers Runs from runs as agent matches a query: an empty list
// does not restrict.
func agentRuns(runs ...port.RunInfo) *porttest.Agent {
	match := func(list []string, v string) bool { return len(list) == 0 || slices.Contains(list, v) }
	return &porttest.Agent{RunsFunc: func(_ context.Context, _ *gorm.DB, q port.RunQuery) ([]port.RunInfo, error) {
		var items, kinds []string
		for _, id := range q.Items {
			items = append(items, string(id))
		}
		for _, k := range q.Kinds {
			kinds = append(kinds, string(k))
		}
		var out []port.RunInfo
		for _, r := range runs {
			if match(items, string(r.Owner.Item)) && match(kinds, string(r.Kind)) && q.Running && r.EndedAt.IsZero() {
				out = append(out, r)
			}
		}
		return out, nil
	}}
}

func run(id ids.RunID, session ids.SessionID, kind port.SessionKind, p ids.ProjectID, item ids.ItemID, started int) port.RunInfo {
	return port.RunInfo{ID: id, Session: session, Kind: kind, Owner: port.Owner{Project: p, Item: item}, StartedAt: at(started)}
}

func unitValues(id, task ids.ItemID, p ids.ProjectID, status port.Status) port.UnitValues {
	return port.UnitValues{ID: id, Project: p, Task: task, Title: string(id), Priority: port.PriorityNormal, Status: status}
}

func taskValues(id ids.ItemID, p ids.ProjectID, units ...port.ItemInfo) port.TaskValues {
	return port.TaskValues{ID: id, Project: p, Title: string(id), Status: port.StatusStarted, Units: units}
}

func info(id, task ids.ItemID, status port.Status) port.ItemInfo {
	return port.ItemInfo{ID: id, Kind: port.ItemKindUnit, Project: project, Parent: task, Task: task, Unit: id, Status: status}
}

func unitRef(id string) core.ObjectRef { return core.ObjectRef{Kind: core.ObjectUnit, ID: id} }

func obj(kind flow.ObjectKind, id string) store.Object {
	return store.Object{Kind: string(kind), ID: id}
}

// branches answers TargetBranches with states.
func branches(states ...port.TargetBranchState) *porttest.Train {
	return &porttest.Train{TargetBranchesFunc: func(context.Context, *gorm.DB, ids.ProjectID) ([]port.TargetBranchState, error) {
		return states, nil
	}}
}

// action records a in the store, unfinished unless finished is set.
func (r rig) action(key string, kind core.ActionKind, o store.Object, recorded int, finished bool) {
	r.t.Helper()
	r.actionIn(project, key, kind, o, recorded, finished)
}

// actionIn records an action of p in the store, unfinished unless finished is
// set.
func (r rig) actionIn(p ids.ProjectID, key string, kind core.ActionKind, o store.Object, recorded int, finished bool) {
	r.t.Helper()
	a := store.Action{
		Key: ids.IdempotencyKey(key), Project: p, Kind: string(kind), Object: o,
		Advancing: kind.Props().Advancing, Status: "pending", RecordedAt: at(recorded),
	}
	if finished {
		a.FinishedAt = ptr(at(recorded + 1))
	}
	if err := r.tx(func(ctx context.Context, tx *gorm.DB) error { _, _, err := r.s.AddAction(ctx, tx, a); return err }); err != nil {
		r.t.Fatalf("AddAction %s: %v", key, err)
	}
}

// load reads scope of the project at at(50) with a loader over l, agent and
// a train without target branches.
func (r rig) load(l ledgerItems, agent *porttest.Agent, scope core.Scope) *core.Snapshot {
	r.t.Helper()
	return r.loadIn(project, l.port(), agent, branches(), scope)
}

// loadIn reads scope of p at at(50) with a loader over ledger, agent and
// train, and checks that every port read ran in the load's transaction.
func (r rig) loadIn(p ids.ProjectID, ledger *porttest.Ledger, agent *porttest.Agent, train *porttest.Train, scope core.Scope) *core.Snapshot {
	r.t.Helper()
	loader := records.NewLoader(r.s, ledger, agent, train, clocktest.New(at(0)))
	var s *core.Snapshot
	var txn *gorm.DB
	err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		var err error
		txn = tx
		s, err = loader.Load(ctx, tx, p, scope, at(50))
		return err
	})
	if err != nil {
		r.t.Fatalf("Load: %v", err)
	}
	for _, c := range slices.Concat(ledger.Calls(), agent.Calls(), train.Calls()) {
		if c.Tx != txn {
			r.t.Errorf("%s read outside the load's transaction", c.Method)
		}
	}
	if s.Project != p || !s.Now.Equal(at(50)) {
		r.t.Errorf("snapshot of %q at %v, want %q at %v", s.Project, s.Now, p, at(50))
	}
	return s
}

// sameJSON fails t unless got and want encode to the same JSON.
func sameJSON(t *testing.T, what string, got, want any) {
	t.Helper()
	g, _ := json.Marshal(got)
	w, _ := json.Marshal(want)
	if string(g) != string(w) {
		t.Errorf("%s:\n got %s\nwant %s", what, g, w)
	}
}

// TestLoadUnitRecords checks that a unit's view holds its ledger values and
// each of flow's records of it as the writer stores them: the unfinished
// advancing action, the worktree, the engine record with its hold marks, the
// things for its engineer not yet delivered, the look-at time, the
// deliveries and the train side with its reports.
func TestLoadUnitRecords(t *testing.T) {
	r := open(t)
	tree := core.WorktreeRecord{Needed: true, ChangesCode: true, Ready: true, StartCommit: "c0ffee", StartUnit: "unit-z"}
	engine := core.EngineRecord{
		HandedPlanVersion: 2, UrgentBranch: "main",
		PendingReturn: &core.PendingReturn{Kind: kinds.KindEngineerSubmit, Run: "run-a", At: at(1)},
		EngineCheck:   &core.EngineCheck{Submission: "submission-a", At: at(1)},
		CheckFailures: []core.CheckFailure{{At: at(1), Reason: "lint"}},
		Holds:         map[port.HoldID]core.HoldMark{"hold-a": {Report: 7}, "hold-b": {Loop: core.LoopReviewReturns, ReReview: true}},
	}
	waiting := core.EngineerItem{Kind: flow.EngineerItemAnswers, Since: at(1)}
	delivered := core.EngineerItem{Kind: flow.EngineerItemScheduledLook, Since: at(1)}
	answer := core.Delivery{Kind: core.DeliveryAnswer, Ref: "question-a", Session: "session-a", Held: true}
	question := core.Delivery{Kind: core.DeliveryQuestion, Ref: "question-b", Session: "session-a", Delivered: true}
	words := core.Delivery{Kind: core.DeliveryWords, Ref: "conv-a:tell", Session: "session-a", Delivered: true, Answered: true}
	other := core.Delivery{Kind: core.DeliveryQuestion, Ref: "question-c", Session: "session-b"}
	train := core.TrainRecord{
		Approval: "approval-a", Priority: port.PriorityHigh, Urgent: true,
		Dependencies: []port.Dependency{dependsOn}, Hold: core.TrainHoldAsked, Unboard: core.UnboardWanted,
		UnboardFor: port.UnboardReasonRework, UnboardBy: []core.Requester{core.RequesterArchitect, core.RequesterUser},
		Rework: true, Worktree: core.WorktreeWithTrain,
		Open: &core.TrainReport{
			No: 8, Kind: port.ReportKindNeedsJudgement, Reason: port.ReportReasonRetryLimit,
			Step: core.ReportStepAwaitingArchitect, Related: true, Counted: true, At: at(1),
		},
		Answered: []core.TrainReport{{
			No: 7, Kind: port.ReportKindNeedsAuthor, Answer: port.AnswerKindRetry, Counted: true, At: at(0),
			Inapplicable: []core.InapplicableAnswer{{At: at(0), Reason: "stale"}},
		}},
	}
	r.apply(at(1),
		core.WorktreeWrite{Unit: "unit-a", Record: tree}, core.EngineRecordWrite{Unit: "unit-a", Record: engine},
		core.EngineerItemWrite{Unit: "unit-a", Item: waiting}, core.EngineerItemWrite{Unit: "unit-a", Item: delivered},
		core.DeliveryWrite{State: answer, Item: "unit-a"}, core.DeliveryWrite{State: question, Item: "unit-a"},
		core.DeliveryWrite{State: words, Item: "unit-a", Answer: "done", ByEngine: true},
		core.DeliveryWrite{State: other, Item: "unit-b"}, core.TrainRecordWrite{Unit: "unit-a", Record: train})
	r.apply(at(2), core.EngineerItemWrite{Unit: "unit-a", Item: delivered, Removed: true})
	err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		for _, tm := range []store.Timer{
			{Project: project, Key: "revisit/unit-a", Kind: string(core.InputTimerRevisit), Object: unitA, DueAt: at(40), CreatedAt: at(1)},
			{Project: project, Key: "unboard/unit-a", Kind: string(core.InputTimerUnboardAgain), Object: unitA, DueAt: at(30), CreatedAt: at(1)},
		} {
			if err := r.s.PutTimer(ctx, tx, tm); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("PutTimer: %v", err)
	}
	r.action("prepare-worktree:unit-a", core.ActionPrepareWorktree, unitA, 1, true)
	r.action("compute-change-size:unit-a", core.ActionComputeChangeSize, unitA, 2, false)
	r.action("start-engineer:unit-a", core.ActionStartEngineer, unitA, 3, false)

	a := unitValues("unit-a", "task-a", project, port.StatusStarted)
	l := ledgerItems{
		units: map[ids.ItemID]port.UnitValues{"unit-a": a},
		tasks: map[ids.ItemID]port.TaskValues{"task-a": taskValues("task-a", project, info("unit-a", "task-a", port.StatusStarted))},
	}
	s := r.load(l, agentRuns(), core.Scope{Units: []ids.ItemID{"unit-a"}})
	sameJSON(t, "unit view", s.Units["unit-a"], &core.UnitView{Ledger: a, Flow: core.UnitRecords{
		Advancing: &core.ActionRef{Kind: core.ActionStartEngineer, Key: "start-engineer:unit-a", Object: unitRef("unit-a")},
		Run:       flow.RunNone, Worktree: &tree, Engine: engine, ForEngineer: []core.EngineerItem{waiting},
		NextLook: ptr(at(40)), Deliveries: []core.Delivery{answer, question, words}, Train: &train,
	}})
}

// TestLoadRevisit checks that a unit's engine record is loaded with the look,
// the count and the concluded review session the writer stored, and that a
// unit whose record has none loads without.
func TestLoadRevisit(t *testing.T) {
	r := open(t)
	revisit := core.Revisit{
		Key: "revisit/unit-a", At: at(9), Run: "run-a", Submission: "submission-a",
		Resumes: 2, First: at(5), Pending: "pending-a",
	}
	r.apply(at(1),
		core.EngineRecordWrite{Unit: "unit-a", Record: core.EngineRecord{HandedPlanVersion: 2, Revisit: &revisit, Concluded: "session-a"}},
		core.EngineRecordWrite{Unit: "unit-b", Record: core.EngineRecord{HandedPlanVersion: 1}})
	l := ledgerItems{units: map[ids.ItemID]port.UnitValues{
		"unit-a": unitValues("unit-a", "task-a", project, port.StatusStarted),
		"unit-b": unitValues("unit-b", "task-a", project, port.StatusStarted),
	}, tasks: map[ids.ItemID]port.TaskValues{
		"task-a": taskValues("task-a", project, info("unit-a", "task-a", port.StatusStarted), info("unit-b", "task-a", port.StatusStarted)),
	}}
	s := r.load(l, agentRuns(), core.Scope{Units: []ids.ItemID{"unit-a", "unit-b"}})
	sameJSON(t, "engine record with a revisit", s.Units["unit-a"].Flow.Engine,
		core.EngineRecord{HandedPlanVersion: 2, Revisit: &revisit, Concluded: "session-a"})
	if got := s.Units["unit-b"].Flow.Engine; got.Revisit != nil || got.Concluded != "" {
		t.Errorf("engine record of a unit without a revisit or a concluded session: %+v", got)
	}
}

// TestLoadTaskRecords checks that a task's view holds its ledger values,
// whether its requirement is withdrawn, whether the architect returned,
// whether flow holds its engine record, the architect's queue and mailbox
// entries not settled, its run, its unfinished advancing action and its
// deliveries; a task without an engine record shows none.
func TestLoadTaskRecords(t *testing.T) {
	r := open(t)
	spec := &flow.SubmitRequirement{Project: project, Statement: "a page", TargetBranch: "main"}
	asked := core.QueueEntry{Origin: flow.OriginQuestion, Units: units, Since: at(1)}
	never := core.QueueEntry{Origin: flow.OriginNeverMet, Units: units, Since: at(1)}
	gone := core.QueueEntry{Origin: flow.OriginQuestion, Since: at(1)}
	mail := core.MailboxEntry{Kind: flow.MailboxLanded, Units: units, Since: at(1)}
	read := core.MailboxEntry{Kind: flow.MailboxLanded, Since: at(2)}
	question := core.Delivery{Kind: core.DeliveryQuestion, Ref: "question-t", Session: "session-t"}
	r.apply(at(1),
		core.RequirementWrite{Requirement: "req-a", Spec: spec, Words: "a page", Control: "conv-a:submit", Conversation: "conv-a"},
		core.TaskRecordWrite{Task: "task-a", ArchitectReturned: true},
		core.QueueWrite{Task: "task-a", Entry: asked}, core.QueueWrite{Task: "task-a", Entry: never},
		core.QueueWrite{Task: "task-a", Entry: gone}, core.MailboxWrite{Task: "task-a", Entry: mail},
		core.MailboxWrite{Task: "task-a", Entry: read}, core.DeliveryWrite{State: question, Item: "task-a"})
	asked.No, asked.HeldBack = 1, &flow.HeldBack{Kind: flow.HeldBackQuestion, Ref: "question-a"}
	never.No, never.Dependency, never.Taken = 2, &dependsOn, "run-t"
	gone.No = 3
	r.apply(at(2),
		core.RequirementWrite{Requirement: "req-a", Withdrawn: true},
		core.QueueWrite{Task: "task-a", Entry: asked}, core.QueueWrite{Task: "task-a", Entry: never},
		core.QueueWrite{Task: "task-a", Entry: gone, Removed: true}, core.MailboxWrite{Task: "task-a", Entry: read, Removed: true})
	r.action("start-architect:task-a", core.ActionStartArchitect, task, 3, false)

	tv := taskValues("task-a", project)
	tv.Origin = port.Origin{Requirement: "req-a"}
	l := ledgerItems{tasks: map[ids.ItemID]port.TaskValues{"task-a": tv, "task-b": taskValues("task-b", project)}}
	agent := agentRuns(run("run-t", "session-t", port.SessionKindArchitect, project, "task-a", 2))
	s := r.load(l, agent, core.Scope{Tasks: []ids.ItemID{"task-a", "task-b"}})
	sameJSON(t, "task view", s.Tasks["task-a"], &core.TaskView{
		Ledger: tv, RequirementWithdrawn: true, ArchitectReturned: true, Recorded: true, Queue: []core.QueueEntry{asked, never},
		Mailbox: []core.MailboxEntry{mail}, Run: flow.RunRunning,
		Advancing:  &core.ActionRef{Kind: core.ActionStartArchitect, Key: "start-architect:task-a", Object: core.ObjectRef{Kind: core.ObjectTask, ID: "task-a"}},
		Deliveries: []core.Delivery{question},
	})
	if s.Tasks["task-b"].Recorded {
		t.Error("task-b, which has no engine record, shows one")
	}
}

// TestLoadRunState checks that an item's run is running while agent has a
// run of its engineer, review or architect session that has not ended, and
// stop requested once a stop of that session was recorded since the run
// started.
func TestLoadRunState(t *testing.T) {
	r := open(t)
	session := func(id string) store.Object { return obj(flow.ObjectSession, id) }
	r.action("stop-run:session-b", core.ActionStopRun, session("session-b"), 11, true)
	r.action("stop-run:session-c", core.ActionStopRun, session("session-c"), 5, true)
	r.action("stop-run:session-t", core.ActionStopRun, session("session-t"), 12, false)
	ended := run("run-d", "session-d", port.SessionKindEngineer, project, "unit-d", 10)
	ended.EndedAt = at(11)
	agent := agentRuns(
		run("run-a", "session-a", port.SessionKindEngineer, project, "unit-a", 10),
		run("run-b", "session-b", port.SessionKindReviewer, project, "unit-b", 10),
		run("run-c", "session-c", port.SessionKindEngineer, project, "unit-c", 10),
		ended, run("run-t", "session-t", port.SessionKindArchitect, project, "task-a", 10))
	l := ledgerItems{units: map[ids.ItemID]port.UnitValues{}, tasks: map[ids.ItemID]port.TaskValues{}}
	var infos []port.ItemInfo
	for _, id := range []ids.ItemID{"unit-a", "unit-b", "unit-c", "unit-d"} {
		l.units[id] = unitValues(id, "task-a", project, port.StatusStarted)
		infos = append(infos, info(id, "task-a", port.StatusStarted))
	}
	l.tasks["task-a"] = taskValues("task-a", project, infos...)
	s := r.load(l, agent, core.Scope{Units: []ids.ItemID{"unit-a", "unit-b", "unit-c", "unit-d"}, Tasks: []ids.ItemID{"task-a"}})
	got := map[string]flow.RunState{}
	for id, tv := range s.Tasks {
		got[string(id)] = tv.Run
	}
	for id, u := range s.Units {
		got[string(id)] = u.Flow.Run
	}
	sameJSON(t, "run states", got, map[string]flow.RunState{
		"unit-a": flow.RunRunning, "unit-b": flow.RunStopRequested, "unit-c": flow.RunRunning, "unit-d": flow.RunNone,
		"task-a": flow.RunStopRequested,
	})
}

// TestLoadClosure checks that a load holds, besides the items of its scope,
// each unit's task and that task's units that have not ended, the
// counterparts of the scope's dependencies, waits and unreleased holds in
// any project, a work item standing for its unit, and the project's units
// whose engineer counts as running, and no other item.
func TestLoadClosure(t *testing.T) {
	r := open(t)
	a := unitValues("unit-a", "task-a", project, port.StatusStarted)
	a.Dependencies = []port.DependencyValue{{
		Dependency:      port.Dependency{Kind: port.ConstraintKindDependency, Waiting: "unit-a", Counterpart: "unit-x"},
		CounterpartKind: port.ItemKindUnit, CounterpartProject: otherProject,
	}}
	a.Waits = []port.DependencyValue{{
		Dependency:      port.Dependency{Kind: port.ConstraintKindWait, Waiting: "unit-a", Counterpart: "work-y"},
		CounterpartKind: port.ItemKindWorkItem, CounterpartProject: otherProject,
	}}
	a.Holds = []port.Hold{
		{ID: "hold-z", Item: "unit-a", Counterpart: "task-z", PlacedAt: at(1)},
		{ID: "hold-r", Item: "unit-a", Counterpart: "unit-r", PlacedAt: at(1), ReleasedAt: ptr(at(2))},
	}
	c := taskValues("task-c", project)
	c.Holds = []port.Hold{{ID: "hold-h", Item: "task-c", Counterpart: "unit-h", PlacedAt: at(1)}}
	l := ledgerItems{
		units: map[ids.ItemID]port.UnitValues{"unit-a": a},
		tasks: map[ids.ItemID]port.TaskValues{
			"task-a": taskValues("task-a", project, info("unit-a", "task-a", port.StatusStarted),
				info("unit-b", "task-a", port.StatusRegistered), info("unit-e", "task-a", port.StatusLanded)),
			"task-c": c, "task-z": taskValues("task-z", otherProject, info("unit-w", "task-z", port.StatusStarted)),
		},
		work: map[ids.ItemID]port.ItemInfo{"work-y": {ID: "work-y", Kind: port.ItemKindWorkItem, Project: otherProject, Parent: "unit-y", Task: "task-y", Unit: "unit-y"}},
	}
	for id, p := range map[ids.ItemID]ids.ProjectID{
		"unit-b": project, "unit-e": project, "unit-x": otherProject, "unit-y": otherProject, "unit-r": project,
		"unit-h": project, "unit-w": otherProject, "unit-f": project, "unit-g": project, "unit-p": project,
		"unit-q": otherProject, "unit-s": project,
	} {
		l.units[id] = unitValues(id, "task-"+id[5:], p, port.StatusStarted)
	}
	r.action("start-engineer:unit-g", core.ActionStartEngineer, obj(flow.ObjectUnit, "unit-g"), 1, false)
	r.action("prepare-worktree:unit-p", core.ActionPrepareWorktree, obj(flow.ObjectUnit, "unit-p"), 1, false)
	r.action("start-engineer:unit-s", core.ActionStartEngineer, obj(flow.ObjectUnit, "unit-s"), 1, true)
	agent := agentRuns(
		run("run-f", "session-f", port.SessionKindEngineer, project, "unit-f", 1),
		run("run-q", "session-q", port.SessionKindEngineer, otherProject, "unit-q", 1))

	s := r.load(l, agent, core.Scope{Units: []ids.ItemID{"unit-a"}, Tasks: []ids.ItemID{"task-c"}})
	sameJSON(t, "units", slices.Sorted(maps.Keys(s.Units)),
		[]ids.ItemID{"unit-a", "unit-b", "unit-f", "unit-g", "unit-h", "unit-p", "unit-x", "unit-y"})
	sameJSON(t, "tasks", slices.Sorted(maps.Keys(s.Tasks)), []ids.ItemID{"task-a", "task-c", "task-z"})
	if u := s.Units["unit-x"]; u == nil || u.Ledger.Project != otherProject {
		t.Errorf("counterpart unit-x: %+v, want the ledger values of project %s", u, otherProject)
	}
}

// TestRecheckSnapshot checks that the snapshot for an action's re-check is
// the load of the action's object in the caller's transaction at the
// clock's time.
func TestRecheckSnapshot(t *testing.T) {
	r := open(t)
	l := ledgerItems{
		units: map[ids.ItemID]port.UnitValues{"unit-a": unitValues("unit-a", "task-a", project, port.StatusRegistered)},
		tasks: map[ids.ItemID]port.TaskValues{"task-a": taskValues("task-a", project, info("unit-a", "task-a", port.StatusRegistered))},
	}
	for _, c := range []struct {
		action core.Action
		first  string
	}{
		{core.Action{Kind: core.ActionStartEngineer, Project: project, Object: unitRef("unit-a"), Key: "start-engineer:unit-a"}, "Units"},
		{core.Action{Kind: core.ActionStartArchitect, Project: project, Object: core.ObjectRef{Kind: core.ObjectTask, ID: "task-a"}, Key: "start-architect:task-a"}, "Tasks"},
	} {
		ledger, agent := l.port(), agentRuns()
		loader := records.NewLoader(r.s, ledger, agent, branches(), clocktest.New(at(60)))
		var s *core.Snapshot
		var txn *gorm.DB
		err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
			var err error
			txn = tx
			s, err = loader.RecheckSnapshot(ctx, tx, c.action)
			return err
		})
		if err != nil {
			t.Fatalf("RecheckSnapshot %s: %v", c.action.Kind, err)
		}
		if s.Project != project || !s.Now.Equal(at(60)) || s.Units["unit-a"] == nil || s.Tasks["task-a"] == nil {
			t.Errorf("RecheckSnapshot %s: project %q at %v with units %v and tasks %v, want unit-a and task-a of %q at %v",
				c.action.Kind, s.Project, s.Now, slices.Collect(maps.Keys(s.Units)), slices.Collect(maps.Keys(s.Tasks)), project, at(60))
		}
		if calls := ledger.Calls(); len(calls) == 0 || calls[0].Tx != txn || calls[0].Method != c.first {
			t.Errorf("RecheckSnapshot %s: ledger reads %+v, want %s of the action's object first, in the transaction", c.action.Kind, calls, c.first)
		}
	}
}

// TestLoadReadFailure checks that a failing read of the ledger, agent, train
// or the store fails the load with that error.
func TestLoadReadFailure(t *testing.T) {
	boom := errors.New("boom")
	l := ledgerItems{
		units: map[ids.ItemID]port.UnitValues{"unit-a": unitValues("unit-a", "task-a", project, port.StatusStarted)},
		tasks: map[ids.ItemID]port.TaskValues{"task-a": taskValues("task-a", project, info("unit-a", "task-a", port.StatusStarted))},
	}
	for _, c := range []struct {
		name  string
		whole bool
		fail  func(*porttest.Ledger, *porttest.Agent, *porttest.Train)
	}{
		{"units", false, func(lp *porttest.Ledger, _ *porttest.Agent, _ *porttest.Train) {
			lp.UnitsFunc = func(context.Context, *gorm.DB, []ids.ItemID) ([]port.UnitValues, error) { return nil, boom }
		}},
		{"tasks", false, func(lp *porttest.Ledger, _ *porttest.Agent, _ *porttest.Train) {
			lp.TasksFunc = func(context.Context, *gorm.DB, []ids.ItemID) ([]port.TaskValues, error) { return nil, boom }
		}},
		{"runs", false, func(_ *porttest.Ledger, ap *porttest.Agent, _ *porttest.Train) {
			ap.RunsFunc = func(context.Context, *gorm.DB, port.RunQuery) ([]port.RunInfo, error) { return nil, boom }
		}},
		{"open items", true, func(lp *porttest.Ledger, _ *porttest.Agent, _ *porttest.Train) {
			lp.OpenItemsFunc = func(context.Context, *gorm.DB, ids.ProjectID) ([]port.ItemInfo, error) { return nil, boom }
		}},
		{"project pendings", false, func(lp *porttest.Ledger, _ *porttest.Agent, _ *porttest.Train) {
			lp.ProjectPendingsFunc = func(context.Context, *gorm.DB, ids.ProjectID) ([]port.PendingValue, error) { return nil, boom }
		}},
		{"branches", false, func(_ *porttest.Ledger, _ *porttest.Agent, tp *porttest.Train) {
			tp.TargetBranchesFunc = func(context.Context, *gorm.DB, ids.ProjectID) ([]port.TargetBranchState, error) { return nil, boom }
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := open(t)
			ledger, agent, train := l.port(), agentRuns(), branches()
			c.fail(ledger, agent, train)
			loader := records.NewLoader(r.s, ledger, agent, train, clocktest.New(at(0)))
			err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
				_, err := loader.Load(ctx, tx, project, core.Scope{Whole: c.whole, Units: []ids.ItemID{"unit-a"}}, at(50))
				return err
			})
			if !errors.Is(err, boom) {
				t.Errorf("Load with a failing %s read: %v, want boom", c.name, err)
			}
		})
	}
}
