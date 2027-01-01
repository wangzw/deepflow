package coretest_test

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	project      = ids.ProjectID("0190a0b2-0000-7000-8000-000000000001")
	otherProject = ids.ProjectID("0190a0b2-0000-7000-8000-000000000002")
	unit         = ids.ItemID("0190a0b2-0000-7000-8000-000000000011")
	task         = ids.ItemID("0190a0b2-0000-7000-8000-000000000012")
	report       = ids.ReportID("0190a0b2-0000-7000-8000-000000000013")
	run          = ids.RunID("0190a0b2-0000-7000-8000-000000000014")
	session      = ids.SessionID("0190a0b2-0000-7000-8000-000000000015")
)

var now = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

// TestBuilderStates checks that a unit, a task and a report built in each
// state have that state, that a counterpart of another project has it too,
// that the snapshot built can occur, and that later options replace earlier
// ones and add the rest of the snapshot.
func TestBuilderStates(t *testing.T) {
	started := []flow.UnitState{
		flow.UnitImplementing, flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport,
	}
	handed := []flow.UnitState{flow.UnitOnTrain, flow.UnitHandlingTrainReport}
	for _, state := range []flow.UnitState{
		flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart, flow.UnitImplementing,
		flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport, flow.UnitEnded,
	} {
		t.Run("unit "+string(state), func(t *testing.T) {
			s := coretest.NewSnapshot(project, now, coretest.WithUnit(unit, state))
			if got, err := s.UnitState(unit); err != nil || got != state {
				t.Fatalf("UnitState = %q, %v; want %q", got, err, state)
			}
			u := s.Units[unit]
			// design-flow "核心数据结构", row 单元的引擎记录: a started unit's
			// engineer has received its current version.
			if slices.Contains(started, state) && (u.Ledger.Current == 0 || u.Flow.Engine.HandedPlanVersion != u.Ledger.Current) {
				t.Errorf("started unit: engineer received version %d, current version %d", u.Flow.Engine.HandedPlanVersion, u.Ledger.Current)
			}
			// design-flow "算法保持的性质和验证", property 19: a unit handed to
			// train has a worktree and an issue.
			if w := u.Flow.Worktree; slices.Contains(handed, state) && (w == nil || !w.Ready || u.Ledger.Issue == nil) {
				t.Errorf("handed unit: worktree %+v, issue %+v; want a ready worktree and an issue", w, u.Ledger.Issue)
			}
			s = coretest.NewSnapshot(project, now, coretest.WithUnit(unit, state, coretest.OfProject(otherProject)))
			if got, err := s.UnitState(unit); err != nil || got != state {
				t.Fatalf("counterpart UnitState = %q, %v; want %q", got, err, state)
			}
			if got := s.Units[unit].Ledger.Project; got != otherProject {
				t.Errorf("counterpart project %q, want %q", got, otherProject)
			}
		})
	}
	for _, state := range []flow.TaskState{
		flow.TaskEnded, flow.TaskWithdrawing, flow.TaskDecomposing, flow.TaskAwaitingUnits, flow.TaskVerifying,
	} {
		t.Run("task "+string(state), func(t *testing.T) {
			s := coretest.NewSnapshot(project, now, coretest.WithTask(task, state))
			if got, err := s.TaskState(task); err != nil || got != state {
				t.Fatalf("TaskState = %q, %v; want %q", got, err, state)
			}
			// design-ledger "状态一览": a task stays registered until it ends.
			if got := s.Tasks[task].Ledger.Status; state != flow.TaskEnded && got != port.StatusRegistered {
				t.Errorf("task status %q, want %q", got, port.StatusRegistered)
			}
		})
	}
	for _, progress := range []flow.ReportProgress{
		flow.ReportTriaging, flow.ReportAwaitingUser, flow.ReportAccepted, flow.ReportExistingItem,
		flow.ReportDeclined, flow.ReportWithdrawn, flow.ReportCompleted,
	} {
		t.Run("report "+string(progress), func(t *testing.T) {
			s := coretest.NewSnapshot(project, now, coretest.WithReport(report, progress))
			if got, err := s.ReportProgress(report); err != nil || got != progress {
				t.Fatalf("ReportProgress = %q, %v; want %q", got, err, progress)
			}
		})
	}

	t.Run("options", func(t *testing.T) {
		paused := now.Add(-time.Hour)
		s := coretest.NewSnapshot(project, now,
			coretest.WithUnit(unit, flow.UnitImplementing),
			coretest.WithUnit(unit, flow.UnitInReview, coretest.OfTask(task), coretest.WithPriority(port.PriorityHigh)),
			coretest.WithProjectView(func(v *core.ProjectView) { v.PausedSince = &paused }),
			coretest.WithBranch("main", port.TargetBranchState{Exists: true, Broken: true}),
		)
		if got, _ := s.UnitState(unit); got != flow.UnitInReview {
			t.Errorf("later option: state %q, want %q", got, flow.UnitInReview)
		}
		if u := s.Units[unit].Ledger; u.Task != task || u.Priority != port.PriorityHigh {
			t.Errorf("unit edits not applied: task %q, priority %q", u.Task, u.Priority)
		}
		if s.ProjectView.PausedSince == nil || !s.ProjectView.PausedSince.Equal(paused) {
			t.Errorf("project view edit not applied")
		}
		if b := s.Branches["main"]; b.Target != "main" || !b.Broken {
			t.Errorf("branch = %+v", b)
		}
	})

	for name, f := range map[string]func(){
		"unit":   func() { coretest.WithUnit(unit, "nonsense")(coretest.NewSnapshot(project, now)) },
		"task":   func() { coretest.WithTask(task, "nonsense")(coretest.NewSnapshot(project, now)) },
		"report": func() { coretest.WithReport(report, "nonsense") },
	} {
		t.Run("invalid "+name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("no panic for a state that is not valid")
				}
			}()
			f()
		})
	}
}

// TestBuiltInputsValid checks that every constructor returns an input that
// passes Validate, that the constructors cover every source, and that the
// kind follows the content where it is not given.
func TestBuiltInputsValid(t *testing.T) {
	question := port.QuestionRecord{ID: "question-1", Run: run, Session: session, Text: "which branch?"}
	answered := question
	answered.Answer = &port.Answer{Text: "main"}
	obj := core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}

	cases := map[string]core.Input{
		"control": coretest.Control(project, now, "conversation-1:pause", flow.PauseProject{Project: project}),
		"discard": coretest.Control("", now, "page-1", flow.DiscardConversation{Conversation: coretest.Conversation, Session: session}),
		"run":     coretest.Run(project, now, run, session, "", &kinds.EngineerWait{}),
		"stopped": coretest.Run(project, now, run, session, "", nil),
		"review":  coretest.Run(project, now, run, session, coretest.Submission, &kinds.ReviewerApprove{}),
		"asked":   coretest.Question(project, now, question),
		"answer":  coretest.Question(project, now, answered),
		"action": coretest.ActionResult(project, now,
			core.ActionRef{Kind: core.ActionStartEngineer, Key: "start-engineer:unit-1", Object: obj},
			core.ActionOutcome{Status: core.StatusNoSandboxPlace}),
		"train": coretest.Train(project, now, port.TrainEvent{
			Seq: 8, Kind: port.TrainEventYielded, Payload: port.YieldedPayload{},
		}),
		"ledger": coretest.Ledger(project, now, port.LedgerChange{
			Number: 41, Kind: port.LedgerChangeConstraintMet,
		}),
		"external": coretest.External(project, now, port.ExternalChange{
			Number: 3, Kind: port.ExternalChangeKindIssueClosed,
		}),
		"situation":           coretest.Situation(core.InputSituationNotStopping, project, now, run, session),
		"assistant situation": coretest.Situation(core.InputSituationAssistantInvalid, "", now, run, session),
		"assistant run":       coretest.AssistantRunEnded(now, run, session),
		"delivery": coretest.Delivery(core.InputDeliveryReport, project, now, core.DeliveryInput{
			Report: report, Number: 1, From: otherProject, Task: task, Content: "add an option",
		}),
		"timer": coretest.Timer(core.InputTimerRevisit, project, now, "revisit:unit-1:1", obj),
	}
	covered := make(map[core.Source]bool)
	for name, in := range cases {
		t.Run(name, func(t *testing.T) {
			if err := in.Validate(); err != nil {
				t.Fatalf("Validate: %v", err)
			}
		})
		covered[in.Payload.Source()] = true
	}
	for _, s := range core.Source("").Values() {
		if !covered[s] {
			t.Errorf("no constructor for source %s", s)
		}
	}
	if got := cases["answer"].Kind; got != core.InputQuestionAnswered {
		t.Errorf("kind of an answered question %s", got)
	}
	if got := cases["stopped"].Payload.(core.RunInput).Outcome.Kind; got != port.OutcomeStopped {
		t.Errorf("outcome of a run without result %s", got)
	}
	if in := cases["review"]; in.Payload.(core.RunInput).Submission != coretest.Submission || in.Identity != string(run) {
		t.Errorf("review run: submission %q, identity %q; want %q and the run", in.Payload.(core.RunInput).Submission, in.Identity, coretest.Submission)
	}
	if got := cases["train"].Payload.(core.TrainInput).Event.Project; got != project {
		t.Errorf("event project %q, want the input's", got)
	}
	if got := cases["action"].Payload.(core.ActionResultInput).Try; got != 1 {
		t.Errorf("try of an action result %d, want 1", got)
	}
	if got := cases["timer"].Payload.(core.TimerInput).Due; !got.Equal(now) {
		t.Errorf("due time of a timer %v, want the input's time %v", got, now)
	}
}

var unitRef = core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}

// TestWithSession checks that a session is added not ended and without a
// latest run, that edits apply, and that a later option with the same
// identifier replaces it.
func TestWithSession(t *testing.T) {
	s := coretest.NewSnapshot(project, now,
		coretest.WithSession(session, port.SessionKindEngineer, unitRef),
	)
	got := s.Sessions[session]
	if got == nil || got.Role != port.SessionKindEngineer || got.Object != unitRef || got.Ended || got.Latest != "" {
		t.Fatalf("session = %+v", got)
	}
	s = coretest.NewSnapshot(project, now,
		coretest.WithSession(session, port.SessionKindEngineer, unitRef),
		coretest.WithSession(session, port.SessionKindReviewer, unitRef, func(v *core.SessionView) { v.Ended = true }),
	)
	if got := s.Sessions[session]; got.Role != port.SessionKindReviewer || !got.Ended {
		t.Errorf("replaced session = %+v", got)
	}
}

// TestWithSessionRun checks that a run is in progress by default, becomes the
// session's latest run, takes edits, and that an unknown session is a bug of
// the test.
func TestWithSessionRun(t *testing.T) {
	later := now.Add(time.Hour)
	s := coretest.NewSnapshot(project, now,
		coretest.WithSession(session, port.SessionKindEngineer, unitRef),
		coretest.WithSessionRun(session, run),
	)
	r := s.Runs[run]
	if r == nil || r.ID != run || r.Session != session || r.Ended || r.Outcome != nil {
		t.Fatalf("run = %+v", r)
	}
	if got := s.Sessions[session].Latest; got != run {
		t.Errorf("latest run %q, want %q", got, run)
	}
	second := ids.RunID("0190a0b2-0000-7000-8000-000000000016")
	s = coretest.NewSnapshot(project, now,
		coretest.WithSession(session, port.SessionKindEngineer, unitRef),
		coretest.WithSessionRun(session, run, func(r *core.RunView) { r.Ended = true }),
		coretest.WithSessionRun(session, second, func(r *core.RunView) { r.StartedAt = later; r.StopAsked = true }),
	)
	if !s.Runs[run].Ended || !s.Runs[second].StopAsked || !s.Runs[second].StartedAt.Equal(later) {
		t.Errorf("edits not applied: %+v, %+v", s.Runs[run], s.Runs[second])
	}
	if got := s.Sessions[session].Latest; got != second {
		t.Errorf("latest run %q, want the last added %q", got, second)
	}
	defer func() {
		if recover() == nil {
			t.Error("no panic for a run of a session the snapshot lacks")
		}
	}()
	coretest.WithSessionRun(session, run)(coretest.NewSnapshot(project, now))
}

// TestWithAction checks that an action record is added under its key, that a
// later one with the same key replaces it, and that a snapshot built without
// one has an empty map.
func TestWithAction(t *testing.T) {
	key := ids.IdempotencyKey("start-engineer/unit-1/1")
	ref := core.ActionRef{Kind: core.ActionStartEngineer, Key: key, Object: unitRef}
	if s := coretest.NewSnapshot(project, now); s.Actions == nil || len(s.Actions) != 0 {
		t.Errorf("actions of a bare snapshot = %#v", s.Actions)
	}
	s := coretest.NewSnapshot(project, now,
		coretest.WithAction(core.ActionView{Ref: ref, For: "plan-2"}),
		coretest.WithAction(core.ActionView{Ref: ref, For: "plan-3", Status: core.StatusDone, Finished: true}),
	)
	want := &core.ActionView{Ref: ref, For: "plan-3", Status: core.StatusDone, Finished: true}
	if got := s.Actions[key]; got == nil || *got != *want {
		t.Errorf("action = %+v, want %+v", got, want)
	}
}

// TestWithStall checks that a stall is added to the project's records, with
// the session taken from its run when the snapshot has it.
func TestWithStall(t *testing.T) {
	s := coretest.NewSnapshot(project, now,
		coretest.WithSession(session, port.SessionKindEngineer, unitRef),
		coretest.WithSessionRun(session, run),
		coretest.WithStall(core.StallView{Kind: flow.StallNoValidResult, Object: unitRef, Run: run, Since: now}),
		coretest.WithStall(core.StallView{Kind: flow.StallImpossible, Object: unitRef, Since: now}),
	)
	got := s.ProjectView.Stalls
	if len(got) != 2 || got[0].Session != session || got[1].Session != "" || got[0].Kind != flow.StallNoValidResult {
		t.Errorf("stalls = %+v", got)
	}
}

// TestWithWorktree checks that the option replaces the worktree record the
// unit's state filled in, keeps the state, and leaves the default units as
// they are.
func TestWithWorktree(t *testing.T) {
	at := now
	r := core.WorktreeRecord{
		Needed: true, Ready: true, StartCommit: coretest.StartCommit, Path: ".workflow/units/u/worktree",
		Branch: "unit/u", RequestedBy: core.WorktreeByEngineer, PreparedAt: &at,
	}
	for _, state := range []flow.UnitState{flow.UnitAwaitingStart, flow.UnitImplementing, flow.UnitApproved} {
		s := coretest.NewSnapshot(project, now, coretest.WithUnit(unit, state, coretest.WithWorktree(r)))
		if got := s.Units[unit].Flow.Worktree; got == nil || !reflect.DeepEqual(*got, r) {
			t.Errorf("%s: worktree %+v, want %+v", state, got, r)
		}
		if got, err := s.UnitState(unit); err != nil || got != state {
			t.Errorf("%s: UnitState = %q, %v", state, got, err)
		}
	}
	if w := coretest.NewSnapshot(project, now, coretest.WithUnit(unit, flow.UnitImplementing)).Units[unit].Flow.Worktree; w != nil {
		t.Errorf("default implementing unit has worktree %+v", w)
	}
}

// TestUnitApprovedDefaults checks that the default approved unit has an issue
// and a ready worktree, as a unit whose hand-over is next has, and still
// derives approved.
func TestUnitApprovedDefaults(t *testing.T) {
	s := coretest.NewSnapshot(project, now, coretest.WithUnit(unit, flow.UnitApproved))
	u := s.Units[unit]
	if u.Ledger.Issue == nil || u.Flow.Worktree == nil || !u.Flow.Worktree.Ready || u.Flow.Worktree.StartCommit == "" {
		t.Errorf("issue %+v, worktree %+v; want an issue and a ready worktree", u.Ledger.Issue, u.Flow.Worktree)
	}
	if u.Ledger.OnTrain || u.Flow.Train != nil {
		t.Errorf("approved unit is on train: %+v", u.Flow.Train)
	}
	if got, err := s.UnitState(unit); err != nil || got != flow.UnitApproved {
		t.Errorf("UnitState = %q, %v; want %q", got, err, flow.UnitApproved)
	}
}

// TestWithBatch checks that a batch is added to the project's batches, that a
// later batch with the same number replaces the earlier one, and that an
// invalid batch panics.
func TestWithBatch(t *testing.T) {
	b1 := core.Batch{No: 1, Task: task, Stage: flow.BatchValidating, Members: []flow.BatchUnit{{Unit: unit, Version: 2}}, Since: now}
	b2 := core.Batch{No: 2, Task: task, Stage: flow.BatchCollating, Since: now}
	b1c := b1
	b1c.Stage = flow.BatchPassed
	s := coretest.NewSnapshot(project, now, coretest.WithBatch(b1), coretest.WithBatch(b2), coretest.WithBatch(b1c))
	got := s.ProjectView.Batches
	if len(got) != 2 || got[0].No != 1 || got[0].Stage != flow.BatchPassed || got[1].No != 2 {
		t.Errorf("Batches = %+v, want batch 1 replaced and batch 2 kept, in order", got)
	}
	for name, b := range map[string]core.Batch{
		"no number": {Task: task, Stage: flow.BatchValidating},
		"bad stage": {No: 1, Task: task, Stage: "unknown"},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("WithBatch did not panic")
				}
			}()
			coretest.NewSnapshot(project, now, coretest.WithBatch(b))
		})
	}
}

// TestWithDispatcherEntry checks that an entry joins the queue in order, that
// one with the same number is replaced, and that an invalid one panics.
func TestWithDispatcherEntry(t *testing.T) {
	e1 := core.DispatcherEntry{No: 1, Kind: flow.DispatcherCollation, Batches: []int64{1}, Since: now}
	e2 := core.DispatcherEntry{No: 2, Kind: flow.DispatcherFaultInvestigation, Branch: "main", Since: now}
	e1r := e1
	e1r.Running = true
	e1r.Session = session
	s := coretest.NewSnapshot(project, now, coretest.WithDispatcherEntry(e1), coretest.WithDispatcherEntry(e2), coretest.WithDispatcherEntry(e1r))
	got := s.ProjectView.DispatcherQueue
	if len(got) != 2 || got[0].No != 1 || !got[0].Running || got[1].No != 2 {
		t.Errorf("DispatcherQueue = %+v, want entry 1 replaced and entry 2 kept, in order", got)
	}
	defer func() {
		if recover() == nil {
			t.Error("WithDispatcherEntry of an invalid kind did not panic")
		}
	}()
	coretest.NewSnapshot(project, now, coretest.WithDispatcherEntry(core.DispatcherEntry{No: 3, Kind: "other"}))
}

// TestWithHeldDelivery checks that a held delivery is listed in the project's
// view, and that one that is not held, or is held for no plan change,
// panics.
func TestWithHeldDelivery(t *testing.T) {
	h := core.HeldDelivery{
		Owner:    core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)},
		Delivery: core.Delivery{Kind: core.DeliveryAnswer, Ref: "q-1", Session: session, Held: true, HeldFor: "changes"},
	}
	s := coretest.NewSnapshot(project, now, coretest.WithHeldDelivery(h))
	if got := s.ProjectView.Held; len(got) != 1 || got[0] != h {
		t.Errorf("Held = %+v, want %+v", got, h)
	}
	for name, edit := range map[string]func(*core.HeldDelivery){
		"not held":    func(h *core.HeldDelivery) { h.Delivery.Held = false },
		"no text":     func(h *core.HeldDelivery) { h.Delivery.HeldFor = "" },
		"bad owner":   func(h *core.HeldDelivery) { h.Owner = core.ObjectRef{Kind: core.ObjectProject} },
		"not answers": func(h *core.HeldDelivery) { h.Delivery.Kind = core.DeliveryWords },
	} {
		t.Run(name, func(t *testing.T) {
			bad := h
			edit(&bad)
			defer func() {
				if recover() == nil {
					t.Error("WithHeldDelivery did not panic")
				}
			}()
			coretest.NewSnapshot(project, now, coretest.WithHeldDelivery(bad))
		})
	}
}

// TestHoldOf checks that a hold added to a unit or a task reads back with its
// reason and mark, and that it changes neither state.
func TestHoldOf(t *testing.T) {
	mark := core.HoldMark{Report: 7, ReReview: true}
	s := coretest.NewSnapshot(project, now,
		coretest.WithUnit(unit, flow.UnitImplementing,
			coretest.HoldOf(flow.HoldHalted, mark), coretest.HoldOf(flow.HoldAwaitingReReview, core.HoldMark{})),
		coretest.WithTask(task, flow.TaskAwaitingUnits, coretest.TaskHoldOf(flow.HoldHalted)),
	)
	u := s.Units[unit]
	if len(u.Ledger.Holds) != 2 || u.Ledger.Holds[0].ID == u.Ledger.Holds[1].ID {
		t.Fatalf("holds = %+v, want two with different identifiers", u.Ledger.Holds)
	}
	h := u.Ledger.Holds[0]
	if h.Reason != string(flow.HoldHalted) || h.Item != unit || h.ReleasedAt != nil {
		t.Errorf("hold = %+v", h)
	}
	if got := u.Flow.Engine.Holds[h.ID]; !reflect.DeepEqual(got, mark) {
		t.Errorf("mark = %+v, want %+v", got, mark)
	}
	if st, err := s.UnitState(unit); err != nil || st != flow.UnitImplementing {
		t.Errorf("unit state %q, %v", st, err)
	}
	th := s.Tasks[task].Ledger.Holds
	if len(th) != 1 || th[0].Reason != string(flow.HoldHalted) || th[0].Item != task || th[0].ReleasedAt != nil {
		t.Errorf("task holds = %+v", th)
	}
	if st, err := s.TaskState(task); err != nil || st != flow.TaskAwaitingUnits {
		t.Errorf("task state %q, %v", st, err)
	}
}

// TestPausedProject checks the project pause and dispatch stop options.
func TestPausedProject(t *testing.T) {
	since := now.Add(-time.Hour)
	s := coretest.NewSnapshot(project, now,
		coretest.PausedProject(since), coretest.WithDispatchStop(flow.DispatchStopUsageLimit))
	if p := s.ProjectView.PausedSince; p == nil || !p.Equal(since) {
		t.Errorf("PausedSince = %v, want %v", p, since)
	}
	ds := s.ProjectView.DispatchStops
	if len(ds) != 1 || ds[0].Reason != flow.DispatchStopUsageLimit || !ds[0].Since.Equal(now) || ds[0].RetryAt != nil {
		t.Errorf("DispatchStops = %+v", ds)
	}
}

const (
	grantA       = flow.GrantID("0190a0b2-0000-7000-8000-000000000021")
	grantB       = flow.GrantID("0190a0b2-0000-7000-8000-000000000022")
	instructionA = flow.InstructionID("0190a0b2-0000-7000-8000-000000000023")
	instructionB = flow.InstructionID("0190a0b2-0000-7000-8000-000000000024")
)

// TestWithGrant checks that grants join the project's list in order, that a
// later grant with the same id replaces the earlier one, and that a grant
// without a valid id panics.
func TestWithGrant(t *testing.T) {
	until := now.Add(time.Hour)
	g1 := core.GrantRecord{ID: grantA, Until: &until, Credentials: []string{"NPM_TOKEN"}}
	g2 := core.GrantRecord{ID: grantB}
	g1r := g1
	g1r.Revoked = true
	s := coretest.NewSnapshot(project, now, coretest.WithGrant(g1), coretest.WithGrant(g2), coretest.WithGrant(g1r))
	if got, want := s.ProjectView.Grants, []core.GrantRecord{g1r, g2}; !reflect.DeepEqual(got, want) {
		t.Errorf("Grants = %+v, want %+v", got, want)
	}
	for _, id := range []flow.GrantID{"", "grant-1"} {
		t.Run(string(id), func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Errorf("WithGrant of id %q did not panic", id)
				}
			}()
			coretest.NewSnapshot(project, now, coretest.WithGrant(core.GrantRecord{ID: id}))
		})
	}
}

// TestWithInstruction checks that instructions join the project's list in
// order, that a later one with the same id replaces the earlier one, and that
// one without a valid id panics.
func TestWithInstruction(t *testing.T) {
	i1, i2 := core.InstructionRecord{ID: instructionA}, core.InstructionRecord{ID: instructionB}
	i1d := core.InstructionRecord{ID: instructionA, Deleted: true}
	s := coretest.NewSnapshot(project, now, coretest.WithInstruction(i1), coretest.WithInstruction(i2), coretest.WithInstruction(i1d))
	if got, want := s.ProjectView.Instructions, []core.InstructionRecord{i1d, i2}; !reflect.DeepEqual(got, want) {
		t.Errorf("Instructions = %+v, want %+v", got, want)
	}
	for _, id := range []flow.InstructionID{"", "instruction-1"} {
		t.Run(string(id), func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Errorf("WithInstruction of id %q did not panic", id)
				}
			}()
			coretest.NewSnapshot(project, now, coretest.WithInstruction(core.InstructionRecord{ID: id}))
		})
	}
}

// TestWithProjectAction checks that unfinished actions about the project join
// its list in order, that a later one with the same key replaces the earlier
// one, and that an invalid, advancing or other object's action panics.
func TestWithProjectAction(t *testing.T) {
	onProject := core.ObjectRef{Kind: core.ObjectProject}
	suspend := core.ActionRef{Kind: core.ActionSuspendProjectSandbox, Key: "suspend-1", Object: onProject}
	fetch := core.ActionRef{Kind: core.ActionFetchTargetBranch, Key: "fetch-1", Object: onProject}
	rebuild := core.ActionRef{Kind: core.ActionRebuildProjectSandbox, Key: "suspend-1", Object: onProject}
	s := coretest.NewSnapshot(project, now,
		coretest.WithProjectAction(suspend), coretest.WithProjectAction(fetch), coretest.WithProjectAction(rebuild))
	if got, want := s.ProjectView.Unfinished, []core.ActionRef{rebuild, fetch}; !reflect.DeepEqual(got, want) {
		t.Errorf("Unfinished = %+v, want %+v", got, want)
	}
	for name, a := range map[string]core.ActionRef{
		"invalid kind":   {Kind: "no-such-kind", Key: "k-1", Object: onProject},
		"advancing":      {Kind: core.ActionStartDispatcher, Key: "k-2", Object: onProject},
		"another object": {Kind: core.ActionPrepareWorktree, Key: "k-3", Object: unitRef},
		"no key":         {Kind: core.ActionSetObservation, Object: onProject},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("WithProjectAction did not panic")
				}
			}()
			coretest.NewSnapshot(project, now, coretest.WithProjectAction(a))
		})
	}
}
