// Package coretest builds snapshots and inputs for the tests of flow's
// decision units, so a table case does not assemble them by hand.
//
// NewSnapshot returns a snapshot of one project built from options:
//
//   - WithUnit(id, state, edits...) adds a unit whose ledger values and flow
//     records make Snapshot.UnitState return state and can occur together: a
//     started unit's engineer has received its current version, and an
//     approved unit has a ready worktree and an issue; edits are OfProject, OfTask, WithPriority, or any func(*core.UnitView).
//   - WithTask(id, state, edits...) adds a task that way for
//     Snapshot.TaskState, registered until it ends; edits are TaskOfProject
//     or any func(*core.TaskView).
//   - WithReport(id, progress, edits...) adds a cross-project report with the
//     progress; an edit is any func(*core.ReportView).
//   - WithProjectView(edit) edits the project's own state.
//   - WithBranch(name, state) adds a target branch's state.
//   - WithSession(id, role, object, edits...), WithSessionRun(session, run,
//     edits...) and WithStall(v) add a session, a run of it and a stall
//     record; WithAction(v) adds an action record.
//   - WithGrant(g), WithInstruction(in) and WithProjectAction(a) add a
//     grant, an instruction and an unfinished action about the project.
//
// The input constructors, one per source, are Control, Run, Question,
// ActionResult, Train, Ledger, External, Situation, AssistantRunEnded,
// Delivery and Timer. Each returns an input that passes Input.Validate when
// its arguments are valid; it takes the parts the input's identity depends on
// and fills the rest.
//
// The builders panic on an argument that is not a valid state or kind: a
// test that passes one has a bug of its own.
package coretest

import (
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Identifiers the builders use where a state needs one and the caller gave
// none.
const (
	Submission  = ids.SubmissionID("0190a0b2-0000-7000-8000-0000000000a1")
	Approval    = ids.ApprovalID("0190a0b2-0000-7000-8000-0000000000a2")
	Requirement = ids.RequirementID("0190a0b2-0000-7000-8000-0000000000a3")
	OtherUnit   = ids.ItemID("0190a0b2-0000-7000-8000-0000000000a4")
	OtherTask   = ids.ItemID("0190a0b2-0000-7000-8000-0000000000a5")
	Originator  = ids.ProjectID("0190a0b2-0000-7000-8000-0000000000a6")
	// Issue and StartCommit are the issue and the work branch start of a
	// unit handed to train.
	Issue       = "issue-1"
	StartCommit = port.Commit("0000000000000000000000000000000000000a07")
)

// Option adds one thing to the snapshot NewSnapshot builds.
type Option func(*core.Snapshot)

// NewSnapshot returns a snapshot of the project at now, with the options
// applied in order; a later option with the same identifier replaces an
// earlier one.
func NewSnapshot(project ids.ProjectID, now time.Time, opts ...Option) *core.Snapshot {
	s := &core.Snapshot{
		Project:  project,
		Now:      now,
		Units:    map[ids.ItemID]*core.UnitView{},
		Tasks:    map[ids.ItemID]*core.TaskView{},
		Reports:  map[ids.ReportID]*core.ReportView{},
		Branches: map[string]port.TargetBranchState{},
		Sessions: map[ids.SessionID]*core.SessionView{},
		Runs:     map[ids.RunID]*core.RunView{},
		Actions:  map[ids.IdempotencyKey]*core.ActionView{},
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// UnitEdit changes a unit after its state has been filled in.
type UnitEdit = func(*core.UnitView)

// OfProject moves the unit to another project, as a counterpart is.
func OfProject(p ids.ProjectID) UnitEdit {
	return func(u *core.UnitView) { u.Ledger.Project = p }
}

// OfTask sets the unit's task.
func OfTask(task ids.ItemID) UnitEdit {
	return func(u *core.UnitView) { u.Ledger.Task = task }
}

// WithPriority sets the unit's priority.
func WithPriority(p port.Priority) UnitEdit {
	return func(u *core.UnitView) { u.Ledger.Priority = p }
}

// WithUnit adds the unit id in the given state.
func WithUnit(id ids.ItemID, state flow.UnitState, edits ...UnitEdit) Option {
	return func(s *core.Snapshot) {
		u := &core.UnitView{Ledger: port.UnitValues{
			ID: id, Project: s.Project, Priority: port.PriorityNormal, Status: port.StatusStarted,
		}}
		fillUnit(u, state)
		for _, edit := range edits {
			edit(u)
		}
		s.Units[id] = u
	}
}

func fillUnit(u *core.UnitView, state flow.UnitState) {
	l := &u.Ledger
	current := func() {
		l.Current = 1
		l.Versions = []port.PlanVersion{{Version: 1, State: port.PlanVersionStateCurrent}}
	}
	start := func() {
		current()
		u.Flow.Engine.HandedPlanVersion = l.Current
	}
	// approve leaves the unit with what its hand-over needs, an issue and a
	// ready worktree, so its next step is the hand-over.
	approve := func() {
		l.ValidSubmission = Submission
		l.ValidApproval = &port.Approval{ID: Approval, Submission: Submission, At: time.Time{}.Add(time.Hour)}
		l.Issue = &port.IssueRef{Ref: Issue}
		u.Flow.Worktree = &core.WorktreeRecord{Needed: true, ChangesCode: true, Ready: true, StartCommit: StartCommit}
	}
	handOver := func() {
		l.OnTrain = true
		u.Flow.Train = &core.TrainRecord{
			Approval: Approval, Priority: l.Priority,
			Hold: core.TrainHoldNone, Unboard: core.UnboardNone, Worktree: core.WorktreeWithTrain,
		}
	}
	switch state {
	case flow.UnitAwaitingPlan:
		l.Status = port.StatusRegistered
	case flow.UnitPlanPending:
		l.Status = port.StatusRegistered
		l.Versions = []port.PlanVersion{{Version: 1, State: port.PlanVersionStatePending}}
	case flow.UnitAwaitingStart:
		l.Status = port.StatusRegistered
		current()
	case flow.UnitImplementing:
		start()
	case flow.UnitInReview:
		start()
		l.ValidSubmission = Submission
	case flow.UnitApproved:
		start()
		approve()
	case flow.UnitOnTrain:
		start()
		approve()
		handOver()
	case flow.UnitHandlingTrainReport:
		start()
		approve()
		handOver()
		u.Flow.Train.Worktree = core.WorktreeWithEngine
		u.Flow.Train.Open = &core.TrainReport{
			No: 1, Kind: port.ReportKindNeedsAuthor, Reason: port.ReportReasonReplayConflict,
			Step: core.ReportStepAwaitingEngineer, Counted: true,
		}
	case flow.UnitEnded:
		l.Status = port.StatusCompleted
	default:
		panic(fmt.Sprintf("coretest: unit state %q", state))
	}
}

// TaskEdit changes a task after its state has been filled in.
type TaskEdit = func(*core.TaskView)

// TaskOfProject moves the task to another project.
func TaskOfProject(p ids.ProjectID) TaskEdit {
	return func(t *core.TaskView) { t.Ledger.Project = p }
}

// WithTask adds the task id in the given state. A task in TaskAwaitingUnits
// holds one unit that has not ended (OtherUnit), one in TaskVerifying holds
// one that has.
func WithTask(id ids.ItemID, state flow.TaskState, edits ...TaskEdit) Option {
	return func(s *core.Snapshot) {
		t := &core.TaskView{Ledger: port.TaskValues{
			ID: id, Project: s.Project, Status: port.StatusRegistered,
			Origin: port.Origin{Requirement: Requirement},
		}}
		unit := func(status port.Status) {
			t.ArchitectReturned = true
			t.Ledger.Units = []port.ItemInfo{{ID: OtherUnit, Kind: port.ItemKindUnit, Project: t.Ledger.Project, Task: id, Status: status}}
		}
		switch state {
		case flow.TaskEnded:
			t.Ledger.Status = port.StatusCompleted
		case flow.TaskWithdrawing:
			t.RequirementWithdrawn = true
		case flow.TaskDecomposing:
		case flow.TaskAwaitingUnits:
			unit(port.StatusStarted)
		case flow.TaskVerifying:
			unit(port.StatusCompleted)
			t.Ledger.UnitsEnded = true
		default:
			panic(fmt.Sprintf("coretest: task state %q", state))
		}
		for _, edit := range edits {
			edit(t)
		}
		s.Tasks[id] = t
	}
}

// WithReport adds the cross-project report id with the progress.
func WithReport(id ids.ReportID, progress flow.ReportProgress, edits ...func(*core.ReportView)) Option {
	if !progress.Valid() {
		panic(fmt.Sprintf("coretest: report progress %q", progress))
	}
	return func(s *core.Snapshot) {
		r := &core.ReportView{
			ID: id, FromProject: Originator, FromTask: OtherTask,
			Content: "add an option", Progress: progress,
		}
		for _, edit := range edits {
			edit(r)
		}
		s.Reports[id] = r
	}
}

// WithProjectView edits the project's own state.
func WithProjectView(edit func(*core.ProjectView)) Option {
	return func(s *core.Snapshot) { edit(&s.ProjectView) }
}

// WithBranch adds the state of the target branch name.
func WithBranch(name string, state port.TargetBranchState) Option {
	return func(s *core.Snapshot) {
		state.Target = name
		s.Branches[name] = state
	}
}

// WithRun sets the state of the run of the unit's engineer or review session.
func WithRun(state flow.RunState) UnitEdit {
	return func(u *core.UnitView) { u.Flow.Run = state }
}

// WithWorktree gives the unit the worktree record r, in place of the one its
// state filled in.
func WithWorktree(r core.WorktreeRecord) UnitEdit {
	return func(u *core.UnitView) {
		w := r
		u.Flow.Worktree = &w
	}
}

// Advancing gives the unit an unfinished advancing action of the kind.
func Advancing(kind core.ActionKind) UnitEdit {
	return func(u *core.UnitView) {
		u.Flow.Advancing = &core.ActionRef{
			Kind: kind, Key: ids.IdempotencyKey("advancing-" + string(u.Ledger.ID)),
			Object: core.ObjectRef{Kind: core.ObjectUnit, ID: string(u.Ledger.ID)},
		}
	}
}

// UrgentOn makes the unit board urgently on the target branch; WithUrgent
// lists it in the project's state.
func UrgentOn(branch string) UnitEdit {
	return func(u *core.UnitView) { u.Flow.Engine.UrgentBranch = branch }
}

// WithUrgent lists the units as unfinished urgent units of the branch.
func WithUrgent(branch string, units ...ids.ItemID) Option {
	return WithProjectView(func(p *core.ProjectView) {
		if p.Urgent == nil {
			p.Urgent = map[string][]ids.ItemID{}
		}
		p.Urgent[branch] = append(p.Urgent[branch], units...)
	})
}

// WithFault puts the target branch in a fault at the step.
func WithFault(branch string, step core.FaultStep) Option {
	return WithProjectView(func(p *core.ProjectView) {
		if p.Faults == nil {
			p.Faults = map[string]core.FaultRecord{}
		}
		p.Faults[branch] = core.FaultRecord{Step: step}
	})
}

// DependsOn adds a dependency of the unit on the counterpart, which blocks
// its start until the counterpart is submitted.
func DependsOn(counterpart ids.ItemID) UnitEdit {
	return constraint(port.ConstraintKindDependency, counterpart)
}

// WaitsOn adds a wait of the unit on the counterpart.
func WaitsOn(counterpart ids.ItemID) UnitEdit {
	return constraint(port.ConstraintKindWait, counterpart)
}

func constraint(kind port.ConstraintKind, counterpart ids.ItemID) UnitEdit {
	return func(u *core.UnitView) {
		dv := port.DependencyValue{
			Dependency: port.Dependency{Kind: kind, Waiting: u.Ledger.ID, Counterpart: counterpart},
			Value:      port.ConstraintValueNotMet, CounterpartKind: port.ItemKindUnit, CounterpartProject: u.Ledger.Project,
		}
		if kind == port.ConstraintKindDependency {
			dv.Dependency.Until, dv.Dependency.Blocks = port.UntilSubmitted, port.BlocksStart
			u.Ledger.Dependencies = append(u.Ledger.Dependencies, dv)
			return
		}
		u.Ledger.Waits = append(u.Ledger.Waits, dv)
	}
}

// WorkItemDependsOn adds the open work item work to the unit, if it is not
// there, with a dependency of the work item on the counterpart.
func WorkItemDependsOn(work, counterpart ids.ItemID) UnitEdit {
	return func(u *core.UnitView) {
		if !slices.Contains(u.Ledger.OpenWorkItems, work) {
			u.Ledger.OpenWorkItems = append(u.Ledger.OpenWorkItems, work)
		}
		u.Ledger.WorkItemDependencies = append(u.Ledger.WorkItemDependencies, port.DependencyValue{
			Dependency: port.Dependency{
				Kind: port.ConstraintKindDependency, Waiting: work, Counterpart: counterpart,
				Until: port.UntilSubmitted, Blocks: port.BlocksStart,
			},
			Value: port.ConstraintValueNotMet, CounterpartKind: port.ItemKindUnit, CounterpartProject: u.Ledger.Project,
		})
	}
}

// HoldNaming adds a hold on the unit that names the counterpart, released or
// not.
func HoldNaming(counterpart ids.ItemID, released bool) UnitEdit {
	return func(u *core.UnitView) {
		h := port.Hold{ID: port.HoldID("hold-" + string(counterpart)), Item: u.Ledger.ID, Counterpart: counterpart}
		if released {
			h.ReleasedAt = &time.Time{}
		}
		u.Ledger.Holds = append(u.Ledger.Holds, h)
	}
}

// HoldOf adds an open hold of the reason on the unit, with mark as what the
// engine recorded about it. The hold's identifier is made from the reason and
// the number of holds the unit has.
func HoldOf(reason flow.HoldReason, mark core.HoldMark) UnitEdit {
	return func(u *core.UnitView) {
		id := port.HoldID(fmt.Sprintf("hold-%s-%d", reason, len(u.Ledger.Holds)))
		u.Ledger.Holds = append(u.Ledger.Holds, port.Hold{ID: id, Item: u.Ledger.ID, Reason: string(reason)})
		if u.Flow.Engine.Holds == nil {
			u.Flow.Engine.Holds = map[port.HoldID]core.HoldMark{}
		}
		u.Flow.Engine.Holds[id] = mark
	}
}

// TaskHoldOf adds an open hold of the reason on the task.
func TaskHoldOf(reason flow.HoldReason) TaskEdit {
	return func(t *core.TaskView) {
		id := port.HoldID(fmt.Sprintf("hold-%s-%d", reason, len(t.Ledger.Holds)))
		t.Ledger.Holds = append(t.Ledger.Holds, port.Hold{ID: id, Item: t.Ledger.ID, Reason: string(reason)})
	}
}

// PausedProject pauses the project from since.
func PausedProject(since time.Time) Option {
	return func(s *core.Snapshot) { s.ProjectView.PausedSince = &since }
}

// WithDispatchStop adds a stop of dispatch for the reason, begun at the
// snapshot's time with no retry time.
func WithDispatchStop(reason flow.DispatchStopReason) Option {
	return func(s *core.Snapshot) {
		s.ProjectView.DispatchStops = append(s.ProjectView.DispatchStops, core.DispatchStop{Reason: reason, Since: s.Now})
	}
}

// WithSession adds the session id of the role on the object, not ended and
// without a run; edits change it. A later option with the same identifier
// replaces it.
func WithSession(id ids.SessionID, role port.SessionKind, object core.ObjectRef, edits ...func(*core.SessionView)) Option {
	return func(s *core.Snapshot) {
		v := &core.SessionView{Role: role, Object: object}
		for _, edit := range edits {
			edit(v)
		}
		s.Sessions[id] = v
	}
}

// WithSessionRun adds the run id of the session, in progress and started at
// the snapshot's time; edits change it. The run becomes the session's latest
// run. It panics when the snapshot has no such session: the options must add
// the session first.
func WithSessionRun(session ids.SessionID, run ids.RunID, edits ...func(*core.RunView)) Option {
	return func(s *core.Snapshot) {
		sv := s.Sessions[session]
		if sv == nil {
			panic(fmt.Sprintf("coretest: run %s of session %s the snapshot lacks", run, session))
		}
		v := &core.RunView{ID: run, Session: session, StartedAt: s.Now}
		for _, edit := range edits {
			edit(v)
		}
		s.Runs[run] = v
		sv.Latest = run
	}
}

// WithAction adds the action record v under its key; a later one with the
// same key replaces it.
func WithAction(v core.ActionView) Option {
	return func(s *core.Snapshot) { s.Actions[v.Ref.Key] = &v }
}

// WithStall adds the stall record to the project's. A stall about a run whose
// session the snapshot has takes that session when it names none, so the
// session and its run are added first.
func WithStall(v core.StallView) Option {
	return func(s *core.Snapshot) {
		if r := s.Runs[v.Run]; v.Session == "" && r != nil {
			v.Session = r.Session
		}
		s.ProjectView.Stalls = append(s.ProjectView.Stalls, v)
	}
}

// WithBatch adds the batch b to the project's unsettled batches; a batch with
// the same number is replaced.
func WithBatch(b core.Batch) Option {
	if b.No <= 0 || !b.Stage.Valid() {
		panic(fmt.Sprintf("coretest: batch %d at stage %q", b.No, b.Stage))
	}
	return func(s *core.Snapshot) {
		s.ProjectView.Batches = upsert(s.ProjectView.Batches, b, func(x core.Batch) bool { return x.No == b.No })
	}
}

// WithDispatcherEntry adds e to the project's dispatcher queue; an entry
// with the same number is replaced.
func WithDispatcherEntry(e core.DispatcherEntry) Option {
	if e.No <= 0 || !e.Kind.Valid() {
		panic(fmt.Sprintf("coretest: dispatcher entry %d of kind %q", e.No, e.Kind))
	}
	return func(s *core.Snapshot) {
		s.ProjectView.DispatcherQueue = upsert(s.ProjectView.DispatcherQueue, e, func(x core.DispatcherEntry) bool { return x.No == e.No })
	}
}

// WithHeldDelivery adds h to the project's held deliveries. A held delivery
// is an answer of a unit's or task's session that waits for a plan change.
func WithHeldDelivery(h core.HeldDelivery) Option {
	d := h.Delivery
	ownerOK := h.Owner.Kind == core.ObjectUnit || h.Owner.Kind == core.ObjectTask
	if !ownerOK || d.Kind != core.DeliveryAnswer || !d.Held || d.HeldFor == "" {
		panic(fmt.Sprintf("coretest: held delivery %+v of %s", d, h.Owner.Kind))
	}
	return func(s *core.Snapshot) { s.ProjectView.Held = append(s.ProjectView.Held, h) }
}

// WithGrant adds g to the project's grants; a grant with the same id is
// replaced. It panics when g's id is not canonical identifier text.
func WithGrant(g core.GrantRecord) Option {
	if _, err := flow.ParseGrantID(string(g.ID)); err != nil {
		panic(fmt.Sprintf("coretest: grant id %q", g.ID))
	}
	return func(s *core.Snapshot) {
		s.ProjectView.Grants = upsert(s.ProjectView.Grants, g, func(x core.GrantRecord) bool { return x.ID == g.ID })
	}
}

// WithInstruction adds in to the project's instructions; an instruction with
// the same id is replaced. It panics when in's id is not canonical identifier
// text.
func WithInstruction(in core.InstructionRecord) Option {
	if _, err := flow.ParseInstructionID(string(in.ID)); err != nil {
		panic(fmt.Sprintf("coretest: instruction id %q", in.ID))
	}
	return func(s *core.Snapshot) {
		s.ProjectView.Instructions = upsert(s.ProjectView.Instructions, in,
			func(x core.InstructionRecord) bool { return x.ID == in.ID })
	}
}

// WithProjectAction adds a to the project's unfinished actions; an action
// with the same key is replaced. It panics when a's kind is not valid, is
// advancing or is not about the project, or a has no key.
func WithProjectAction(a core.ActionRef) Option {
	if !a.Kind.Valid() || a.Kind.Props().Advancing || a.Kind.Props().Object != core.ObjectProject ||
		a.Object != (core.ObjectRef{Kind: core.ObjectProject}) || a.Key == "" {
		panic(fmt.Sprintf("coretest: unfinished project action %+v", a))
	}
	return func(s *core.Snapshot) {
		s.ProjectView.Unfinished = upsert(s.ProjectView.Unfinished, a, func(x core.ActionRef) bool { return x.Key == a.Key })
	}
}

// upsert replaces the element of list that same finds with v, or appends v.
func upsert[T any](list []T, v T, same func(T) bool) []T {
	for i := range list {
		if same(list[i]) {
			list[i] = v
			return list
		}
	}
	return append(list, v)
}
