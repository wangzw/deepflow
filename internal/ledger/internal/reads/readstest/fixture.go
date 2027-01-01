package readstest

import (
	"fmt"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// The projects of the fixture.
const (
	ProjectA ids.ProjectID = "00000000-0000-7000-8000-010000000001"
	ProjectB ids.ProjectID = "00000000-0000-7000-8000-010000000002"
)

// The origins of the fixture's tasks.
const (
	RequirementA ids.RequirementID = "00000000-0000-7000-8000-020000000001"
	RequirementB ids.RequirementID = "00000000-0000-7000-8000-020000000002"
	ReportA      ids.ReportID      = "00000000-0000-7000-8000-030000000001"
)

// The items of the fixture, in the order they were created.
const (
	// TaskA is project A's open task, of RequirementA.
	TaskA ids.ItemID = "00000000-0000-7000-8000-040000000001"
	// UnitReturned, under TaskA, started; its plan has versions 1 (current)
	// and 2, and SubmissionReturned was returned with IssueOpen and
	// IssueRejected. Its started event was corrected.
	UnitReturned ids.ItemID = "00000000-0000-7000-8000-040000000002"
	// WorkItemCompleted and WorkItemStarted are UnitReturned's work items.
	WorkItemCompleted ids.ItemID = "00000000-0000-7000-8000-040000000003"
	WorkItemStarted   ids.ItemID = "00000000-0000-7000-8000-040000000004"
	// UnitLanded, under TaskA, landed after SubmissionApproved was approved;
	// its issue-linked event was deleted.
	UnitLanded ids.ItemID = "00000000-0000-7000-8000-040000000005"
	// UnitCancelled, under TaskA, was cancelled.
	UnitCancelled ids.ItemID = "00000000-0000-7000-8000-040000000006"
	// UnitBlocked, under TaskA, is registered and may not start: it depends
	// on UnitStartedB, which has not landed, and HoldOpen is on it.
	UnitBlocked ids.ItemID = "00000000-0000-7000-8000-040000000007"
	// TaskEnded is project A's completed task, of ReportA.
	TaskEnded ids.ItemID = "00000000-0000-7000-8000-040000000008"
	// UnitOfEndedTask, under TaskEnded, landed; it waits for UnitCancelled,
	// which will never end in a landing.
	UnitOfEndedTask ids.ItemID = "00000000-0000-7000-8000-040000000009"
	// TaskB is project B's open task, of RequirementB.
	TaskB ids.ItemID = "00000000-0000-7000-8000-040000000010"
	// UnitStartedB, under TaskB, started.
	UnitStartedB ids.ItemID = "00000000-0000-7000-8000-040000000011"
	// UnitStartableB, under TaskB, is registered and all its conditions to
	// start hold. Its issue-linked event has UnitLanded's deleted one as its
	// cause.
	UnitStartableB ids.ItemID = "00000000-0000-7000-8000-040000000012"
	// UnitApprovedReturned, under TaskB, started; ApprovalBeforeReturn
	// approved SubmissionApprovedReturned, which a review then returned.
	UnitApprovedReturned ids.ItemID = "00000000-0000-7000-8000-040000000013"
	// UnitReworkedApproved, under TaskB, started; a rework followed
	// SubmissionReworked, which ApprovalAfterRework then approved.
	UnitReworkedApproved ids.ItemID = "00000000-0000-7000-8000-040000000014"
)

// The holds of the fixture.
const (
	// HoldOpen is on UnitBlocked and awaits PendingBlocker.
	HoldOpen ids.HoldID = "00000000-0000-7000-8000-060000000001"
	// HoldNaming is on UnitStartedB and names UnitReturned.
	HoldNaming ids.HoldID = "00000000-0000-7000-8000-060000000002"
	// HoldReleased was on UnitReturned, naming UnitStartedB.
	HoldReleased ids.HoldID = "00000000-0000-7000-8000-060000000003"
)

// The submissions and the approvals of the fixture.
const (
	SubmissionReturned         ids.SubmissionID = "00000000-0000-7000-8000-070000000001"
	SubmissionApproved         ids.SubmissionID = "00000000-0000-7000-8000-070000000002"
	SubmissionApprovedReturned ids.SubmissionID = "00000000-0000-7000-8000-070000000003"
	SubmissionReworked         ids.SubmissionID = "00000000-0000-7000-8000-070000000004"
	ApprovalLanded             ids.ApprovalID   = "00000000-0000-7000-8000-080000000001"
	ApprovalBeforeReturn       ids.ApprovalID   = "00000000-0000-7000-8000-080000000002"
	ApprovalAfterRework        ids.ApprovalID   = "00000000-0000-7000-8000-080000000003"
)

// The review issues of SubmissionReturned's return; DecisionRejects rejects
// IssueRejected.
const (
	IssueOpen     = "issue-1"
	IssueRejected = "issue-2"
)

// The decisions of the fixture.
const (
	// DecisionRejects, a session's on UnitReturned, rejects IssueRejected.
	DecisionRejects ids.DecisionID = "00000000-0000-7000-8000-090000000001"
	// DecisionUser, the user's on UnitBlocked, rests on PendingAnswered and
	// was corrected.
	DecisionUser ids.DecisionID = "00000000-0000-7000-8000-090000000002"
	// DecisionProject, a session's, belongs to project A only.
	DecisionProject ids.DecisionID = "00000000-0000-7000-8000-090000000003"
	// DecisionB, a session's, is on UnitStartedB.
	DecisionB ids.DecisionID = "00000000-0000-7000-8000-090000000004"
)

// The pending items of the fixture.
const (
	// PendingBlocker, about UnitBlocked, is not answered.
	PendingBlocker ids.PendingID = "00000000-0000-7000-8000-0a0000000001"
	// PendingAnswered, about UnitBlocked, is answered.
	PendingAnswered ids.PendingID = "00000000-0000-7000-8000-0a0000000002"
	// PendingWithdrawn, about UnitStartableB, was withdrawn.
	PendingWithdrawn ids.PendingID = "00000000-0000-7000-8000-0a0000000003"
	// PendingProject, about project A's target branch, is not answered and
	// has a note.
	PendingProject ids.PendingID = "00000000-0000-7000-8000-0a0000000004"
)

// RunA is the run that registered DecisionRejects and raised PendingBlocker.
const RunA ids.RunID = "00000000-0000-7000-8000-0b0000000001"

var (
	start  = time.Date(2026, time.April, 1, 8, 0, 0, 0, time.UTC)
	engine = ledger.Registrant{Kind: ledger.RegistrantKindEngine}
	run    = ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: RunA}
	user   = ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "control-1"}
)

// Fixture returns a new Book of one tenant's ledger with the records named
// above. Records are registered one minute apart from 2026-04-01 08:00 UTC in
// the order of their identifiers, which ascend within each kind. Every call
// returns an equal Book that shares nothing with the Books of other calls.
func Fixture() *model.Book {
	f := &builder{book: emptyBook(), now: start}
	f.task(TaskA, ProjectA, ledger.Origin{Requirement: RequirementA})
	f.unit(UnitReturned, TaskA)
	f.workItem(WorkItemCompleted, UnitReturned, "W1")
	f.workItem(WorkItemStarted, UnitReturned, "W2")
	f.unit(UnitLanded, TaskA)
	f.unit(UnitCancelled, TaskA)
	f.unit(UnitBlocked, TaskA)
	f.task(TaskEnded, ProjectA, ledger.Origin{Report: ReportA})
	f.unit(UnitOfEndedTask, TaskEnded)
	f.task(TaskB, ProjectB, ledger.Origin{Requirement: RequirementB})
	f.unit(UnitStartedB, TaskB)
	f.unit(UnitStartableB, TaskB)

	f.plan(TaskA, 1, true)
	f.plan(UnitReturned, 1, true)
	started := f.event(UnitReturned, ledger.Started{}, "plan accepted")
	f.event(WorkItemCompleted, ledger.Started{}, "")
	f.event(WorkItemCompleted, ledger.Completed{}, "reported done")
	f.event(WorkItemStarted, ledger.Started{}, "")
	f.submit(UnitReturned, SubmissionReturned)
	f.event(UnitReturned, ledger.Returned{
		Submission: SubmissionReturned, ReturnKind: ledger.ReturnKindReview,
		Issues: []ledger.ReviewIssue{
			{ID: IssueOpen, Owner: ledger.IssueOwnerImplementation, Text: "A test is missing."},
			{ID: IssueRejected, Owner: ledger.IssueOwnerPlan, Text: "The plan is too broad."},
		},
	}, "review found issues")
	f.plan(UnitReturned, 2, false)

	f.plan(UnitLanded, 1, true)
	f.event(UnitLanded, ledger.Started{}, "")
	linked := f.event(UnitLanded, ledger.IssueLinked{Issue: ledger.IssueRef{
		Ref: "issue-ref-5", Link: "https://example.invalid/issues/5",
	}}, "")
	f.submit(UnitLanded, SubmissionApproved)
	f.event(UnitLanded, ledger.Approved{Submission: SubmissionApproved, Approval: ApprovalLanded}, "")
	f.event(UnitLanded, ledger.Boarded{TargetBranch: "main", Segment: "segment-1", Base: "base-1", Tip: "tip-1"}, "")
	f.event(UnitLanded, ledger.Landed{Base: "base-1", Tip: "tip-1", Size: &ledger.ChangeSize{Files: 2, CodeAdded: 10}}, "")
	f.event(UnitCancelled, ledger.Cancelled{}, "no longer needed")
	f.event(UnitOfEndedTask, ledger.Started{}, "")
	f.event(UnitOfEndedTask, ledger.Landed{Base: "base-2", Tip: "tip-2", Size: &ledger.ChangeSize{Files: 1}}, "")
	f.event(TaskEnded, ledger.NoMoreUnits{}, "scope covered")
	f.event(TaskEnded, ledger.VerificationPassed{Grounds: "checks passed"}, "")
	f.event(TaskEnded, ledger.Completed{}, "verified")
	f.plan(UnitBlocked, 1, true)
	f.plan(UnitStartedB, 1, true)
	f.event(UnitStartedB, ledger.Started{}, "")
	f.plan(UnitStartableB, 1, true)
	caused := f.event(UnitStartableB, ledger.IssueLinked{Issue: ledger.IssueRef{
		Ref: "issue-ref-6", Link: "https://example.invalid/issues/6",
	}}, "")
	f.change(caused, func(e *ledger.EventRecord) {
		e.By.Cause = ledger.Cause{Kind: ledger.CauseKindEvent, Event: linked.ID}
	})
	f.change(linked, func(e *ledger.EventRecord) {
		e.Deleted = &ledger.Deletion{At: f.tick(), By: engine, Reason: "linked to the wrong issue"}
	})
	f.change(started, func(e *ledger.EventRecord) {
		old := e.By.Reason
		e.By.Reason = "version 1 of the plan was accepted"
		e.Corrections = []ledger.CorrectionRecord{{
			At: f.tick(), By: engine, Reason: "reason was unclear", Event: &ledger.EventFix{Reason: &old},
		}}
	})

	f.constraint(dependency(UnitBlocked, UnitLanded, ledger.UntilLanded), false)
	f.constraint(dependency(UnitBlocked, TaskEnded, ledger.UntilCompleted), false)
	f.constraint(dependency(UnitBlocked, UnitStartedB, ledger.UntilLanded), false)
	f.constraint(dependency(UnitBlocked, UnitCancelled, ledger.UntilLanded), true)
	f.constraint(dependency(UnitStartableB, WorkItemCompleted, ledger.UntilCompleted), false)
	f.constraint(wait(UnitStartableB, UnitLanded), false)
	f.constraint(wait(UnitStartableB, UnitReturned), true)

	f.pending(PendingBlocker, ledger.PendingSubject{Project: ProjectA, Item: UnitBlocked}, run)
	f.pending(PendingAnswered, ledger.PendingSubject{Project: ProjectA, Item: UnitBlocked}, engine)
	edit(f.book.Pendings, PendingAnswered, func(p *ledger.PendingRecord) {
		p.Answer = &ledger.PendingAnswer{At: f.tick(), Text: "Go ahead.", By: user}
	})
	f.pending(PendingWithdrawn, ledger.PendingSubject{Project: ProjectB, Item: UnitStartableB}, engine)
	edit(f.book.Pendings, PendingWithdrawn, func(p *ledger.PendingRecord) {
		p.Withdrawn = &ledger.Removal{At: f.tick(), By: engine, Reason: "resolved elsewhere"}
	})
	f.pending(PendingProject, ledger.PendingSubject{Project: ProjectA, TargetBranch: "release"}, engine)
	edit(f.book.Pendings, PendingProject, func(p *ledger.PendingRecord) {
		p.Notes = []ledger.PendingNote{{At: f.tick(), Text: "Still waiting for the branch."}}
	})

	f.hold(HoldOpen, UnitBlocked, "", ledger.HoldAwaiting{Pending: PendingBlocker})
	f.hold(HoldNaming, UnitStartedB, UnitReturned, ledger.HoldAwaiting{Change: "counterpart-approved"})
	f.hold(HoldReleased, UnitReturned, UnitStartedB, ledger.HoldAwaiting{Change: "counterpart-landed"})
	edit(f.book.Holds, HoldReleased, func(h *ledger.HoldRecord) {
		h.Released = &ledger.Removal{At: f.tick(), By: engine, Reason: "counterpart landed"}
	})

	f.decision(DecisionRejects, ProjectA, UnitReturned, ledger.DecisionSourceSession, run)
	edit(f.book.Decisions, DecisionRejects, func(d *ledger.DecisionRecord) { d.RejectedIssues = []string{IssueRejected} })
	f.decision(DecisionUser, ProjectA, UnitBlocked, ledger.DecisionSourceUser, user)
	edit(f.book.Decisions, DecisionUser, func(d *ledger.DecisionRecord) {
		old := d.Rationale
		d.Basis, d.Rationale = &ledger.Basis{Pending: PendingAnswered}, "The user chose it."
		d.Corrections = []ledger.CorrectionRecord{{
			At: f.tick(), By: user, Reason: "rationale was wrong", Decision: &ledger.DecisionFix{Rationale: &old},
		}}
	})
	f.decision(DecisionProject, ProjectA, "", ledger.DecisionSourceSession, engine)
	f.decision(DecisionB, ProjectB, UnitStartedB, ledger.DecisionSourceSession, engine)
	f.constraint(wait(UnitOfEndedTask, UnitCancelled), false)

	f.unit(UnitApprovedReturned, TaskB)
	f.plan(UnitApprovedReturned, 1, true)
	f.event(UnitApprovedReturned, ledger.Started{}, "")
	f.submit(UnitApprovedReturned, SubmissionApprovedReturned)
	f.event(UnitApprovedReturned, ledger.Approved{
		Submission: SubmissionApprovedReturned, Approval: ApprovalBeforeReturn,
	}, "")
	f.event(UnitApprovedReturned, ledger.Returned{
		Submission: SubmissionApprovedReturned, ReturnKind: ledger.ReturnKindReview,
		Issues: []ledger.ReviewIssue{{ID: "issue-3", Owner: ledger.IssueOwnerImplementation, Text: "A check fails."}},
	}, "review found issues")
	f.unit(UnitReworkedApproved, TaskB)
	f.plan(UnitReworkedApproved, 1, true)
	f.event(UnitReworkedApproved, ledger.Started{}, "")
	f.submit(UnitReworkedApproved, SubmissionReworked)
	f.event(UnitReworkedApproved, ledger.Reworked{}, "")
	f.event(UnitReworkedApproved, ledger.Approved{Submission: SubmissionReworked, Approval: ApprovalAfterRework}, "")
	return f.book
}

// edit applies fn to the record of m under k.
func edit[K comparable, V any](m map[K]V, k K, fn func(*V)) {
	v := m[k]
	fn(&v)
	m[k] = v
}

// builder registers records in a Book, each one minute after the one before.
type builder struct {
	book   *model.Book
	now    time.Time
	events int
}

func emptyBook() *model.Book {
	return &model.Book{
		Items:        map[ids.ItemID]ledger.ItemRecord{},
		Events:       map[ids.ItemID][]ledger.EventRecord{},
		Holds:        map[ids.HoldID]ledger.HoldRecord{},
		PlanVersions: map[ids.ItemID][]ledger.PlanVersionRecord{},
		Submissions:  map[ids.SubmissionID]ledger.SubmissionRecord{},
		Decisions:    map[ids.DecisionID]ledger.DecisionRecord{},
		Pendings:     map[ids.PendingID]ledger.PendingRecord{},
		Projects:     map[ids.ProjectID]bool{},
	}
}

func (f *builder) tick() time.Time {
	f.now = f.now.Add(time.Minute)
	return f.now
}

func (f *builder) item(rec ledger.ItemRecord) {
	created := f.event(rec.ID, ledger.Created{}, "requested")
	rec.Title, rec.CreatedAt, rec.CreatedBy = "Title of "+string(rec.ID), created.At, engine
	f.book.Items[rec.ID] = rec
}

func (f *builder) task(id ids.ItemID, project ids.ProjectID, origin ledger.Origin) {
	f.item(ledger.ItemRecord{
		ID: id, Kind: ledger.ItemTask, Project: project,
		Task: &ledger.TaskFields{Origin: origin, Scope: "scope", DoneCriteria: "done", TargetBranch: "main"},
	})
}

func (f *builder) unit(id, task ids.ItemID) {
	f.item(ledger.ItemRecord{
		ID: id, Kind: ledger.ItemUnit, Project: f.book.Items[task].Project, Parent: task,
		Unit: &ledger.UnitFields{Priority: ledger.PriorityNormal},
	})
}

func (f *builder) workItem(id, unit ids.ItemID, number string) {
	f.item(ledger.ItemRecord{
		ID: id, Kind: ledger.ItemWorkItem, Project: f.book.Items[unit].Project, Parent: unit,
		WorkItem: &ledger.WorkItemFields{Number: number},
	})
}

func (f *builder) event(item ids.ItemID, p ledger.Payload, reason string) ledger.EventRecord {
	f.events++
	e := ledger.EventRecord{
		ID:   ids.EventID(fmt.Sprintf("00000000-0000-7000-8000-05%010d", f.events)),
		Item: item, Seq: len(f.book.Events[item]) + 1, Kind: p.Kind(), Payload: p,
		By: ledger.By{Registrant: engine, Reason: reason}, At: f.tick(),
	}
	f.book.Events[item] = append(f.book.Events[item], e)
	return e
}

// change applies fn to the stored event e.
func (f *builder) change(e ledger.EventRecord, fn func(*ledger.EventRecord)) {
	fn(&f.book.Events[e.Item][e.Seq-1])
}

// plan registers version v of the item's plan, activating it when active.
func (f *builder) plan(item ids.ItemID, v int, active bool) {
	e := f.event(item, ledger.PlanRegistered{Version: v}, "")
	f.book.PlanVersions[item] = append(f.book.PlanVersions[item], ledger.PlanVersionRecord{
		Item: item, Version: v, CopyPath: fmt.Sprintf("plans/%s-v%d.md", item, v), Digest: fmt.Sprintf("digest-%d", v),
		ChangesCode: true, RegisteredAt: e.At, RegisteredBy: engine,
	})
	if active {
		f.event(item, ledger.PlanActivated{Version: v}, "")
	}
}

func (f *builder) submit(unit ids.ItemID, id ids.SubmissionID) {
	e := f.event(unit, ledger.Submitted{Submission: id}, "")
	f.book.Submissions[id] = ledger.SubmissionRecord{
		ID: id, Unit: unit, PlanVersion: 1, Commits: &ledger.CommitRange{Base: "base-1", Tip: "tip-1"},
		Size: &ledger.ChangeSize{Files: 2, CodeAdded: 10}, RegisteredAt: e.At, RegisteredBy: engine,
	}
}

func dependency(waiting, on ids.ItemID, until ledger.Until) ledger.ConstraintKey {
	return ledger.ConstraintKey{
		Kind: ledger.ConstraintDependency, Waiting: waiting, Counterpart: on, Until: until, Blocks: ledger.BlocksStart,
	}
}

func wait(waiting, counterpart ids.ItemID) ledger.ConstraintKey {
	return ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: waiting, Counterpart: counterpart}
}

// constraint registers the dependency or wait and, when removed, removes or
// cancels it a minute later.
func (f *builder) constraint(key ledger.ConstraintKey, removed bool) {
	c := ledger.ConstraintRecord{
		Key: key, Reason: "needs " + string(key.Counterpart), RegisteredAt: f.tick(), RegisteredBy: engine,
	}
	if removed {
		c.Removed = &ledger.Removal{At: f.tick(), By: engine, Reason: "no longer needed"}
	}
	f.book.Constraints = append(f.book.Constraints, c)
}

func (f *builder) pending(id ids.PendingID, subject ledger.PendingSubject, by ledger.Registrant) {
	f.book.Pendings[id] = ledger.PendingRecord{
		ID: id, Subject: subject, Kind: ledger.PendingKindBlocker, Raiser: by.Run, Stops: ledger.PendingStopsItem,
		Question: "May it go on?", Background: "It is blocked.", Options: []string{"yes", "no"},
		Recommendation: "yes", RaisedAt: f.tick(), By: ledger.By{Registrant: by},
	}
}

func (f *builder) hold(id ids.HoldID, item, counterpart ids.ItemID, awaiting ledger.HoldAwaiting) {
	f.book.Holds[id] = ledger.HoldRecord{
		ID: id, Item: item, Reason: "waiting", Detail: "held by the fixture", Counterpart: counterpart,
		Awaiting: awaiting, PlacedAt: f.tick(), PlacedBy: engine,
	}
}

func (f *builder) decision(
	id ids.DecisionID, project ids.ProjectID, item ids.ItemID, source ledger.DecisionSource, by ledger.Registrant,
) {
	f.book.Decisions[id] = ledger.DecisionRecord{
		ID: id, Project: project, Item: item, Source: source, Question: "Which way?", Options: []string{"this", "that"},
		Choice: "this", Rationale: "It is simpler.", Undo: "Choose that.", RegisteredAt: f.tick(),
		By: ledger.By{Registrant: by},
	}
}
