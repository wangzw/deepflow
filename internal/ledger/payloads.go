package ledger

import "github.com/wangzw/deepflow/internal/base/ids"

// Payload is the content of an event. Only the 22 event types of this package
// implement it, one per EventKind; inputs and records hold them as values,
// never as pointers. Identifiers the ledger assigns (Submitted.Submission,
// Approved.Approval, PlanRegistered.Version) are zero in inputs and set in
// records.
type Payload interface {
	// Kind returns the kind of event the payload belongs to.
	Kind() EventKind
	payload()
}

// Created is the payload of EventCreated; its reason is By.Reason.
type Created struct{}

// IssueLinked is the payload of EventIssueLinked.
type IssueLinked struct {
	Issue IssueRef
}

// PlanRegistered is the payload of EventPlanRegistered.
type PlanRegistered struct {
	Version int
}

// PlanActivated is the payload of EventPlanActivated.
type PlanActivated struct {
	Version int
}

// PlanFailed is the payload of EventPlanFailed.
type PlanFailed struct {
	Version int
	Failure PlanFailure
	Reason  string
}

// PlanInvalidated is the payload of EventPlanInvalidated.
type PlanInvalidated struct {
	Version      int
	Invalidation PlanInvalidation
}

// DependencyArranged is the payload of EventDependencyArranged: the dependency
// whose change in another project has been arranged.
type DependencyArranged struct {
	Dependency ConstraintKey
}

// Started is the payload of EventStarted; its reason is By.Reason.
type Started struct{}

// Submitted is the payload of EventSubmitted.
type Submitted struct {
	Submission ids.SubmissionID
}

// Returned is the payload of EventReturned: the submission returned, by a
// review or a re-review, and its issues.
type Returned struct {
	Submission ids.SubmissionID
	ReturnKind ReturnKind
	Issues     []ReviewIssue
}

// Approved is the payload of EventApproved.
type Approved struct {
	Submission ids.SubmissionID
	Approval   ids.ApprovalID
}

// Reworked is the payload of EventReworked. Report is the number of the train
// report that caused the rework, 0 when none did.
type Reworked struct {
	Report int64
}

// Boarded is the payload of EventBoarded: the target branch and the merge
// segment with its base and tip.
type Boarded struct {
	TargetBranch string
	Segment      string
	Base, Tip    Commit
}

// Voided is the payload of EventVoided.
type Voided struct {
	Segment string
	Reason  string
}

// Unboarded is the payload of EventUnboarded.
type Unboarded struct {
	Reason UnboardReason
}

// Landed is the payload of EventLanded. ByOtherCommits marks content that
// other commits brought into the target branch; Size may be recorded later.
type Landed struct {
	Base, Tip      Commit
	ByOtherCommits bool
	Size           *ChangeSize
}

// Completed is the payload of EventCompleted; its reason is By.Reason.
type Completed struct{}

// Cancelled is the payload of EventCancelled; its reason is By.Reason.
type Cancelled struct{}

// Reopened is the payload of EventReopened; its reason is By.Reason.
type Reopened struct{}

// NoMoreUnits is the payload of EventNoMoreUnits; its reason is By.Reason.
type NoMoreUnits struct{}

// VerificationPassed is the payload of EventVerificationPassed.
type VerificationPassed struct {
	Grounds string
}

// VerificationFailed is the payload of EventVerificationFailed.
type VerificationFailed struct {
	Grounds string
}

// Kind returns EventCreated.
func (Created) Kind() EventKind { return EventCreated }

// Kind returns EventIssueLinked.
func (IssueLinked) Kind() EventKind { return EventIssueLinked }

// Kind returns EventPlanRegistered.
func (PlanRegistered) Kind() EventKind { return EventPlanRegistered }

// Kind returns EventPlanActivated.
func (PlanActivated) Kind() EventKind { return EventPlanActivated }

// Kind returns EventPlanFailed.
func (PlanFailed) Kind() EventKind { return EventPlanFailed }

// Kind returns EventPlanInvalidated.
func (PlanInvalidated) Kind() EventKind { return EventPlanInvalidated }

// Kind returns EventDependencyArranged.
func (DependencyArranged) Kind() EventKind { return EventDependencyArranged }

// Kind returns EventStarted.
func (Started) Kind() EventKind { return EventStarted }

// Kind returns EventSubmitted.
func (Submitted) Kind() EventKind { return EventSubmitted }

// Kind returns EventReturned.
func (Returned) Kind() EventKind { return EventReturned }

// Kind returns EventApproved.
func (Approved) Kind() EventKind { return EventApproved }

// Kind returns EventReworked.
func (Reworked) Kind() EventKind { return EventReworked }

// Kind returns EventBoarded.
func (Boarded) Kind() EventKind { return EventBoarded }

// Kind returns EventVoided.
func (Voided) Kind() EventKind { return EventVoided }

// Kind returns EventUnboarded.
func (Unboarded) Kind() EventKind { return EventUnboarded }

// Kind returns EventLanded.
func (Landed) Kind() EventKind { return EventLanded }

// Kind returns EventCompleted.
func (Completed) Kind() EventKind { return EventCompleted }

// Kind returns EventCancelled.
func (Cancelled) Kind() EventKind { return EventCancelled }

// Kind returns EventReopened.
func (Reopened) Kind() EventKind { return EventReopened }

// Kind returns EventNoMoreUnits.
func (NoMoreUnits) Kind() EventKind { return EventNoMoreUnits }

// Kind returns EventVerificationPassed.
func (VerificationPassed) Kind() EventKind { return EventVerificationPassed }

// Kind returns EventVerificationFailed.
func (VerificationFailed) Kind() EventKind { return EventVerificationFailed }

func (Created) payload()            {}
func (IssueLinked) payload()        {}
func (PlanRegistered) payload()     {}
func (PlanActivated) payload()      {}
func (PlanFailed) payload()         {}
func (PlanInvalidated) payload()    {}
func (DependencyArranged) payload() {}
func (Started) payload()            {}
func (Submitted) payload()          {}
func (Returned) payload()           {}
func (Approved) payload()           {}
func (Reworked) payload()           {}
func (Boarded) payload()            {}
func (Voided) payload()             {}
func (Unboarded) payload()          {}
func (Landed) payload()             {}
func (Completed) payload()          {}
func (Cancelled) payload()          {}
func (Reopened) payload()           {}
func (NoMoreUnits) payload()        {}
func (VerificationPassed) payload() {}
func (VerificationFailed) payload() {}

var payloads = map[EventKind]Payload{
	EventCreated:            Created{},
	EventIssueLinked:        IssueLinked{},
	EventPlanRegistered:     PlanRegistered{},
	EventPlanActivated:      PlanActivated{},
	EventPlanFailed:         PlanFailed{},
	EventPlanInvalidated:    PlanInvalidated{},
	EventDependencyArranged: DependencyArranged{},
	EventStarted:            Started{},
	EventSubmitted:          Submitted{},
	EventReturned:           Returned{},
	EventApproved:           Approved{},
	EventReworked:           Reworked{},
	EventBoarded:            Boarded{},
	EventVoided:             Voided{},
	EventUnboarded:          Unboarded{},
	EventLanded:             Landed{},
	EventCompleted:          Completed{},
	EventCancelled:          Cancelled{},
	EventReopened:           Reopened{},
	EventNoMoreUnits:        NoMoreUnits{},
	EventVerificationPassed: VerificationPassed{},
	EventVerificationFailed: VerificationFailed{},
}

// PayloadFor returns the zero value of the payload type of kind k, or nil when
// k is not a valid event kind.
func PayloadFor(k EventKind) Payload { return payloads[k] }
