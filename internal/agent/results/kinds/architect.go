package kinds

import (
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// The result kinds of an architect session.
const (
	KindArchitectResult    Name = "architect.result"
	KindArchitectReplyOnly Name = "architect.reply_only"
)

// Outcome identifies the architect's conclusion on the matter it was given.
// Which outcomes a matter accepts is checked by flow, not here.
type Outcome string

// The outcomes of a matter.
const (
	OutcomeFixUnits       Outcome = "fix_units"
	OutcomeNotCausedHere  Outcome = "not_caused_here"
	OutcomeNoFix          Outcome = "no_fix"
	OutcomeMarkUrgent     Outcome = "mark_urgent"
	OutcomeDropDependency Outcome = "drop_dependency"
	OutcomeMergeIntoFix   Outcome = "merge_into_fix"
	OutcomeReply          Outcome = "reply"
	OutcomeDecide         Outcome = "decide"
	OutcomeAnswerTrain    Outcome = "answer_train"
	OutcomeRemedy         Outcome = "remedy"
	OutcomeChangePlan     Outcome = "change_plan"
	OutcomeCancel         Outcome = "cancel"
	OutcomeResplit        Outcome = "resplit"
	OutcomeRestart        Outcome = "restart"
	OutcomeAddUnits       Outcome = "add_units"
	OutcomeNotNeeded      Outcome = "not_needed"
	OutcomeDisposeIssues  Outcome = "dispose_issues"
	OutcomeKeepPlan       Outcome = "keep_plan"
	OutcomeWithdrawPlan   Outcome = "withdraw_plan"
	OutcomeOtherChanged   Outcome = "other_changed"
	OutcomeWaitFor        Outcome = "wait_for"
	OutcomeReport         Outcome = "report"
	OutcomeFinish         Outcome = "finish"
	OutcomeStop           Outcome = "stop"
	OutcomeAbandon        Outcome = "abandon"
	OutcomeBreakdown      Outcome = "breakdown"
	OutcomeNoUnits        Outcome = "no_units"
	OutcomeVerify         Outcome = "verify"
	OutcomeContinue       Outcome = "continue"
	OutcomeWaiting        Outcome = "waiting"
)

var outcomeValues = []Outcome{
	OutcomeFixUnits, OutcomeNotCausedHere, OutcomeNoFix, OutcomeMarkUrgent, OutcomeDropDependency,
	OutcomeMergeIntoFix, OutcomeReply, OutcomeDecide, OutcomeAnswerTrain, OutcomeRemedy,
	OutcomeChangePlan, OutcomeCancel, OutcomeResplit, OutcomeRestart, OutcomeAddUnits,
	OutcomeNotNeeded, OutcomeDisposeIssues, OutcomeKeepPlan, OutcomeWithdrawPlan, OutcomeOtherChanged,
	OutcomeWaitFor, OutcomeReport, OutcomeFinish, OutcomeStop, OutcomeAbandon,
	OutcomeBreakdown, OutcomeNoUnits, OutcomeVerify, OutcomeContinue, OutcomeWaiting,
}

// Values returns the values of Outcome.
func (Outcome) Values() []string {
	values := make([]string, len(outcomeValues))
	for i, o := range outcomeValues {
		values[i] = string(o)
	}
	return values
}

// Outcomes returns every outcome, sorted. Every call returns a new slice.
func Outcomes() []Outcome { return slices.Sorted(slices.Values(outcomeValues)) }

// Disposition tells what becomes of a review issue about the plan: the plan
// changes, or the issue is rejected.
type Disposition string

// The dispositions of a review issue.
const (
	DispositionPlan   Disposition = "plan"
	DispositionReject Disposition = "reject"
)

// Values returns the values of Disposition.
func (Disposition) Values() []string { return []string{"plan", "reject"} }

// TrainAnswerKind is the architect's answer to a merge train report.
type TrainAnswerKind string

// The answers to a merge train report.
const (
	TrainAnswerKindRetry   TrainAnswerKind = "retry"
	TrainAnswerKindWaive   TrainAnswerKind = "waive"
	TrainAnswerKindWait    TrainAnswerKind = "wait"
	TrainAnswerKindRebuild TrainAnswerKind = "rebuild"
	TrainAnswerKindLanded  TrainAnswerKind = "landed"
	TrainAnswerKindAuthor  TrainAnswerKind = "author"
	TrainAnswerKindCancel  TrainAnswerKind = "cancel"
)

// Values returns the values of TrainAnswerKind.
func (TrainAnswerKind) Values() []string {
	return []string{"retry", "waive", "wait", "rebuild", "landed", "author", "cancel"}
}

// VerificationResult is the result of verifying a task.
type VerificationResult string

// The results of a verification.
const (
	VerificationResultPassed VerificationResult = "passed"
	VerificationResultFailed VerificationResult = "failed"
)

// Values returns the values of VerificationResult.
func (VerificationResult) Values() []string { return []string{"passed", "failed"} }

// Conclusion is the architect's conclusion on the matter named by Matter, the
// identifier the message gave. Issues is required when Outcome is
// OutcomeDisposeIssues, and Reason when it is OutcomeNotCausedHere.
type Conclusion struct {
	Matter  string             `json:"matter"`
	Outcome Outcome            `json:"outcome"`
	Reason  string             `json:"reason,omitempty"`
	Issues  []IssueDisposition `json:"issues,omitempty"`
}

// IssueDisposition disposes of the review issue whose id is Issue.
type IssueDisposition struct {
	Issue       string      `json:"issue"`
	Disposition Disposition `json:"disposition"`
}

// NewUnit is a unit to register. Ref is required so that other members of the
// result can point at the unit. An empty Priority means the ledger's default;
// Theme tells whether the unit belongs to the task's theme.
type NewUnit struct {
	Ref          Ref           `json:"ref"`
	Title        string        `json:"title"`
	Theme        bool          `json:"theme"`
	Priority     Priority      `json:"priority,omitempty"`
	Fix          bool          `json:"fix,omitempty"`
	Urgent       bool          `json:"urgent,omitempty"`
	IntroducedBy *IntroducedBy `json:"introduced_by,omitempty"`
	Dependencies []Dependency  `json:"dependencies,omitempty"`
	WorkItems    []NewWorkItem `json:"work_items,omitempty"`
}

// NewWorkItem is a work item to register under a unit. Number is text and is
// unique within the unit.
type NewWorkItem struct {
	Number       string       `json:"number"`
	Title        string       `json:"title"`
	Ref          Ref          `json:"ref,omitempty"`
	Dependencies []Dependency `json:"dependencies,omitempty"`
}

// ItemChange changes the unit or work item Item. A member left out, or a nil
// pointer, leaves that property as it is.
type ItemChange struct {
	Item               ids.ItemID          `json:"item"`
	Title              string              `json:"title,omitempty"`
	Priority           Priority            `json:"priority,omitempty"`
	Theme              *bool               `json:"theme,omitempty"`
	Urgent             *bool               `json:"urgent,omitempty"`
	IntroducedBy       *IntroducedBy       `json:"introduced_by,omitempty"`
	AddDependencies    []Dependency        `json:"add_dependencies,omitempty"`
	RemoveDependencies []DependencyRemoval `json:"remove_dependencies,omitempty"`
	CancelWaits        []WaitCancel        `json:"cancel_waits,omitempty"`
	AddWorkItems       []NewWorkItem       `json:"add_work_items,omitempty"`
}

// Cancellation cancels an item, with the reason.
type Cancellation struct {
	Item   ids.ItemID `json:"item"`
	Reason string     `json:"reason"`
}

// PlanFile is a written plan of an existing unit (Unit) or of a unit of the
// same result (UnitRef); exactly one of the two is set. Worktree and Code tell
// whether the unit needs a work tree and changes code; Credentials holds the
// names of the credentials it needs, never their values.
type PlanFile struct {
	Unit        ids.ItemID `json:"unit,omitempty"`
	UnitRef     Ref        `json:"unit_ref,omitempty"`
	Path        Path       `json:"path"`
	Worktree    bool       `json:"worktree"`
	Code        bool       `json:"code"`
	Credentials []string   `json:"credentials,omitempty"`
}

// InterfaceList is the written interface list. When only the list changed,
// Affected names the units it affects or NoneAffected says that none is.
type InterfaceList struct {
	Path         Path         `json:"path"`
	Affected     []ids.ItemID `json:"affected,omitempty"`
	NoneAffected bool         `json:"none_affected,omitempty"`
}

// NewTask is a task to register, with its scope, done criteria and interfaces
// with the current task.
type NewTask struct {
	Ref          Ref    `json:"ref,omitempty"`
	Title        string `json:"title"`
	Scope        string `json:"scope"`
	DoneCriteria string `json:"done_criteria"`
	Interfaces   string `json:"interfaces"`
}

// TaskUpdate narrows the current task's scope or sets its done criteria. An
// empty member leaves that property as it is.
type TaskUpdate struct {
	Scope        string `json:"scope,omitempty"`
	DoneCriteria string `json:"done_criteria,omitempty"`
}

// UnitRequest names a unit to halt or to take off the merge train, with an
// optional reason.
type UnitRequest struct {
	Unit   ids.ItemID `json:"unit"`
	Reason string     `json:"reason,omitempty"`
}

// Report is a report to another project. Existing names items of that project
// found to cover it; BasisDecisions and BasisRefs name the decisions it rests
// on, registered before or in the same result; Follows names the report it
// supplements.
type Report struct {
	Project        ids.ProjectID    `json:"project"`
	Content        string           `json:"content"`
	Existing       []ids.ItemID     `json:"existing,omitempty"`
	BasisDecisions []ids.DecisionID `json:"basis_decisions,omitempty"`
	BasisRefs      []Ref            `json:"basis_refs,omitempty"`
	Follows        ids.ReportID     `json:"follows,omitempty"`
}

// TrainAnswer answers the merge train report numbered Report.
type TrainAnswer struct {
	Report int64           `json:"report"`
	Answer TrainAnswerKind `json:"answer"`
	Reason string          `json:"reason,omitempty"`
}

// Verification is the conclusion of verifying the task; Text holds the basis
// of a pass or the reason of a failure.
type Verification struct {
	Result VerificationResult `json:"result"`
	Text   string             `json:"text"`
}

// ArchitectResult is every result of an architect session other than a reply
// only. Conclusion is required; every other member is optional.
type ArchitectResult struct {
	Envelope
	// Conclusion is the conclusion on the matter the run was given.
	Conclusion Conclusion `json:"conclusion"`
	// Decisions are new decisions made by the session.
	Decisions []Decision `json:"decisions,omitempty"`
	// AddUnits are new units of the task.
	AddUnits []NewUnit `json:"add_units,omitempty"`
	// Modify changes existing units and work items.
	Modify []ItemChange `json:"modify,omitempty"`
	// Cancel cancels items; cancelling a unit and adding its replacements in
	// AddUnits re-splits it.
	Cancel []Cancellation `json:"cancel,omitempty"`
	// Plans are the written plans.
	Plans []PlanFile `json:"plans,omitempty"`
	// InterfaceList is the written interface list.
	InterfaceList *InterfaceList `json:"interface_list,omitempty"`
	// WithdrawPlans names the units whose pending plan is withdrawn.
	WithdrawPlans []ids.ItemID `json:"withdraw_plans,omitempty"`
	// KeepPlans names the units that continue on their current plan.
	KeepPlans []ids.ItemID `json:"keep_plans,omitempty"`
	// AddTasks are new tasks.
	AddTasks []NewTask `json:"add_tasks,omitempty"`
	// Task updates the current task.
	Task *TaskUpdate `json:"task,omitempty"`
	// Halt names the units to halt.
	Halt []UnitRequest `json:"halt,omitempty"`
	// Unboard names the units to take off the merge train.
	Unboard []UnitRequest `json:"unboard,omitempty"`
	// Pending are new pending items.
	Pending []PendingItem `json:"pending,omitempty"`
	// Reports are reports to other projects.
	Reports []Report `json:"reports,omitempty"`
	// TrainAnswer answers a merge train report.
	TrainAnswer *TrainAnswer `json:"train_answer,omitempty"`
	// Verification is the conclusion of verifying the task.
	Verification *Verification `json:"verification,omitempty"`
	// NoMoreUnits declares that the task has no further units.
	NoMoreUnits bool `json:"no_more_units,omitempty"`
}

// ArchitectReplyOnly only answers questions or user messages.
type ArchitectReplyOnly struct {
	Envelope
}

// ResultKind returns KindArchitectResult.
func (*ArchitectResult) ResultKind() Name { return KindArchitectResult }

// ResultKind returns KindArchitectReplyOnly.
func (*ArchitectReplyOnly) ResultKind() Name { return KindArchitectReplyOnly }

func (r *ArchitectResult) checkDuplicates() error {
	refs := newUniqueValues("ref")
	addRef := func(ref Ref, ptr string) error {
		if ref == "" {
			return nil
		}
		return refs.add(string(ref), ptr)
	}
	for i, d := range r.Decisions {
		if err := addRef(d.Ref, pointer("", "decisions", i, "ref")); err != nil {
			return err
		}
	}
	for i, u := range r.AddUnits {
		if err := addRef(u.Ref, pointer("", "add_units", i, "ref")); err != nil {
			return err
		}
		ptr := pointer("", "add_units", i, "work_items")
		if err := checkWorkItems(u.WorkItems, ptr, newUniqueValues("number"), addRef); err != nil {
			return err
		}
	}
	numbers := map[ids.ItemID]*uniqueValues{}
	for i, c := range r.Modify {
		if numbers[c.Item] == nil {
			numbers[c.Item] = newUniqueValues("number")
		}
		ptr := pointer("", "modify", i, "add_work_items")
		if err := checkWorkItems(c.AddWorkItems, ptr, numbers[c.Item], addRef); err != nil {
			return err
		}
	}
	for i, t := range r.AddTasks {
		if err := addRef(t.Ref, pointer("", "add_tasks", i, "ref")); err != nil {
			return err
		}
	}
	return nil
}

// checkWorkItems adds the numbers of the work items at the JSON pointer ptr to
// the numbers of their unit, and their refs to the result's refs.
func checkWorkItems(items []NewWorkItem, ptr string, numbers *uniqueValues, addRef func(Ref, string) error) error {
	for i, w := range items {
		if err := numbers.add(w.Number, pointer(ptr, i, "number")); err != nil {
			return err
		}
		if err := addRef(w.Ref, pointer(ptr, i, "ref")); err != nil {
			return err
		}
	}
	return nil
}

var (
	_ = registerKind[ArchitectResult](KindArchitectResult, repliesOptional)
	_ = registerKind[ArchitectReplyOnly](KindArchitectReplyOnly, repliesRequired)

	_ = declareRules[Conclusion](
		requiredWhen("outcome", []string{"dispose_issues"}, "issues"),
		requiredWhen("outcome", []string{"not_caused_here"}, "reason"),
	)
	_ = declareRules[PlanFile](exactlyOne("unit", "unit_ref"))
	_ = declareRules[TrainAnswer](positive("report"))
)
