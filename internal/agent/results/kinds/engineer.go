package kinds

import "time"

// The result kinds of an engineer session.
const (
	KindEngineerSubmit        Name = "engineer.submit"
	KindEngineerReport        Name = "engineer.report"
	KindEngineerNeedWorktree  Name = "engineer.need_worktree"
	KindEngineerRevisit       Name = "engineer.revisit"
	KindEngineerWait          Name = "engineer.wait"
	KindEngineerBlocked       Name = "engineer.blocked"
	KindEngineerNoRework      Name = "engineer.no_rework"
	KindEngineerRework        Name = "engineer.rework"
	KindEngineerMechanicalFix Name = "engineer.mechanical_fix"
	KindEngineerSubstantive   Name = "engineer.substantive"
	KindEngineerReplyOnly     Name = "engineer.reply_only"
)

// CommitRange is a range of commits: Base is excluded and Head is included.
type CommitRange struct {
	Base Commit `json:"base"`
	Head Commit `json:"head"`
}

// Evidence is a file of verification evidence and the commit it was produced
// from.
type Evidence struct {
	Path   Path   `json:"path"`
	Commit Commit `json:"commit"`
}

// WorktreeMode is the kind of work tree a unit without code changes needs.
type WorktreeMode string

// The work tree modes.
const (
	WorktreeModeCode     WorktreeMode = "code"
	WorktreeModeCheckout WorktreeMode = "checkout"
)

// Values returns the values of WorktreeMode.
func (WorktreeMode) Values() []string { return []string{"code", "checkout"} }

// EngineerSubmit submits the unit's commits for review.
type EngineerSubmit struct {
	Envelope
	Commits  CommitRange   `json:"commits"`
	Evidence Evidence      `json:"evidence"`
	Pending  []PendingItem `json:"pending,omitempty"`
}

// EngineerReport delivers the report of a unit that changes no code.
type EngineerReport struct {
	Envelope
	Report   Path          `json:"report"`
	Evidence Path          `json:"evidence"`
	Pending  []PendingItem `json:"pending,omitempty"`
}

// EngineerNeedWorktree asks for a work tree of the given mode.
type EngineerNeedWorktree struct {
	Envelope
	Mode    WorktreeMode  `json:"mode"`
	Pending []PendingItem `json:"pending,omitempty"`
}

// EngineerRevisit stops the run until At, recording what was observed.
type EngineerRevisit struct {
	Envelope
	At       time.Time     `json:"at"`
	Observed string        `json:"observed"`
	Pending  []PendingItem `json:"pending,omitempty"`
}

// EngineerWait stops the run until the unit's waits end.
type EngineerWait struct {
	Envelope
	Pending []PendingItem `json:"pending,omitempty"`
}

// EngineerBlocked reports that the run cannot go on, with the reason.
type EngineerBlocked struct {
	Envelope
	Reason  string        `json:"reason"`
	Pending []PendingItem `json:"pending,omitempty"`
}

// EngineerNoRework answers a stop request: the work needs no rework.
type EngineerNoRework struct {
	Envelope
	Pending []PendingItem `json:"pending,omitempty"`
}

// EngineerRework answers a stop request: the work is redone, with the reason.
type EngineerRework struct {
	Envelope
	Reason  string        `json:"reason"`
	Pending []PendingItem `json:"pending,omitempty"`
}

// EngineerMechanicalFix answers a merge train report with a mechanical fix of
// the segment. Fixes may be empty.
type EngineerMechanicalFix struct {
	Envelope
	Report  int64         `json:"report"`
	Segment CommitRange   `json:"segment"`
	Fixes   []Commit      `json:"fixes"`
	Pending []PendingItem `json:"pending,omitempty"`
}

// EngineerSubstantive answers a merge train report with the judgement that the
// fix is substantive, with the reason.
type EngineerSubstantive struct {
	Envelope
	Report  int64         `json:"report"`
	Reason  string        `json:"reason"`
	Pending []PendingItem `json:"pending,omitempty"`
}

// EngineerReplyOnly only answers questions or user messages.
type EngineerReplyOnly struct {
	Envelope
}

// ResultKind returns KindEngineerSubmit.
func (*EngineerSubmit) ResultKind() Name { return KindEngineerSubmit }

// ResultKind returns KindEngineerReport.
func (*EngineerReport) ResultKind() Name { return KindEngineerReport }

// ResultKind returns KindEngineerNeedWorktree.
func (*EngineerNeedWorktree) ResultKind() Name { return KindEngineerNeedWorktree }

// ResultKind returns KindEngineerRevisit.
func (*EngineerRevisit) ResultKind() Name { return KindEngineerRevisit }

// ResultKind returns KindEngineerWait.
func (*EngineerWait) ResultKind() Name { return KindEngineerWait }

// ResultKind returns KindEngineerBlocked.
func (*EngineerBlocked) ResultKind() Name { return KindEngineerBlocked }

// ResultKind returns KindEngineerNoRework.
func (*EngineerNoRework) ResultKind() Name { return KindEngineerNoRework }

// ResultKind returns KindEngineerRework.
func (*EngineerRework) ResultKind() Name { return KindEngineerRework }

// ResultKind returns KindEngineerMechanicalFix.
func (*EngineerMechanicalFix) ResultKind() Name { return KindEngineerMechanicalFix }

// ResultKind returns KindEngineerSubstantive.
func (*EngineerSubstantive) ResultKind() Name { return KindEngineerSubstantive }

// ResultKind returns KindEngineerReplyOnly.
func (*EngineerReplyOnly) ResultKind() Name { return KindEngineerReplyOnly }

var (
	_ = registerKind[EngineerSubmit](KindEngineerSubmit, repliesOptional)
	_ = registerKind[EngineerReport](KindEngineerReport, repliesOptional)
	_ = registerKind[EngineerNeedWorktree](KindEngineerNeedWorktree, repliesOptional)
	_ = registerKind[EngineerRevisit](KindEngineerRevisit, repliesOptional)
	_ = registerKind[EngineerWait](KindEngineerWait, repliesOptional)
	_ = registerKind[EngineerBlocked](KindEngineerBlocked, repliesOptional)
	_ = registerKind[EngineerNoRework](KindEngineerNoRework, repliesOptional)
	_ = registerKind[EngineerRework](KindEngineerRework, repliesOptional)
	_ = registerKind[EngineerMechanicalFix](KindEngineerMechanicalFix, repliesOptional)
	_ = registerKind[EngineerSubstantive](KindEngineerSubstantive, repliesOptional)
	_ = registerKind[EngineerReplyOnly](KindEngineerReplyOnly, repliesRequired)

	_ = declareRules[EngineerMechanicalFix](positive("report"))
	_ = declareRules[EngineerSubstantive](positive("report"))
)
