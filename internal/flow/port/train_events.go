package port

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// TrainEvent is one event of a project's train. Entry and Segment are set for
// the events that concern one.
type TrainEvent struct {
	Project ids.ProjectID
	Seq     int64
	Kind    TrainEventKind
	At      time.Time
	Entry   *EntryRef
	Segment *SegmentRef
	Payload TrainPayload
}

// EntryRef names a unit's train entry.
type EntryRef struct {
	Unit     ids.ItemID
	Approval ids.ApprovalID
	Target   string
}

// SegmentRef names a segment and the range it holds.
type SegmentRef struct {
	ID        string
	Base, Tip Commit
}

// TrainPayload is the content of a train event; the implementations are the
// nine payload types below.
type TrainPayload interface {
	Kind() TrainEventKind
	trainPayload()
}

// BoardedPayload is the content of a boarded event.
type BoardedPayload struct {
	Branch, BranchLink, BasicCheckFailure string
}

// VoidedPayload is the content of a voided event.
type VoidedPayload struct {
	Reason VoidReason
	Next   EntryNext
}

// LandedPayload is the content of a landed event.
type LandedPayload struct {
	CheckRequest *CheckRequestRef
	Checks       []CheckRun
	Waiver       *Waiver
	AsLanded     bool
	Base         Commit
}

// ReportPayload is the content of both report events; its Kind follows
// ReportKind.
type ReportPayload struct {
	Report     int64
	ReportKind ReportKind
	Reason     ReportReason
	Evidence   Evidence
	CanRetry   bool
	CanWaive   bool
}

// YieldedPayload is the content of a yielded event.
type YieldedPayload struct {
	Cause YieldCause
	// NotRestored tells that the build location is handed over without the
	// restore it needs.
	NotRestored bool
}

// TargetBrokenPayload is the content of a target-broken event.
type TargetBrokenPayload struct {
	Target       string
	FailedChecks []FailedCheck
	FailedCommit Commit
	LastPassed   Commit
	LandedSince  []ids.ItemID
	Continued    bool
}

// TargetRecoveredPayload is the content of a target-recovered event.
type TargetRecoveredPayload struct {
	Target       string
	PassedCommit Commit
	LandedDuring []ids.ItemID
}

// LandedContentGonePayload is the content of a landed-content-gone event.
type LandedContentGonePayload struct {
	Target string
	OldTip Commit
	NewTip Commit
	Units  []GoneUnit
}

// SandboxUnusablePayload is the content of a sandbox-unusable event.
type SandboxUnusablePayload struct {
	Cause       SandboxCause
	Directory   string
	Credentials []string
}

// GoneUnit is a landed unit whose content is no longer on the target.
type GoneUnit struct {
	Unit      ids.ItemID
	Approval  ids.ApprovalID
	LandedTip Commit
	AsLanded  bool
}

// CheckRequestRef is the platform's record of a segment's check request.
type CheckRequestRef struct {
	Ref, URL string
}

// CheckRun is one run of a check.
type CheckRun struct {
	Name, URL string
	StartedAt time.Time
	EndedAt   time.Time
}

// Waiver records why an entry landed although a check failed.
type Waiver struct {
	Reason   string
	By       ids.RunID
	Report   int64
	Evidence Evidence
}

// Evidence is what train found out about a failure.
type Evidence struct {
	Base             Commit
	ConflictCommit   Commit
	ConflictFiles    []string
	BasicCheckOutput string
	FailedChecks     []FailedCheck
	ChangedFiles     []string
	Basis            string
	UnlandedInBase   bool
	// NotRestored tells that the build location is handed over without the
	// restore it needs.
	NotRestored bool
}

// FailedCheck is a check that failed; Test names the failed test, empty when
// the failure names none, and FilesKnown tells whether Files is the complete
// list of files the failure concerns.
type FailedCheck struct {
	Name, URL  string
	Test       string
	Class      FailureClass
	Retryable  bool
	Files      []string
	FilesKnown bool
}

// TargetBranchState is what train knows of one target branch of a project.
type TargetBranchState struct {
	Target       string
	Exists       bool
	Tip          Commit
	Broken       bool
	FailedCommit Commit
	LastPassed   Commit
	BrokenSince  time.Time
}

// TrainEntry is a unit's boarding entry. OpenReport is 0 when no report is
// open.
type TrainEntry struct {
	Unit       ids.ItemID
	Approval   ids.ApprovalID
	Target     string
	State      EntryState
	StateSince time.Time
	Held       bool
	OpenReport int64
	Segment    string
}

// Kind returns TrainEventBoarded.
func (BoardedPayload) Kind() TrainEventKind { return TrainEventBoarded }

// Kind returns TrainEventVoided.
func (VoidedPayload) Kind() TrainEventKind { return TrainEventVoided }

// Kind returns TrainEventLanded.
func (LandedPayload) Kind() TrainEventKind { return TrainEventLanded }

// Kind returns TrainEventNeedsAuthor for ReportKindNeedsAuthor and
// TrainEventNeedsJudgement for every other value.
func (p ReportPayload) Kind() TrainEventKind {
	if p.ReportKind == ReportKindNeedsAuthor {
		return TrainEventNeedsAuthor
	}
	return TrainEventNeedsJudgement
}

// Kind returns TrainEventYielded.
func (YieldedPayload) Kind() TrainEventKind { return TrainEventYielded }

// Kind returns TrainEventTargetBroken.
func (TargetBrokenPayload) Kind() TrainEventKind { return TrainEventTargetBroken }

// Kind returns TrainEventTargetRecovered.
func (TargetRecoveredPayload) Kind() TrainEventKind { return TrainEventTargetRecovered }

// Kind returns TrainEventLandedContentGone.
func (LandedContentGonePayload) Kind() TrainEventKind { return TrainEventLandedContentGone }

// Kind returns TrainEventSandboxUnusable.
func (SandboxUnusablePayload) Kind() TrainEventKind { return TrainEventSandboxUnusable }

func (BoardedPayload) trainPayload()           {}
func (VoidedPayload) trainPayload()            {}
func (LandedPayload) trainPayload()            {}
func (ReportPayload) trainPayload()            {}
func (YieldedPayload) trainPayload()           {}
func (TargetBrokenPayload) trainPayload()      {}
func (TargetRecoveredPayload) trainPayload()   {}
func (LandedContentGonePayload) trainPayload() {}
func (SandboxUnusablePayload) trainPayload()   {}
