package train

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// EventKind names what an event reports.
type EventKind string

const (
	EventBoarded           EventKind = "boarded"
	EventVoided            EventKind = "voided"
	EventLanded            EventKind = "landed"
	EventNeedsAuthor       EventKind = "needs-author"
	EventNeedsJudgement    EventKind = "needs-judgement"
	EventYielded           EventKind = "yielded"
	EventTargetBroken      EventKind = "target-broken"
	EventTargetRecovered   EventKind = "target-recovered"
	EventLandedContentGone EventKind = "landed-content-gone"
	EventSandboxUnusable   EventKind = "sandbox-unusable"
)

// Event is one entry of a project's event log. Seq is numbered per project
// from 1 in commit order and never reused. Delivery is at least once, so
// readers de-duplicate by (Project, Seq).
type Event struct {
	Project ids.ProjectID
	Seq     int64
	Kind    EventKind
	At      time.Time
	// Entry is set for every event of a boarding entry and nil for the
	// target-branch and project events.
	Entry *EntryRef
	// Segment is set when the event concerns a segment.
	Segment *SegmentRef
	Payload Payload
}

// EntryRef identifies the boarding entry an event concerns.
type EntryRef struct {
	ID       EntryID
	Unit     ids.ItemID
	Approval ids.ApprovalID
	Target   string
}

// SegmentRef identifies the segment an event concerns.
type SegmentRef struct {
	ID        SegmentID
	Base, Tip Commit
}

// Payload is the kind-specific part of an event. It is sealed: only the
// payload types of this package implement it.
type Payload interface {
	isPayload()
}

// EntryNext says what happens to a boarding entry after its segment is voided.
type EntryNext string

const (
	NextQueued         EntryNext = "queued"
	NextAwaitingAnswer EntryNext = "awaiting-answer"
	NextEnded          EntryNext = "ended"
)

// YieldCause says why an entry gave up its build location.
type YieldCause string

const (
	YieldHold   YieldCause = "hold"
	YieldAlight YieldCause = "alight"
)

// SandboxCause says why the project sandbox cannot be used.
type SandboxCause string

const (
	SandboxMountRejected      SandboxCause = "mount-rejected"
	SandboxCredentialsMissing SandboxCause = "credentials-missing"
)

// CheckRequestRef is an opaque platform reference to a check request.
type CheckRequestRef struct {
	Ref, Link string
}

// CheckRun is one check of a check request.
type CheckRun struct {
	Name, Link         string
	StartedAt, EndedAt time.Time
}

// Waiver records a waived report.
type Waiver struct {
	Reason   string
	By       ids.RunID
	Report   ReportNumber
	Evidence Evidence
}

// Evidence is what a train report shows. NotRestored tells that the build
// location is handed over without the restore it needs.
type Evidence struct {
	Base             Commit
	ConflictCommit   Commit
	ConflictFiles    []string
	BasicCheckOutput string
	FailedChecks     []FailedCheck
	ChangedFiles     []string
	Basis            string
	UnlandedInBase   bool
	NotRestored      bool
}

// FailedCheck is one failed check. Test names the failed test, empty when
// the failure names none.
type FailedCheck struct {
	Name, Test string
	Link       string
	Class      FailureClass
	Retryable  bool
	Files      []string
	FilesKnown bool
}

// BoardedPayload is the payload of EventBoarded. BasicCheckFailure
// summarises the failure when the basic check also fails on the base.
type BoardedPayload struct {
	Branch, BranchLink string
	BasicCheckFailure  string
}

// VoidedPayload is the payload of EventVoided.
type VoidedPayload struct {
	Reason VoidReason
	Next   EntryNext
}

// LandedPayload is the payload of EventLanded. AsLanded with Base marks an
// entry ended by land-as-landed, which has no segment.
type LandedPayload struct {
	CheckRequest *CheckRequestRef
	Checks       []CheckRun
	Waiver       *Waiver
	AsLanded     bool
	Base         Commit
}

// ReportPayload is the payload of EventNeedsAuthor and EventNeedsJudgement.
type ReportPayload struct {
	Report             ReportNumber
	Reason             ReportReason
	Evidence           Evidence
	CanRetry, CanWaive bool
}

// YieldedPayload is the payload of EventYielded. NotRestored tells that the
// build location is handed over without the restore it needs.
type YieldedPayload struct {
	Cause       YieldCause
	NotRestored bool
}

// TargetBrokenPayload is the payload of EventTargetBroken.
type TargetBrokenPayload struct {
	Target                   string
	FailedChecks             []FailedCheck
	FailedCommit, LastPassed Commit
	LandedSince              []ids.ItemID
	Continued                bool
}

// TargetRecoveredPayload is the payload of EventTargetRecovered.
type TargetRecoveredPayload struct {
	Target       string
	PassedCommit Commit
	LandedDuring []ids.ItemID
}

// GoneUnit is a landed unit whose content is no longer on the target.
// LandedTip is the base for an entry ended by land-as-landed.
type GoneUnit struct {
	Unit      ids.ItemID
	Approval  ids.ApprovalID
	LandedTip Commit
	AsLanded  bool
}

// LandedContentGonePayload is the payload of EventLandedContentGone.
type LandedContentGonePayload struct {
	Target         string
	OldTip, NewTip Commit
	Units          []GoneUnit
}

// SandboxUnusablePayload is the payload of EventSandboxUnusable.
// Credentials are names only, never values.
type SandboxUnusablePayload struct {
	Cause       SandboxCause
	Directory   string
	Credentials []string
}

func (BoardedPayload) isPayload()           {}
func (VoidedPayload) isPayload()            {}
func (LandedPayload) isPayload()            {}
func (ReportPayload) isPayload()            {}
func (YieldedPayload) isPayload()           {}
func (TargetBrokenPayload) isPayload()      {}
func (TargetRecoveredPayload) isPayload()   {}
func (LandedContentGonePayload) isPayload() {}
func (SandboxUnusablePayload) isPayload()   {}

// DecodePayload decodes the JSON encoding of the payload type of kind,
// refusing unknown fields and unknown kinds.
func DecodePayload(kind EventKind, data []byte) (Payload, error) {
	switch kind {
	case EventBoarded:
		return decodeAs[BoardedPayload](kind, data)
	case EventVoided:
		return decodeAs[VoidedPayload](kind, data)
	case EventLanded:
		return decodeAs[LandedPayload](kind, data)
	case EventNeedsAuthor, EventNeedsJudgement:
		return decodeAs[ReportPayload](kind, data)
	case EventYielded:
		return decodeAs[YieldedPayload](kind, data)
	case EventTargetBroken:
		return decodeAs[TargetBrokenPayload](kind, data)
	case EventTargetRecovered:
		return decodeAs[TargetRecoveredPayload](kind, data)
	case EventLandedContentGone:
		return decodeAs[LandedContentGonePayload](kind, data)
	case EventSandboxUnusable:
		return decodeAs[SandboxUnusablePayload](kind, data)
	default:
		return nil, fmt.Errorf("train: unknown event kind %q", string(kind))
	}
}

func decodeAs[T Payload](kind EventKind, data []byte) (Payload, error) {
	var p T
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	err := dec.Decode(&p)
	if err == nil {
		if _, more := dec.Token(); !errors.Is(more, io.EOF) {
			err = errors.New("trailing data after payload")
		}
	}
	if err != nil {
		return nil, fmt.Errorf("train: decode %q payload: %w", string(kind), err)
	}
	return p, nil
}
