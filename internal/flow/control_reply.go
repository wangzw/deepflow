package flow

import (
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ControlOutcome is what became of a control; intake shows the same texts.
type ControlOutcome string

// The control outcomes. OutcomePending means flow recorded the control and its
// result follows on the control-record stream.
const (
	OutcomePending    ControlOutcome = "pending"
	OutcomeApplied    ControlOutcome = "applied"
	OutcomeNotApplied ControlOutcome = "not-applied"
)

var controlOutcomes = []ControlOutcome{OutcomePending, OutcomeApplied, OutcomeNotApplied}

// Valid reports whether o is one of the constants.
func (o ControlOutcome) Valid() bool { return slices.Contains(controlOutcomes, o) }

// String returns the text of o.
func (o ControlOutcome) String() string { return string(o) }

// ParseControlOutcome accepts exactly the texts of the constants; any other
// text is ErrInvalidRequest.
func ParseControlOutcome(s string) (ControlOutcome, error) {
	return parseEnum("control outcome", controlOutcomes, s)
}

// TellOutcome is the immediate outcome of telling a session (design-flow
// "提问、答复、队列和信箱"): the words were delivered to its running turn; they
// were handed to the engine, which gives them to the session when it resumes
// it; or the session has ended and the engine answered in its place.
type TellOutcome string

// The tell outcomes.
const (
	TellDelivered      TellOutcome = "delivered"
	TellHandedToEngine TellOutcome = "handed-to-engine"
	TellEnded          TellOutcome = "ended"
)

var tellOutcomes = []TellOutcome{TellDelivered, TellHandedToEngine, TellEnded}

// Valid reports whether o is one of the constants.
func (o TellOutcome) Valid() bool { return slices.Contains(tellOutcomes, o) }

// String returns the text of o.
func (o TellOutcome) String() string { return string(o) }

// ParseTellOutcome accepts exactly the texts of the constants; any other text
// is ErrInvalidRequest.
func ParseTellOutcome(s string) (TellOutcome, error) {
	return parseEnum("tell outcome", tellOutcomes, s)
}

// ControlReply is flow's reply to a control call. A refusal is OutcomeNotApplied
// with a Reason, never an error. Detail is what the control returns beyond the
// outcome, nil for the controls without one.
type ControlReply struct {
	Outcome ControlOutcome
	Reason  string
	Detail  ControlDetail
}

// Validate returns nil when r is a well-formed reply to a control of kind k:
// a known outcome, never OutcomePending for a tell or a project registration,
// which return with their final outcome; a Reason when it is
// OutcomeNotApplied; a Detail, when set, that belongs to k; and for a tell
// that is not refused, a TellDetail with a known outcome, with a Reason when
// the outcome is TellEnded. Otherwise it returns ErrInvalidRequest naming the
// field.
func (r ControlReply) Validate(k ControlKind) error {
	if !k.Valid() {
		return invalid("kind: unknown control kind %q", k)
	}
	if !r.Outcome.Valid() {
		return invalid("outcome: unknown %q", r.Outcome)
	}
	if r.Outcome == OutcomePending && (k == ControlTellSession || k == ControlRegisterProject) {
		return invalid("outcome: %s returns with its final outcome, never %s", k, r.Outcome)
	}
	if r.Outcome == OutcomeNotApplied && strings.TrimSpace(r.Reason) == "" {
		return invalid("reason: required when the control did not apply")
	}
	if r.Detail != nil && r.Detail.Kind() != k {
		return invalid("detail: answers %s, not %s", r.Detail.Kind(), k)
	}
	if k == ControlTellSession && r.Outcome != OutcomeNotApplied {
		d, ok := r.Detail.(TellDetail)
		if !ok || !d.Outcome.Valid() {
			return invalid("detail: a tell needs its tell outcome")
		}
		if d.Outcome == TellEnded && strings.TrimSpace(r.Reason) == "" {
			return invalid("reason: required when the session has ended")
		}
	}
	return nil
}

// ControlDetail is what a control returns beyond its outcome, one type per
// control that returns more. Only the types of this package implement it.
type ControlDetail interface {
	// Kind returns the kind of the control the detail answers.
	Kind() ControlKind
	controlDetail()
}

// RegisterProjectDetail answers a registration with the project's identifier
// and its remote.
type RegisterProjectDetail struct {
	Project ids.ProjectID
	Remote  string
}

// Kind returns ControlRegisterProject.
func (RegisterProjectDetail) Kind() ControlKind { return ControlRegisterProject }

func (RegisterProjectDetail) controlDetail() {}

// SetPolicyDetail lists the declared build credential names that the
// credential directory lacks; the policy was saved all the same.
type SetPolicyDetail struct {
	MissingCredentials []string
}

// Kind returns ControlSetPolicy.
func (SetPolicyDetail) Kind() ControlKind { return ControlSetPolicy }

func (SetPolicyDetail) controlDetail() {}

// SubmitRequirementDetail names the registered requirement; it is empty while
// the requirement's check is pending.
type SubmitRequirementDetail struct {
	Requirement ids.RequirementID
}

// Kind returns ControlSubmitRequirement.
func (SubmitRequirementDetail) Kind() ControlKind { return ControlSubmitRequirement }

func (SubmitRequirementDetail) controlDetail() {}

// AnswerPendingDetail answers an answer to a pending item. EarlierAnswer is the
// answer the item already had when this one did not apply because the item
// was answered before; an answer to an item withdrawn before applies, and is
// only registered. Grant is the grant stored with the answer;
// MissingCredentials are that grant's credential names the credential
// directory lacks.
type AnswerPendingDetail struct {
	EarlierAnswer      string
	Grant              GrantID
	MissingCredentials []string
}

// Kind returns ControlAnswerPending.
func (AnswerPendingDetail) Kind() ControlKind { return ControlAnswerPending }

func (AnswerPendingDetail) controlDetail() {}

// GiveGrantDetail names the stored grant and lists its credential names the
// credential directory lacks; the grant was stored all the same.
type GiveGrantDetail struct {
	Grant              GrantID
	MissingCredentials []string
}

// Kind returns ControlGiveGrant.
func (GiveGrantDetail) Kind() ControlKind { return ControlGiveGrant }

func (GiveGrantDetail) controlDetail() {}

// AddInstructionDetail names the stored instruction.
type AddInstructionDetail struct {
	Instruction InstructionID
}

// Kind returns ControlAddInstruction.
func (AddInstructionDetail) Kind() ControlKind { return ControlAddInstruction }

func (AddInstructionDetail) controlDetail() {}

// TellDetail carries the immediate outcome of a tell.
type TellDetail struct {
	Outcome TellOutcome
}

// Kind returns ControlTellSession.
func (TellDetail) Kind() ControlKind { return ControlTellSession }

func (TellDetail) controlDetail() {}

// CancelDetail answers a cancel. Landed is true when the unit landed instead,
// so the cancel did not take effect (design-flow "停下来的办法").
type CancelDetail struct {
	Landed bool
}

// Kind returns ControlCancelUnit.
func (CancelDetail) Kind() ControlKind { return ControlCancelUnit }

func (CancelDetail) controlDetail() {}
