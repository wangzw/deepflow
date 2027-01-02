package flow

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ControlKind is one of the user's controls (design-flow "给 `intake` 的控制"),
// one value per input of the row 用户的控制 of "输入的清单", where adding and
// deleting a project instruction are two.
type ControlKind string

// The control kinds, in the order of that row.
const (
	ControlRegisterProject     ControlKind = "register-project"
	ControlSubmitRequirement   ControlKind = "submit-requirement"
	ControlWithdrawRequirement ControlKind = "withdraw-requirement"
	ControlAnswerPending       ControlKind = "answer-pending"
	ControlGiveGrant           ControlKind = "give-grant"
	ControlRevokeGrant         ControlKind = "revoke-grant"
	ControlAddInstruction      ControlKind = "add-instruction"
	ControlDeleteInstruction   ControlKind = "delete-instruction"
	ControlTellSession         ControlKind = "tell-session"
	ControlHoldItem            ControlKind = "hold-item"
	ControlReleaseHold         ControlKind = "release-hold"
	ControlPauseProject        ControlKind = "pause-project"
	ControlResumeProject       ControlKind = "resume-project"
	ControlHaltUnit            ControlKind = "halt-unit"
	ControlAlightUnit          ControlKind = "alight-unit"
	ControlSetPriority         ControlKind = "set-priority"
	ControlChangeDependency    ControlKind = "change-dependency"
	ControlCancelUnit          ControlKind = "cancel-unit"
	ControlReopenTask          ControlKind = "reopen-task"
	ControlRetry               ControlKind = "retry"
	ControlDiscardSession      ControlKind = "discard-session"
	ControlInterruptRun        ControlKind = "interrupt-run"
	ControlTerminateRun        ControlKind = "terminate-run"
	ControlDiscardConversation ControlKind = "discard-conversation"
	ControlSetPolicy           ControlKind = "set-policy"
	ControlCorrectLedger       ControlKind = "correct-ledger"
	ControlDeleteEvent         ControlKind = "delete-event"
)

var controlKinds = []ControlKind{
	ControlRegisterProject, ControlSubmitRequirement, ControlWithdrawRequirement, ControlAnswerPending,
	ControlGiveGrant, ControlRevokeGrant, ControlAddInstruction, ControlDeleteInstruction,
	ControlTellSession, ControlHoldItem, ControlReleaseHold, ControlPauseProject, ControlResumeProject,
	ControlHaltUnit, ControlAlightUnit, ControlSetPriority, ControlChangeDependency, ControlCancelUnit,
	ControlReopenTask, ControlRetry, ControlDiscardSession, ControlInterruptRun, ControlTerminateRun,
	ControlDiscardConversation, ControlSetPolicy, ControlCorrectLedger, ControlDeleteEvent,
}

// ControlKinds returns every control kind, in the order of the constants.
func ControlKinds() []ControlKind { return slices.Clone(controlKinds) }

// Valid reports whether k is one of the constants.
func (k ControlKind) Valid() bool { return slices.Contains(controlKinds, k) }

// String returns the text of k.
func (k ControlKind) String() string { return string(k) }

// ParseControlKind accepts exactly the texts of the constants; any other text
// is ErrInvalidRequest.
func ParseControlKind(s string) (ControlKind, error) {
	return parseEnum("control kind", controlKinds, s)
}

// Control is the payload of a control, one type per ControlKind. Only the
// types of this package implement it.
type Control interface {
	// Kind returns the kind the payload belongs to.
	Kind() ControlKind
	// Validate returns nil when every field the control requires is present
	// and well formed; otherwise ErrInvalidRequest naming the field. Whether
	// the objects exist and the control can apply is decided when flow
	// executes it.
	Validate() error
	control()
}

// ControlRequest is one call of a control (design-flow "给 `intake` 的控制").
type ControlRequest struct {
	// ID identifies the call and the control: through intake it is
	// "<conversation>:<caller key>", from the Dashboard page the page's
	// identifier. A repeated call with the same ID returns the first reply
	// and applies once.
	ID ids.IdempotencyKey
	// Conversation is the conversation that sent the control; it is empty for
	// the discard of a conversation, which the page sends.
	Conversation ids.ConversationID
	// Words are the user's words the control came from, stored with it as
	// given; no length or format limit applies to them.
	Words string
	// Control is the payload.
	Control Control
}

// Validate returns nil when r is well formed: ID passes ids.ParseKey; Control
// is set and valid; Conversation is a conversation identifier for every kind
// but ControlDiscardConversation, for which it is empty. Words are not
// checked. Otherwise it returns ErrInvalidRequest naming the field.
func (r ControlRequest) Validate() error {
	if _, err := ids.ParseKey(string(r.ID)); err != nil {
		return fmt.Errorf("%w: id: %w", ErrInvalidRequest, err)
	}
	if r.Control == nil {
		return invalid("control: required")
	}
	if r.Control.Kind() == ControlDiscardConversation {
		if r.Conversation != "" {
			return invalid("conversation: the discard of a conversation carries none")
		}
	} else if err := validID("conversation", r.Conversation); err != nil {
		return err
	}
	return r.Control.Validate()
}

var controlDecoders = map[ControlKind]func([]byte) (Control, error){
	ControlRegisterProject:     decodeAs[RegisterProject],
	ControlSubmitRequirement:   decodeAs[SubmitRequirement],
	ControlWithdrawRequirement: decodeAs[WithdrawRequirement],
	ControlAnswerPending:       decodeAs[AnswerPending],
	ControlGiveGrant:           decodeAs[GiveGrant],
	ControlRevokeGrant:         decodeAs[RevokeGrant],
	ControlAddInstruction:      decodeAs[AddInstruction],
	ControlDeleteInstruction:   decodeAs[DeleteInstruction],
	ControlTellSession:         decodeAs[TellSession],
	ControlHoldItem:            decodeAs[HoldItem],
	ControlReleaseHold:         decodeAs[ReleaseHold],
	ControlPauseProject:        decodeAs[PauseProject],
	ControlResumeProject:       decodeAs[ResumeProject],
	ControlHaltUnit:            decodeAs[HaltUnit],
	ControlAlightUnit:          decodeAs[AlightUnit],
	ControlSetPriority:         decodeAs[SetPriority],
	ControlChangeDependency:    decodeAs[ChangeDependency],
	ControlCancelUnit:          decodeAs[CancelUnit],
	ControlReopenTask:          decodeAs[ReopenTask],
	ControlRetry:               decodeAs[Retry],
	ControlDiscardSession:      decodeAs[DiscardSession],
	ControlInterruptRun:        decodeAs[InterruptRun],
	ControlTerminateRun:        decodeAs[TerminateRun],
	ControlDiscardConversation: decodeAs[DiscardConversation],
	ControlSetPolicy:           decodeAs[SetPolicy],
	ControlCorrectLedger:       decodeAs[CorrectLedger],
	ControlDeleteEvent:         decodeAs[DeleteEvent],
}

func decodeAs[T Control](raw []byte) (Control, error) {
	var c T
	if err := strictUnmarshal(raw, &c); err != nil {
		return nil, err
	}
	return c, nil
}

func strictUnmarshal(raw []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("data after the JSON value")
	}
	return nil
}

// The kind is stored with the payload because several kinds share a payload
// shape, and DecodeControl must refuse a payload read under another kind.
type controlEnvelope struct {
	Kind    ControlKind     `json:"kind"`
	Payload json.RawMessage `json:"payload"`
}

// EncodeControl returns the stored form of c, which DecodeControl reads back
// to an equal payload. It does not validate c; a nil c, or a payload that
// cannot be encoded, is ErrInvalidRequest.
func EncodeControl(c Control) (json.RawMessage, error) {
	if c == nil {
		return nil, invalid("control: required")
	}
	payload, err := json.Marshal(c)
	if err != nil {
		return nil, fmt.Errorf("%w: control %s: %w", ErrInvalidRequest, c.Kind(), err)
	}
	return json.Marshal(controlEnvelope{Kind: c.Kind(), Payload: payload})
}

// DecodeControl reads the stored form of a payload of kind k. An unknown
// kind, a payload stored for another kind, an unknown field or malformed JSON
// is ErrInvalidRequest. It does not validate the payload.
func DecodeControl(k ControlKind, raw json.RawMessage) (Control, error) {
	decode, ok := controlDecoders[k]
	if !ok {
		return nil, invalid("unknown control kind %q", k)
	}
	var env controlEnvelope
	if err := strictUnmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("%w: control %s: %w", ErrInvalidRequest, k, err)
	}
	if env.Kind != k {
		return nil, invalid("control %s: payload stored for %q", k, env.Kind)
	}
	c, err := decode(env.Payload)
	if err != nil {
		return nil, fmt.Errorf("%w: control %s: %w", ErrInvalidRequest, k, err)
	}
	return c, nil
}
