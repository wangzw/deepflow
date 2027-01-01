package flow

import (
	"context"
	"fmt"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ControlRecordKind tells the record made when a control is called from a
// record of a result that came later.
type ControlRecordKind string

// The control record kinds. ControlRecordRecorded is made at the call, with
// the outcome the control had then; ControlRecordResulted carries a result
// that came after the call returned, a tell's change from delivered to handed
// to the engine included.
const (
	ControlRecordRecorded ControlRecordKind = "recorded"
	ControlRecordResulted ControlRecordKind = "resulted"
)

var controlRecordKinds = []ControlRecordKind{ControlRecordRecorded, ControlRecordResulted}

// Valid reports whether k is one of the constants.
func (k ControlRecordKind) Valid() bool { return slices.Contains(controlRecordKinds, k) }

// String returns the text of k.
func (k ControlRecordKind) String() string { return string(k) }

// ParseControlRecordKind accepts exactly the texts of the constants; any other
// text is ErrInvalidRequest.
func ParseControlRecordKind(s string) (ControlRecordKind, error) {
	return parseEnum("control record kind", controlRecordKinds, s)
}

// ControlRecord is one record of the control-record stream (design-flow "给
// `intake`、`dashboard` 和 `reconcile` 的查询", the bullet on the user's
// controls). Every control, tells included, gets one ControlRecordRecorded and
// one ControlRecordResulted for each later result.
type ControlRecord struct {
	// Pos is the record's position in the stream, from 1.
	Pos  uint64
	Kind ControlRecordKind
	// ID is the control's identifier as its call gave it.
	ID ids.IdempotencyKey
	// Conversation is the conversation that sent the control; it is empty only
	// for the discard of a conversation.
	Conversation ids.ConversationID
	// Project is the project the control acts on, empty when it acts on none.
	Project ids.ProjectID
	Control ControlKind
	// Target is the object the control acts on, as text.
	Target  string
	Outcome ControlOutcome
	// Tell is the outcome of a tell's TellDetail, repeated; it is empty for
	// every other record.
	Tell TellOutcome
	// Reason says why the control did not apply, or why a tell's session
	// has ended.
	Reason string
	// Detail is what the control returned or resulted in beyond the outcome,
	// as in ControlReply.
	Detail ControlDetail
	// At is when the record was written.
	At time.Time
}

// Validate returns nil when r is well formed: a position from 1; a known kind
// and control; an ID that passes ids.ParseKey; a Conversation as
// ControlRequest requires it; a Project identifier when set; a Target; a
// write time; and an Outcome, Reason and Detail that ControlReply accepts for
// the control. A later result is never pending, and one of a tell carries its
// tell outcome. Tell equals the outcome of a TellDetail and is empty without
// one. Otherwise it returns ErrInvalidRequest naming the field.
func (r ControlRecord) Validate() error {
	if r.Pos == 0 {
		return invalid("pos: positions start at 1")
	}
	if !r.Kind.Valid() {
		return invalid("kind: unknown %q", r.Kind)
	}
	if _, err := ids.ParseKey(string(r.ID)); err != nil {
		return fmt.Errorf("%w: id: %w", ErrInvalidRequest, err)
	}
	if !r.Control.Valid() {
		return invalid("control: unknown %q", r.Control)
	}
	if r.Control == ControlDiscardConversation {
		if r.Conversation != "" {
			return invalid("conversation: the discard of a conversation carries none")
		}
	} else if err := validID("conversation", r.Conversation); err != nil {
		return err
	}
	if err := firstError(validIDIfSet("project", r.Project), required("target", r.Target)); err != nil {
		return err
	}
	if r.At.IsZero() {
		return invalid("at: required")
	}
	if err := (ControlReply{Outcome: r.Outcome, Reason: r.Reason, Detail: r.Detail}).Validate(r.Control); err != nil {
		return err
	}
	if r.Kind == ControlRecordResulted && r.Outcome == OutcomePending {
		return invalid("outcome: a later result is never %s", r.Outcome)
	}
	var tell TellOutcome
	if d, ok := r.Detail.(TellDetail); ok {
		tell = d.Outcome
	}
	if r.Tell != tell {
		return invalid("tell: %q differs from the detail's %q", r.Tell, tell)
	}
	if r.Kind == ControlRecordResulted && r.Control == ControlTellSession && r.Tell == "" {
		return invalid("tell: a later result of a tell carries its tell outcome")
	}
	return nil
}

// Reply answers user words that a tell delivered: the session's answer, or
// the engine's in the session's place (design-flow "提问、答复、队列和信箱").
type Reply struct {
	// Pos is the reply's position in the reply stream, from 1.
	Pos uint64
	// ID identifies the reply; no two replies share it.
	ID string
	// Control is the identifier of the tell whose words are answered.
	Control ids.IdempotencyKey
	// Session is the session the words were told to.
	Session ids.SessionID
	// Owner is the object the session works for, such as its task or unit;
	// it is zero when flow manages no such session.
	Owner ObjectRef
	// Text is the answer; when ByEngine is true it says why the engine
	// answered.
	Text string
	// Words is flow's copy of the words answered, the text of the tell.
	Words string
	// ByEngine is true when the engine answered in the session's place.
	ByEngine bool
	// At is when the reply was written.
	At time.Time
}

// Validate returns nil when r is well formed: a position from 1; an ID; a
// Control that passes ids.ParseKey; a Session identifier; an Owner that is
// zero or of a known kind; a Text, which an answer by the engine needs as
// much as a session's; Words; and a write time. Otherwise it returns
// ErrInvalidRequest naming the field.
func (r Reply) Validate() error {
	if r.Pos == 0 {
		return invalid("pos: positions start at 1")
	}
	if err := required("id", r.ID); err != nil {
		return err
	}
	if _, err := ids.ParseKey(string(r.Control)); err != nil {
		return fmt.Errorf("%w: control: %w", ErrInvalidRequest, err)
	}
	if err := validID("session", r.Session); err != nil {
		return err
	}
	if r.Owner != (ObjectRef{}) && !r.Owner.Kind.Valid() {
		return invalid("owner: unknown kind %q", r.Owner.Kind)
	}
	if err := firstError(required("text", r.Text), required("words", r.Words)); err != nil {
		return err
	}
	if r.At.IsZero() {
		return invalid("at: required")
	}
	return nil
}

// ControlView is a control read by its identifier (design-flow "核心数据结构",
// row 控制的结果).
type ControlView struct {
	// Request is the call as recorded, with its payload decoded; it carries
	// the identifier, the conversation and the user's words.
	Request ControlRequest
	// Project, Target, Outcome and Reason are as in ControlRecord, with the
	// latest outcome.
	Project ids.ProjectID
	Target  string
	// Step is the step the control has reached, as flow names it.
	Step    string
	Outcome ControlOutcome
	Reason  string
	// Detail is as in ControlReply; for a tell it carries the current tell
	// outcome.
	Detail ControlDetail
	// RecordedAt is when the control was recorded at its call.
	RecordedAt time.Time
	// ResultAt is when the latest later result was recorded, nil while there
	// is none.
	ResultAt *time.Time
}

// ControlRecordPage is one page of the control-record stream.
type ControlRecordPage struct {
	Records []ControlRecord
	// Next is the position of the last record returned, or the position read
	// after when the page is empty.
	Next uint64
}

// ReplyPage is one page of the reply stream; Next is as in
// ControlRecordPage.
type ReplyPage struct {
	Replies []Reply
	Next    uint64
}

// Controls takes the user's controls and gives back their results and the
// replies to tells (design-flow "给 `intake` 的控制"; "给 `intake`、`dashboard`
// 和 `reconcile` 的查询").
//
// The reads run in the caller's transaction tx, a write transaction included,
// or in a read-only transaction of their own when tx is nil (package dbtx).
// Both streams follow the same rules: positions start at 1 and are allocated
// inside the writing transaction, so their order is commit order; a page
// holds the entries after the position after, ascending, at most limit of
// them; a limit below 1 is ErrInvalidRequest and an after beyond the tail
// ErrInvalidPosition; a tail is the last position, 0 when nothing was
// written.
type Controls interface {
	// Call executes req; it is called outside any transaction. The control
	// applies in full or not at all (design-flow "错误与失败语义"). A repeated
	// ID returns the first reply and acts once; the same ID with another kind
	// or target is ErrIDConflict. A request failing Validate is
	// ErrInvalidRequest and is not recorded. Any other error means flow did
	// not record the control and the caller may retry with the same ID. A
	// project registration returns once it is finished and a tell after one
	// delivery attempt; another control may return OutcomePending, its result
	// following on the control-record stream.
	Call(ctx context.Context, req ControlRequest) (ControlReply, error)
	// Control reads the control identified by id; ErrUnknownControl when
	// there is none.
	Control(ctx context.Context, tx *gorm.DB, id ids.IdempotencyKey) (ControlView, error)
	// ControlRecords reads the control-record stream after the position after.
	ControlRecords(ctx context.Context, tx *gorm.DB, after uint64, limit int) (ControlRecordPage, error)
	// ControlTail returns the last position of the control-record stream.
	ControlTail(ctx context.Context, tx *gorm.DB) (uint64, error)
	// Replies reads the reply stream after the position after.
	Replies(ctx context.Context, tx *gorm.DB, after uint64, limit int) (ReplyPage, error)
	// ReplyTail returns the last position of the reply stream.
	ReplyTail(ctx context.Context, tx *gorm.DB) (uint64, error)
}
