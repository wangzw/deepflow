package dashboard

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Conversations is dashboard's port over the conversations intake keeps. The
// semantics are intake's (design-intake "对话"); the module assembly adapts
// intake.Conversations to it and translates intake's errors to the sentinels
// of this package.
//
// Every method takes the tenant from ctx. List and ReadEntries run in the
// caller's read-only transaction tx. Create, Say and Discard open their own
// transaction. A repeat of a request with a known key returns the first
// result. Entry.Text is Markdown for replies and answers.
type Conversations interface {
	changeseq.Waiter

	// Create registers a conversation; an empty Project is a global one.
	Create(ctx context.Context, req CreateRequest) (ids.ConversationID, error)

	// List returns the conversations that are not discarded, newest ActiveAt
	// first.
	List(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]ConversationSummary, error)

	// ReadEntries returns the entries selected by r.
	ReadEntries(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, r EntryRange) (EntryPage, error)

	// ReadLive returns the part of the reply being written that starts at from.
	ReadLive(ctx context.Context, conv ids.ConversationID, from LivePosition) (LiveReply, error)

	// Say registers user words.
	Say(ctx context.Context, req SayRequest) (Entry, error)

	// Discard discards the conversation and returns its state afterwards.
	Discard(ctx context.Context, conv ids.ConversationID, key ids.IdempotencyKey) (ConversationState, error)
}

// CreateRequest asks for a new conversation.
type CreateRequest struct {
	Key     ids.IdempotencyKey `json:"key"`
	Project ids.ProjectID      `json:"project"`
}

// SayRequest carries user words.
type SayRequest struct {
	Conversation ids.ConversationID `json:"conversation"`
	Key          ids.IdempotencyKey `json:"key"`
	Text         string             `json:"text"`
}

// EntryNo numbers the entries of one conversation from 1.
type EntryNo int64

// EntryRange selects entries of a conversation in one of three forms: Tail
// (the newest Limit entries), Before > 0 (the newest Limit entries below
// Before), or the oldest Limit entries above After. Reread lists entry numbers
// returned in addition to the range.
type EntryRange struct {
	Tail   bool      `json:"tail"`
	Before EntryNo   `json:"before"`
	After  EntryNo   `json:"after"`
	Limit  int       `json:"limit"`
	Reread []EntryNo `json:"reread"`
}

// EntryPage is the result of ReadEntries. Entries ascend by No; Earlier is
// true when an entry exists below the range.
type EntryPage struct {
	Entries []Entry `json:"entries"`
	Earlier bool    `json:"earlier"`
}

// EntryKind is the kind of an entry.
type EntryKind string

const (
	EntryUser    EntryKind = "user"
	EntryReply   EntryKind = "reply"
	EntryControl EntryKind = "control"
	EntryTell    EntryKind = "tell"
	EntryAnswer  EntryKind = "answer"
)

// Entry is one item of a conversation. Exactly the pointer that matches Kind
// is set.
type Entry struct {
	No   EntryNo   `json:"no"`
	Kind EntryKind `json:"kind"`
	Time time.Time `json:"time"`
	Text string    `json:"text"`
	// Settled is true when no field of the entry changes any more.
	Settled bool `json:"settled"`

	User    *UserWords `json:"user"`
	Reply   *ReplyRun  `json:"reply"`
	Control *Control   `json:"control"`
	Tell    *Tell      `json:"tell"`
	Answer  *Answer    `json:"answer"`
}

// Delivery says how far the words of a user entry got.
type Delivery string

const (
	DeliveryReceived  Delivery = "received"
	DeliveryDelivered Delivery = "delivered"
	DeliveryNextReply Delivery = "next-reply"
)

// UserWords are the fields of a user entry.
type UserWords struct {
	Key              ids.IdempotencyKey `json:"key"`
	Delivery         Delivery           `json:"delivery"`
	FromConversation ids.ConversationID `json:"from_conversation"`
}

// ReplyRun are the fields of a reply entry.
type ReplyRun struct {
	Run ids.RunID `json:"run"`
}

// ControlOutcome is the result of a control entry.
type ControlOutcome string

const (
	ControlPending    ControlOutcome = "pending"
	ControlApplied    ControlOutcome = "applied"
	ControlNotApplied ControlOutcome = "not-applied"
)

// Control are the fields of a control entry.
type Control struct {
	Key     string         `json:"key"`
	Control string         `json:"control"`
	Target  string         `json:"target"`
	Words   string         `json:"words"`
	Outcome ControlOutcome `json:"outcome"`
	Reason  string         `json:"reason"`
}

// TellOutcome is the result of a tell entry.
type TellOutcome string

const (
	TellDelivered      TellOutcome = "delivered"
	TellHandedToEngine TellOutcome = "handed-to-engine"
	TellEnded          TellOutcome = "ended"
)

// Tell are the fields of a tell entry.
type Tell struct {
	Key     string        `json:"key"`
	Session ids.SessionID `json:"session"`
	Outcome TellOutcome   `json:"outcome"`
	Reason  string        `json:"reason"`
}

// Answer are the fields of an answer entry. Session is the session that
// asked.
type Answer struct {
	Session  ids.SessionID `json:"session"`
	Item     ids.ItemID    `json:"item"`
	Answers  EntryNo       `json:"answers"`
	Question string        `json:"question"`
}

// ConversationState is the state of a conversation.
type ConversationState string

const (
	StateIdle       ConversationState = "idle"
	StateReplying   ConversationState = "replying"
	StateRetrying   ConversationState = "retrying"
	StateStopped    ConversationState = "stopped"
	StateDiscarding ConversationState = "discarding"
	StateDiscarded  ConversationState = "discarded"
)

// StopReason says why a conversation is in StateStopped.
type StopReason string

const (
	StopLimit        StopReason = "limit"
	StopByUser       StopReason = "stopped"
	StopLoginExpired StopReason = "login-expired"
	StopRateLimited  StopReason = "rate-limited"
)

// ConversationSummary is what a list of conversations shows. Project is empty
// for a global conversation; Starting is set only while replying before any
// output exists; Stop is set only with StateStopped.
type ConversationSummary struct {
	ID        ids.ConversationID `json:"id"`
	Project   ids.ProjectID      `json:"project"`
	Title     string             `json:"title"`
	State     ConversationState  `json:"state"`
	Starting  bool               `json:"starting"`
	Stop      *StopReason        `json:"stop"`
	CreatedAt time.Time          `json:"created_at"`
	ActiveAt  time.Time          `json:"active_at"`
}

// LivePosition is where a reader of the live reply stands; From counts UTF-16
// code units.
type LivePosition struct {
	Run  ids.RunID `json:"run"`
	From int       `json:"from"`
}

// LiveReply is the text of the reply being written, from position From of
// Run, in UTF-16 code units.
type LiveReply struct {
	Run  ids.RunID `json:"run"`
	From int       `json:"from"`
	Text string    `json:"text"`
}
