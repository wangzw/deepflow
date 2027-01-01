package intake

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// EntryNo numbers the entries of one conversation from 1 in registration
// order.
type EntryNo int64

// EntryKind is the kind of an entry (design-intake "核心数据结构"). The string
// values are stored and mirrored by dashboard.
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
	No   EntryNo
	Kind EntryKind
	Time time.Time
	Text string
	// Settled is true when no field of the entry will change any more; a
	// reader rereads the entries that are not settled.
	Settled bool

	User    *UserWords
	Reply   *Reply
	Control *Control
	Tell    *Tell
	Answer  *Answer
}

// Delivery says how far the words of a user entry got. The string values are
// mirrored by dashboard.
type Delivery string

const (
	DeliveryReceived  Delivery = "received"
	DeliveryDelivered Delivery = "delivered"
	DeliveryNextReply Delivery = "next-reply"
)

// UserWords are the fields of an EntryUser entry.
type UserWords struct {
	Key              ids.IdempotencyKey
	Delivery         Delivery
	FromConversation ids.ConversationID
}

// Reply are the fields of an EntryReply entry.
type Reply struct {
	// Run is the run that produced the reply.
	Run ids.RunID
}

// ControlOutcome is the result of a control entry. The string values are
// mirrored by dashboard.
type ControlOutcome string

const (
	ControlPending    ControlOutcome = "pending"
	ControlApplied    ControlOutcome = "applied"
	ControlNotApplied ControlOutcome = "not-applied"
)

// Control are the fields of an EntryControl entry.
type Control struct {
	Key     string
	Control string
	Target  string
	Words   string
	Outcome ControlOutcome
	Reason  string
}

// TellOutcome is the result of a tell entry. The string values are mirrored by
// dashboard.
type TellOutcome string

const (
	TellDelivered      TellOutcome = "delivered"
	TellHandedToEngine TellOutcome = "handed-to-engine"
	TellEnded          TellOutcome = "ended"
)

// Tell are the fields of an EntryTell entry.
type Tell struct {
	Key string
	// Session is the target. It is empty while the entry holds only what flow
	// reported for a tell whose registration was lost, until a retry with the
	// same key registers the tell on it; the entry is not settled until then.
	Session ids.SessionID
	Outcome TellOutcome
	Reason  string
}

// Answer are the fields of an EntryAnswer entry.
type Answer struct {
	// Session is the session that answered.
	Session  ids.SessionID
	Item     ids.ItemID
	Answers  EntryNo
	Question string
}
