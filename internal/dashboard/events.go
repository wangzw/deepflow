package dashboard

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// OpenEntriesLimit is the number of newest entries of the open conversation a
// snapshot carries.
const OpenEntriesLimit = 50

// Event is one event of the stream. Only SnapshotEvent, UpdateEvent,
// MessageEvent, ReplyEvent and PingEvent implement it, as values and as
// pointers. EventName returns the SSE event name.
type Event interface {
	EventName() string
	check() error
}

// SnapshotEvent is the first event of a connection. Today is the host-local
// date of Now. Project echoes the stream's project parameter and is nil
// without one. Blocks holds the encoded value of every block, keyed by block
// name. Conversation is the conversation the stream names, nil when it names
// none.
type SnapshotEvent struct {
	Now          time.Time                     `json:"now"`
	Today        Date                          `json:"today"`
	PageVersion  string                        `json:"page_version"`
	Project      *ids.ProjectID                `json:"project"`
	Blocks       map[BlockName]json.RawMessage `json:"blocks"`
	Conversation *OpenConversation             `json:"conversation"`
}

// UpdateEvent carries the encoded values of the blocks that changed, at least
// one, keyed by block name. Today is the host-local date of Now.
type UpdateEvent struct {
	Now    time.Time                     `json:"now"`
	Today  Date                          `json:"today"`
	Blocks map[BlockName]json.RawMessage `json:"blocks"`
}

// MessageEvent carries an entry of the open conversation that is new or has
// changed. A reply entry of the run named by the live reply ends that live
// reply.
type MessageEvent struct {
	Conversation ids.ConversationID `json:"conversation"`
	Entry        ConversationEntry  `json:"entry"`
}

// ReplyEvent carries text added to the live reply of Run of the open
// conversation, starting at From in UTF-16 code units.
type ReplyEvent struct {
	Conversation ids.ConversationID `json:"conversation"`
	Run          ids.RunID          `json:"run"`
	From         int                `json:"from"`
	Text         string             `json:"text"`
}

// PingEvent is sent on a connection that has been quiet; its data is {}.
type PingEvent struct{}

// EventName returns "snapshot".
func (SnapshotEvent) EventName() string { return "snapshot" }

// EventName returns "update".
func (UpdateEvent) EventName() string { return "update" }

// EventName returns "message".
func (MessageEvent) EventName() string { return "message" }

// EventName returns "reply".
func (ReplyEvent) EventName() string { return "reply" }

// EventName returns "ping".
func (PingEvent) EventName() string { return "ping" }

func (e SnapshotEvent) check() error { return checkBlocks(e.Blocks, true) }

func (e UpdateEvent) check() error { return checkBlocks(e.Blocks, false) }

func (MessageEvent) check() error { return nil }

func (ReplyEvent) check() error { return nil }

func (PingEvent) check() error { return nil }

// OpenConversation is the conversation a snapshot carries. Gone is true when
// the tenant has no such conversation; Entries is then empty and Live nil.
// Entries are the newest OpenEntriesLimit entries, ascending by number, and
// Earlier is true when an entry exists below them. Live is the reply being
// written, nil when no run of the conversation is producing output.
type OpenConversation struct {
	ID      ids.ConversationID  `json:"id"`
	Gone    bool                `json:"gone"`
	Entries []ConversationEntry `json:"entries"`
	Earlier bool                `json:"earlier"`
	Live    *LiveReply          `json:"live"`
}

// ConversationEntry is an entry of a conversation as the page receives it.
// Exactly the member that matches Kind is non-nil. Text carries the words of
// user, control and tell entries, HTML the rendered text of reply and answer
// entries; the other one is empty.
type ConversationEntry struct {
	No      EntryNo             `json:"no"`
	Kind    EntryKind           `json:"kind"`
	Time    time.Time           `json:"time"`
	Settled bool                `json:"settled"`
	Text    string              `json:"text"`
	HTML    HTML                `json:"html"`
	User    *UserWords          `json:"user" nullable:"true"`
	Reply   *ReplyRun           `json:"reply" nullable:"true"`
	Control *Control            `json:"control" nullable:"true"`
	Tell    *ConversationTell   `json:"tell" nullable:"true"`
	Answer  *ConversationAnswer `json:"answer" nullable:"true"`
}

// ConversationTell is a tell entry as the page receives it: the fields of
// Tell, and SessionLabel naming Session, the session the words went to, with
// its kind and its task or unit. SessionLabel is nil only when the session
// cannot be resolved.
type ConversationTell struct {
	Key          string        `json:"key"`
	Session      ids.SessionID `json:"session"`
	SessionLabel *SessionLabel `json:"session_label" nullable:"true"`
	Outcome      TellOutcome   `json:"outcome"`
	Reason       string        `json:"reason"`
}

// ConversationAnswer is an answer entry as the page receives it: the fields
// of Answer, and SessionLabel naming Session, the session the answer came
// from, with its kind and its task or unit. SessionLabel is nil only when the
// session cannot be resolved.
type ConversationAnswer struct {
	Session      ids.SessionID `json:"session"`
	SessionLabel *SessionLabel `json:"session_label" nullable:"true"`
	Item         ids.ItemID    `json:"item"`
	Answers      EntryNo       `json:"answers"`
	Question     string        `json:"question"`
}

// Encode returns the SSE event name and data of e. The data is one JSON
// object without a line break. Encode refuses a nil event, a SnapshotEvent
// lacking any block of BlockNames, an UpdateEvent without blocks, and a block
// keyed by an unknown name or holding no value.
func Encode(e Event) (name string, data []byte, err error) {
	if e == nil {
		return "", nil, errors.New("dashboard: encode: nil event")
	}
	if v := reflect.ValueOf(e); v.Kind() == reflect.Pointer && v.IsNil() {
		return "", nil, fmt.Errorf("dashboard: encode: nil %s", v.Type())
	}
	name = e.EventName()
	if err = e.check(); err != nil {
		return "", nil, fmt.Errorf("dashboard: encode %s: %w", name, err)
	}
	if data, err = json.Marshal(e); err != nil {
		return "", nil, fmt.Errorf("dashboard: encode %s: %w", name, err)
	}
	return name, data, nil
}

func checkBlocks(blocks map[BlockName]json.RawMessage, all bool) error {
	var problems []string
	if !all && len(blocks) == 0 {
		problems = append(problems, "no block")
	}
	known := map[BlockName]bool{}
	for _, n := range BlockNames() {
		known[n] = true
		if _, ok := blocks[n]; all && !ok {
			problems = append(problems, fmt.Sprintf("no block %q", n))
		}
	}
	var bad []string
	for n, raw := range blocks {
		switch v := bytes.TrimSpace(raw); {
		case !known[n]:
			bad = append(bad, fmt.Sprintf("unknown block %q", n))
		case len(v) == 0 || bytes.Equal(v, []byte("null")):
			bad = append(bad, fmt.Sprintf("no value for block %q", n))
		}
	}
	slices.Sort(bad)
	return joinProblems("blocks", append(problems, bad...))
}
