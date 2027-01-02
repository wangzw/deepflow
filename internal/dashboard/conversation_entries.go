package dashboard

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// portError is the error of a failed port call: a fixed text, matching the
// cause with errors.Is and errors.As. The cause's text stays out of it, as it
// comes from a lower module and speed logs the text of a failed operation.
type portError struct {
	text  string
	cause error
}

func (e *portError) Error() string { return e.text }

func (e *portError) Unwrap() error { return e.cause }

func portFailure(op string, cause error) error {
	return &portError{text: "dashboard: " + op, cause: cause}
}

// sessionLabels resolves the sessions named on tell and answer entries. It has
// the method set of SessionLabels: the module assembly passes one adapter to
// every reader that needs it. Labels runs in tx or, when tx is nil, in a
// read-only transaction of its own; a session the lower modules do not know is
// absent from the result.
type sessionLabels interface {
	Labels(ctx context.Context, tx *gorm.DB, sessions []ids.SessionID) (map[ids.SessionID]SessionLabel, error)
}

// conversationConfig holds what the conversation feeds and routes need; every
// member is required.
type conversationConfig struct {
	Conversations Conversations
	Labels        sessionLabels
	Markdown      Markdown
}

// check returns an error naming every nil member of c.
func (c conversationConfig) check() error {
	var problems []string
	for _, m := range []struct {
		name    string
		missing bool
	}{
		{"Conversations", c.Conversations == nil},
		{"Labels", c.Labels == nil},
		{"Markdown", c.Markdown == nil},
	} {
		if m.missing {
			problems = append(problems, "nil "+m.name)
		}
	}
	return joinProblems("dashboard: conversations", problems)
}

// convertEntries turns intake's entries into the entries the page receives.
// Reply and answer entries get their text rendered into HTML; user, control
// and tell entries keep it as plain text. The sessions of all tell and answer
// entries are looked up with one call of Labels in tx; a failure of it fails
// the conversion, as does an entry with a member of another kind.
func (c conversationConfig) convertEntries(ctx context.Context, tx *gorm.DB, entries []Entry) ([]ConversationEntry, error) {
	var sessions []ids.SessionID
	for _, e := range entries {
		for _, m := range []struct {
			kind EntryKind
			set  bool
		}{
			{EntryUser, e.User != nil},
			{EntryReply, e.Reply != nil},
			{EntryControl, e.Control != nil},
			{EntryTell, e.Tell != nil},
			{EntryAnswer, e.Answer != nil},
		} {
			if m.set && m.kind != e.Kind {
				return nil, fmt.Errorf("dashboard: entry %d has the %s member of another kind", e.No, m.kind)
			}
		}
		switch {
		case e.Tell != nil:
			sessions = append(sessions, e.Tell.Session)
		case e.Answer != nil:
			sessions = append(sessions, e.Answer.Session)
		}
	}
	var labels map[ids.SessionID]SessionLabel
	if len(sessions) > 0 {
		var err error
		if labels, err = c.Labels.Labels(ctx, tx, sessions); err != nil {
			return nil, portFailure("session labels", err)
		}
	}
	labelOf := func(s ids.SessionID) *SessionLabel {
		l, ok := labels[s]
		if !ok {
			return nil
		}
		return &l
	}

	out := make([]ConversationEntry, 0, len(entries))
	for _, e := range entries {
		ce := ConversationEntry{No: e.No, Kind: e.Kind, Time: e.Time, Settled: e.Settled}
		switch e.Kind {
		case EntryReply, EntryAnswer:
			ce.HTML = c.Markdown.Block(e.Text)
		default:
			ce.Text = e.Text
		}
		if e.User != nil {
			u := *e.User
			ce.User = &u
		}
		if e.Reply != nil {
			r := *e.Reply
			ce.Reply = &r
		}
		if e.Control != nil {
			k := *e.Control
			ce.Control = &k
		}
		if e.Tell != nil {
			ce.Tell = &ConversationTell{
				Key:          e.Tell.Key,
				Session:      e.Tell.Session,
				SessionLabel: labelOf(e.Tell.Session),
				Outcome:      e.Tell.Outcome,
				Reason:       e.Tell.Reason,
			}
		}
		if e.Answer != nil {
			ce.Answer = &ConversationAnswer{
				Session:      e.Answer.Session,
				SessionLabel: labelOf(e.Answer.Session),
				Item:         e.Answer.Item,
				Answers:      e.Answer.Answers,
				Question:     e.Answer.Question,
			}
		}
		out = append(out, ce)
	}
	return out, nil
}
