package agent

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ChangeKind is the kind of a change record.
type ChangeKind string

// The change kinds. MessageConfirmed and SessionEnded occur on the assistant stream only.
const (
	ChangeOutcome          ChangeKind = "outcome"
	ChangeQuestionAsked    ChangeKind = "question_asked"
	ChangeQuestionAnswered ChangeKind = "question_answered"
	ChangeMessageConfirmed ChangeKind = "message_confirmed"
	ChangeSessionEnded     ChangeKind = "session_ended"
)

var changeKinds = []ChangeKind{
	ChangeOutcome, ChangeQuestionAsked, ChangeQuestionAnswered, ChangeMessageConfirmed, ChangeSessionEnded,
}

// ChangeKinds returns every ChangeKind constant in a new slice.
func ChangeKinds() []ChangeKind { return slices.Clone(changeKinds) }

// Valid reports whether k is one of the constants.
func (k ChangeKind) Valid() bool { return slices.Contains(changeKinds, k) }

// ParseChangeKind accepts exactly the text of the constants.
func ParseChangeKind(s string) (ChangeKind, error) { return parseEnum("change kind", changeKinds, s) }

// ChangeStream names one numbered sequence of change records: the assistant
// sessions' stream, or the stream of one project.
type ChangeStream string

// AssistantStream is the stream of all assistant sessions.
const AssistantStream ChangeStream = "assistant"

const projectStreamPrefix = "project:"

// ProjectStream returns the stream of project p.
func ProjectStream(p ids.ProjectID) ChangeStream {
	return ChangeStream(projectStreamPrefix + string(p))
}

// ParseChangeStream accepts "assistant" and "project:<project id>".
func ParseChangeStream(s string) (ChangeStream, error) {
	if s == string(AssistantStream) {
		return AssistantStream, nil
	}
	if rest, ok := strings.CutPrefix(s, projectStreamPrefix); ok {
		if _, err := ids.Parse[ids.ProjectID](rest); err != nil {
			return "", fmt.Errorf("%w: change stream: %w", ErrInvalidRequest, err)
		}
		return ChangeStream(s), nil
	}
	return "", invalid("unknown change stream %q", s)
}

// Project returns the project of a project stream.
func (s ChangeStream) Project() (ids.ProjectID, bool) {
	rest, ok := strings.CutPrefix(string(s), projectStreamPrefix)
	if !ok {
		return "", false
	}
	p, err := ids.Parse[ids.ProjectID](rest)
	return p, err == nil
}

// RunChange is one change record. Seq starts at 1 in each stream and rises by
// 1 with no gaps. Assistant sessions' changes go to AssistantStream, every
// other session's to the project stream of its owner's project, and question
// changes to the stream of the asked task's project.
//
// Per kind, exactly these fields are set besides Stream, Seq, Kind and At:
//   - outcome: Run, Session, Outcome.
//   - question_asked: Run and Session of the asker, Question.
//   - question_answered: Question, and Run of the answering run when the
//     answer came from a result (empty otherwise); Session is empty.
//   - message_confirmed (assistant stream): Run, Session, Message, Purpose.
//   - session_ended (assistant stream): Session.
type RunChange struct {
	Stream  ChangeStream
	Seq     uint64
	Kind    ChangeKind
	At      time.Time
	Run     ids.RunID
	Session ids.SessionID
	Outcome *Outcome
	// Question is a question_asked or question_answered change's question.
	Question QuestionID
	Message  MessageID
	Purpose  MessagePurpose
}
