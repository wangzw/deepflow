package agent

import (
	"fmt"
	"slices"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// MessageID identifies a message within a run. Callers generate it for user
// messages; agent generates it for first inputs and stop messages.
type MessageID string

// ParseMessageID returns s as a MessageID under the text rules of ids.ParseKey.
func ParseMessageID(s string) (MessageID, error) {
	if _, err := ids.ParseKey(s); err != nil {
		return "", fmt.Errorf("%w: message id: %w", ErrInvalidRequest, err)
	}
	return MessageID(s), nil
}

// QuestionID is an opaque question identifier, unique within a tenant.
type QuestionID string

// ParseQuestionID returns s as a QuestionID under the text rules of ids.ParseKey.
func ParseQuestionID(s string) (QuestionID, error) {
	if _, err := ids.ParseKey(s); err != nil {
		return "", fmt.Errorf("%w: question id: %w", ErrInvalidRequest, err)
	}
	return QuestionID(s), nil
}

func parseEnum[T ~string](name string, all []T, s string) (T, error) {
	for _, v := range all {
		if string(v) == s {
			return v, nil
		}
	}
	return "", fmt.Errorf("%w: unknown %s %q", ErrInvalidRequest, name, s)
}

// SessionKind is the kind of a session.
type SessionKind string

// The session kinds.
const (
	KindArchitect  SessionKind = "architect"
	KindEngineer   SessionKind = "engineer"
	KindReviewer   SessionKind = "reviewer"
	KindTriager    SessionKind = "triager"
	KindDispatcher SessionKind = "dispatcher"
	KindAssistant  SessionKind = "assistant"
)

var sessionKinds = []SessionKind{KindArchitect, KindEngineer, KindReviewer, KindTriager, KindDispatcher, KindAssistant}

// SessionKinds returns every SessionKind constant in a new slice.
func SessionKinds() []SessionKind { return slices.Clone(sessionKinds) }

// Valid reports whether k is one of the constants.
func (k SessionKind) Valid() bool { return slices.Contains(sessionKinds, k) }

// ParseSessionKind accepts exactly the text of the constants.
func ParseSessionKind(s string) (SessionKind, error) {
	return parseEnum("session kind", sessionKinds, s)
}

// SessionState is the state of a session.
type SessionState string

// The session states.
const (
	SessionIdle    SessionState = "idle"
	SessionRunning SessionState = "running"
	SessionEnded   SessionState = "ended"
)

var sessionStates = []SessionState{SessionIdle, SessionRunning, SessionEnded}

// SessionStates returns every SessionState constant in a new slice.
func SessionStates() []SessionState { return slices.Clone(sessionStates) }

// Valid reports whether s is one of the constants.
func (s SessionState) Valid() bool { return slices.Contains(sessionStates, s) }

// ParseSessionState accepts exactly the text of the constants.
func ParseSessionState(s string) (SessionState, error) {
	return parseEnum("session state", sessionStates, s)
}

// Layer is the level of the work a session belongs to.
type Layer string

// The layers.
const (
	LayerUnit    Layer = "unit"
	LayerTask    Layer = "task"
	LayerProject Layer = "project"
	LayerService Layer = "service"
)

var layers = []Layer{LayerUnit, LayerTask, LayerProject, LayerService}

// Valid reports whether l is one of the constants.
func (l Layer) Valid() bool { return slices.Contains(layers, l) }

// ParseLayer accepts exactly the text of the constants.
func ParseLayer(s string) (Layer, error) { return parseEnum("layer", layers, s) }

// EndedArchitectMode says how an ended architect session is resumed.
type EndedArchitectMode string

// The modes of resuming an ended architect session.
const (
	EndedReplyOnly EndedArchitectMode = "reply_only"
	EndedReopen    EndedArchitectMode = "reopen"
)

var endedArchitectModes = []EndedArchitectMode{EndedReplyOnly, EndedReopen}

// Valid reports whether m is one of the constants.
func (m EndedArchitectMode) Valid() bool { return slices.Contains(endedArchitectModes, m) }

// ParseEndedArchitectMode accepts exactly the text of the constants.
func ParseEndedArchitectMode(s string) (EndedArchitectMode, error) {
	return parseEnum("ended architect mode", endedArchitectModes, s)
}

// Owner names what a session belongs to. ValidFor states which fields each
// session kind requires.
type Owner struct {
	Project      ids.ProjectID
	Item         ids.ItemID
	Submission   ids.SubmissionID
	Report       ids.ReportID
	Conversation ids.ConversationID
}

// ValidFor checks that the fields k requires are set and all others are empty.
// The error wraps ErrInvalidRequest and names the field.
func (o Owner) ValidFor(k SessionKind) error {
	var project, item, submission, report, conversation bool
	switch k {
	case KindArchitect, KindEngineer:
		project, item = true, true
	case KindReviewer:
		project, item, submission = true, true, true
	case KindTriager:
		project, report = true, true
	case KindDispatcher:
		project = true
	case KindAssistant:
		conversation = true
	default:
		return invalid("session kind %q", string(k))
	}
	check := func(field string, value string, required bool) error {
		if required && value == "" {
			return invalid("owner.%s is required for a %s session", field, k)
		}
		if !required && value != "" {
			return invalid("owner.%s must be empty for a %s session", field, k)
		}
		return nil
	}
	for _, c := range []struct {
		field, value string
		required     bool
	}{
		{"Item", string(o.Item), item},
		{"Submission", string(o.Submission), submission},
		{"Report", string(o.Report), report},
		{"Conversation", string(o.Conversation), conversation},
	} {
		if err := check(c.field, c.value, c.required); err != nil {
			return err
		}
	}
	if k == KindAssistant {
		return nil
	}
	return check("Project", string(o.Project), project)
}

// LayerOf returns the layer of a session of kind k owned by o, or the empty
// (invalid) layer for an invalid kind.
func LayerOf(k SessionKind, o Owner) Layer {
	switch k {
	case KindEngineer, KindReviewer:
		return LayerUnit
	case KindArchitect:
		return LayerTask
	case KindTriager, KindDispatcher:
		return LayerProject
	case KindAssistant:
		if o.Project == "" {
			return LayerService
		}
		return LayerProject
	}
	return ""
}

// Caller is the run that made a call, as agent identified it.
type Caller struct {
	Tenant  tenant.ID
	Run     ids.RunID
	Session ids.SessionID
	Kind    SessionKind
	Owner   Owner
	// Live is true while the run has no outcome.
	Live bool
}
