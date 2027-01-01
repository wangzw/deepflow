package agent

import (
	"slices"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ModuleName is the name of the agent module.
const ModuleName = "agent"

// StartRequest starts a session and its first run. Image is the project's
// image, empty meaning the service default; agent derives every other launch
// setting. Message is the caller's Markdown for the message file.
type StartRequest struct {
	Key          ids.IdempotencyKey
	Kind         SessionKind
	Owner        Owner
	Image        string
	Message      string
	AllowedKinds []string
	Credentials  []string
}

// Validate checks the request without touching any state. The error wraps
// ErrInvalidRequest and names the field. Credentials are accepted only for
// engineer sessions.
func (r StartRequest) Validate() error {
	if _, err := ids.ParseKey(string(r.Key)); err != nil {
		return invalid("Key: %v", err)
	}
	if !r.Kind.Valid() {
		return invalid("Kind %q", string(r.Kind))
	}
	if err := r.Owner.ValidFor(r.Kind); err != nil {
		return err
	}
	if err := validateRunInput(r.Message, r.AllowedKinds, r.Credentials); err != nil {
		return err
	}
	if len(r.Credentials) > 0 && r.Kind != KindEngineer {
		return invalid("Credentials are accepted only for engineer sessions, not %s", r.Kind)
	}
	return nil
}

// ResumeRequest starts a new run on an existing session. EndedArchitect is
// required when the session is an ended architect and ignored otherwise.
type ResumeRequest struct {
	Key            ids.IdempotencyKey
	Session        ids.SessionID
	Message        string
	AllowedKinds   []string
	Credentials    []string
	EndedArchitect EndedArchitectMode
}

// Validate checks what can be checked without the session. The rules that
// need the session (credentials only for engineer, EndedArchitect) are
// checked by the implementation.
func (r ResumeRequest) Validate() error {
	if _, err := ids.ParseKey(string(r.Key)); err != nil {
		return invalid("Key: %v", err)
	}
	if _, err := ids.Parse[ids.SessionID](string(r.Session)); err != nil {
		return invalid("Session: %v", err)
	}
	if err := validateRunInput(r.Message, r.AllowedKinds, r.Credentials); err != nil {
		return err
	}
	if r.EndedArchitect != "" && !r.EndedArchitect.Valid() {
		return invalid("EndedArchitect %q", string(r.EndedArchitect))
	}
	return nil
}

func validateRunInput(message string, allowed, credentials []string) error {
	if strings.TrimSpace(message) == "" {
		return invalid("Message is blank")
	}
	if len(allowed) == 0 {
		return invalid("AllowedKinds is empty")
	}
	if err := distinctNonEmpty("AllowedKinds", allowed); err != nil {
		return err
	}
	return distinctNonEmpty("Credentials", credentials)
}

func distinctNonEmpty(field string, vs []string) error {
	seen := make(map[string]struct{}, len(vs))
	for _, v := range vs {
		if v == "" {
			return invalid("%s holds an empty name", field)
		}
		if _, dup := seen[v]; dup {
			return invalid("%s repeats %q", field, v)
		}
		seen[v] = struct{}{}
	}
	return nil
}

// Started is the answer to Start and Resume. Unknown is set when exec could
// not tell whether the command started; the caller then waits for the run's outcome.
type Started struct {
	Session       ids.SessionID
	Run           ids.RunID
	Unknown       bool
	UnknownReason string
}

func inList[T comparable](list []T, v T) bool { return len(list) == 0 || slices.Contains(list, v) }

// RunQuery selects runs. Empty lists do not restrict. A run matches when it
// passes every list and is running with Running set, or ended with Ended set
// and EndedAt in [EndedFrom, EndedTo), a zero bound being open.
type RunQuery struct {
	Runs      []ids.RunID
	Sessions  []ids.SessionID
	Projects  []ids.ProjectID
	Items     []ids.ItemID
	Kinds     []SessionKind
	Running   bool
	Ended     bool
	EndedFrom time.Time
	EndedTo   time.Time
}

// Validate requires Running or Ended, valid kinds and ordered bounds.
func (q RunQuery) Validate() error {
	if !q.Running && !q.Ended {
		return invalid("RunQuery needs Running or Ended")
	}
	for _, k := range q.Kinds {
		if !k.Valid() {
			return invalid("Kinds holds %q", string(k))
		}
	}
	if !q.EndedFrom.IsZero() && !q.EndedTo.IsZero() && q.EndedFrom.After(q.EndedTo) {
		return invalid("EndedFrom is after EndedTo")
	}
	return nil
}

// Matches reports whether r is selected by q.
func (q RunQuery) Matches(r RunRecord) bool {
	if !inList(q.Runs, r.ID) || !inList(q.Sessions, r.Session) || !inList(q.Projects, r.Owner.Project) ||
		!inList(q.Items, r.Owner.Item) || !inList(q.Kinds, r.Kind) {
		return false
	}
	if r.Outcome == nil {
		return q.Running
	}
	if !q.Ended {
		return false
	}
	if !q.EndedFrom.IsZero() && r.EndedAt.Before(q.EndedFrom) {
		return false
	}
	return q.EndedTo.IsZero() || r.EndedAt.Before(q.EndedTo)
}

// SessionQuery selects sessions. Empty lists do not restrict.
type SessionQuery struct {
	Sessions  []ids.SessionID
	Projects  []ids.ProjectID
	Items     []ids.ItemID
	Kinds     []SessionKind
	States    []SessionState
	Sandboxes []ids.SandboxID
}

// Validate requires valid kinds and states.
func (q SessionQuery) Validate() error {
	for _, k := range q.Kinds {
		if !k.Valid() {
			return invalid("Kinds holds %q", string(k))
		}
	}
	for _, s := range q.States {
		if !s.Valid() {
			return invalid("States holds %q", string(s))
		}
	}
	return nil
}

// Matches reports whether s is selected by q.
func (q SessionQuery) Matches(s SessionRecord) bool {
	return inList(q.Sessions, s.ID) && inList(q.Projects, s.Owner.Project) && inList(q.Items, s.Owner.Item) &&
		inList(q.Kinds, s.Kind) && inList(q.States, s.State) && inList(q.Sandboxes, s.SandboxID)
}
