package intake

import (
	"context"
	"errors"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// SessionKind is the kind of the session a run belongs to. Only
// SessionKindAssistant has a meaning for intake; every other value is one of
// agent's names and opaque here.
type SessionKind string

// SessionKindAssistant is the kind of the assistant session.
const SessionKindAssistant SessionKind = "assistant"

// Caller is the session that made a tool call, as agent's layer identified it.
type Caller struct {
	Run     ids.RunID
	Session ids.SessionID
	Kind    SessionKind
	// Conversation is set for assistant sessions only.
	Conversation ids.ConversationID
	// Project is empty for the global assistant session.
	Project ids.ProjectID
	Tenant  tenant.ID
}

// Assistant reports whether the caller is an assistant session.
func (c Caller) Assistant() bool { return c.Kind == SessionKindAssistant }

// Audience says which sessions may call a tool.
type Audience int

const (
	// AudienceAll admits every identified session: the query tools.
	AudienceAll Audience = iota
	// AudienceAssistant admits assistant sessions only: the tell and control
	// tools.
	AudienceAssistant
)

var (
	// ErrNoCaller is returned when the request carries no recognised run, or
	// the caller's tenant is not the request context's.
	ErrNoCaller = errors.New("intake: no caller")

	// ErrNotAssistant is returned when a tool of AudienceAssistant is called
	// by a session that is not an assistant session.
	ErrNotAssistant = errors.New("intake: caller is not an assistant session")
)

// CallerSource is the port to agent, whose layer identified the run that made
// the request. intake reads no header or token itself. The adapter belongs to
// the assembly.
type CallerSource interface {
	// CallerOf returns the caller of the request ctx belongs to, or
	// ErrNoCaller when the request carries no recognised run. Any other error
	// is a failure.
	CallerOf(ctx context.Context) (Caller, error)
}

// toolGuard admits tool calls and logs them. It is applied by newTool to every
// tool.
type toolGuard interface {
	// admit resolves the caller of a call to toolID. It returns ErrNoCaller
	// when there is no caller or its tenant is not the context's, ErrNotAssistant
	// when aud is AudienceAssistant and the caller is not an assistant session,
	// and ErrConversationDiscarded when aud is AudienceAssistant and the
	// caller's conversation is being or has been discarded.
	admit(ctx context.Context, toolID string, aud Audience) (Caller, error)

	// finish writes the tool-call log after the handler ran; err is the
	// handler's error.
	finish(ctx context.Context, c Caller, toolID string, err error)
}
