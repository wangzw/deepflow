package port

import "github.com/wangzw/deepflow/internal/agent"

// Briefs produces the role brief and the message file handed to a session.
type Briefs interface {
	// RoleBrief returns the brief of a session kind. platform is external's
	// section on reading the code hosting platform.
	RoleBrief(kind agent.SessionKind, platform string) (RoleBrief, error)

	// MessageFile renders the message file of one run.
	MessageFile(in MessageFileInput) ([]byte, error)
}

// RoleBrief is a role brief and its version.
type RoleBrief struct {
	Text, Version string
}

// MessageFileInput is what the message file is rendered from.
type MessageFileInput struct {
	Kind         agent.SessionKind
	Message      string
	RunDir       string
	AllowedKinds []string
}
