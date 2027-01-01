package dashboard

import "errors"

var (
	// ErrConversationNotFound is returned by Conversations when the tenant has
	// no such conversation.
	ErrConversationNotFound = errors.New("dashboard: conversation not found")

	// ErrConversationDiscarded is returned by Conversations when an operation
	// is refused because the conversation is being or has been discarded.
	ErrConversationDiscarded = errors.New("dashboard: conversation discarded")

	// ErrProjectNotRegistered is returned by Conversations.Create when the
	// project it names is unknown.
	ErrProjectNotRegistered = errors.New("dashboard: project not registered")

	// ErrInvalidRequest is returned by Conversations when a request is
	// malformed; the message names the field.
	ErrInvalidRequest = errors.New("dashboard: invalid request")
)
