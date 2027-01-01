package intake

import (
	"errors"

	"github.com/wangzw/deepflow/internal/base/errclass"
)

var (
	// ErrConversationNotFound is returned when the tenant has no such
	// conversation.
	ErrConversationNotFound = errors.New("intake: conversation not found")

	// ErrConversationDiscarded is returned when an operation is refused
	// because the conversation is being or has been discarded; the text says
	// which.
	ErrConversationDiscarded = errors.New("intake: conversation discarded")

	// ErrProjectNotRegistered is returned by Create when the project it names
	// is unknown to intake.
	ErrProjectNotRegistered = errors.New("intake: project not registered")

	// ErrInvalidRequest is matched by every error a Validate method returns;
	// the message names the field.
	ErrInvalidRequest = errors.New("intake: invalid request")
)

// errClass names err's class for a log record: the name of the intake
// sentinel it matches, else "failed". It never returns any text of err.
func errClass(err error) string {
	return errclass.Of(err,
		errclass.Named{Err: ErrNoCaller, Name: "no-caller"},
		errclass.Named{Err: ErrNotAssistant, Name: "not-assistant"},
		errclass.Named{Err: ErrConversationDiscarded, Name: "conversation-discarded"},
		errclass.Named{Err: ErrInvalidRequest, Name: "invalid-request"},
	)
}
