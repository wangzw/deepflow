package intake

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ConversationState is the state of a conversation as design-intake "状态一览"
// defines it. The string values are stored and mirrored by dashboard.
type ConversationState string

const (
	StateIdle       ConversationState = "idle"
	StateReplying   ConversationState = "replying"
	StateRetrying   ConversationState = "retrying"
	StateStopped    ConversationState = "stopped"
	StateDiscarding ConversationState = "discarding"
	StateDiscarded  ConversationState = "discarded"
)

// StopReason says why a conversation is in StateStopped. The string values are
// mirrored by dashboard.
type StopReason string

const (
	StopLimit        StopReason = "limit"
	StopByUser       StopReason = "stopped"
	StopLoginExpired StopReason = "login-expired"
	StopRateLimited  StopReason = "rate-limited"
)

// ConversationSummary is what a list of conversations shows.
type ConversationSummary struct {
	ID ids.ConversationID
	// Project is empty for a global conversation.
	Project ids.ProjectID
	// Title is the beginning of the first user entry, empty before it.
	Title string
	State ConversationState
	// Starting is set only with StateReplying, while no run identifier or no
	// output exists yet.
	Starting bool
	// Stop is set only with StateStopped.
	Stop      StopReason
	CreatedAt time.Time
	ActiveAt  time.Time
}
