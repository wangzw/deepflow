package intake

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// RegisteredProjects tells Create whether a project may hold conversations.
// The module assembly implements it over external.
type RegisteredProjects interface {
	// ProjectRegistered reports whether the registration of project is in
	// effect in the tenant of ctx. An unknown project and a first registration
	// not yet confirmed are false, not errors. It reads in tx, the caller's
	// write transaction, which is never nil, and writes nothing. Any error is
	// a failure.
	ProjectRegistered(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (bool, error)
}

// DiscardFlow hands the session of a discarding conversation to flow. The
// module assembly implements it over flow.
type DiscardFlow interface {
	// DiscardConversation hands session, the session of conv, to flow in the
	// tenant of ctx. key is the conversation's stored discard key, the key of
	// its first Discard. A repeat with the same conversation and key changes
	// nothing. It is called outside any transaction. Any error is a failure.
	DiscardConversation(ctx context.Context, conv ids.ConversationID, session ids.SessionID, key ids.IdempotencyKey) error
}
