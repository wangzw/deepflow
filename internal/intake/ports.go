package intake

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// acceptance is the dispatcher's answer for a registered user entry.
type acceptance int

const (
	// acceptDeliver means a run is active and the entry is marked for it.
	acceptDeliver acceptance = iota + 1
	// acceptResume means a start or resume was planned for the conversation.
	acceptResume
)

// dispatcher starts, resumes and feeds assistant sessions. Implemented by the
// dispatch unit; used by Say and by the tell tool.
type dispatcher interface {
	// accept runs in the transaction that registered user entry no. With no
	// active run it plans a start or resume (key, entries, digest target);
	// otherwise it marks the entry for the active run. It writes through tx
	// only and does not commit.
	accept(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, no EntryNo) (acceptance, error)

	// wake is called after the registering transaction, or a discard,
	// committed. It never blocks.
	wake(conv ids.ConversationID)
}

// digestPosition is the digester's opaque read position over its sources.
// Empty means none. Everyone but the digester only stores and copies it.
type digestPosition string

// digestRequest asks for the digest of a conversation between two positions.
type digestRequest struct {
	Conversation ids.ConversationID
	Project      ids.ProjectID
	From, To     digestPosition
}

// digest is the rendered text handed to the assistant session.
type digest struct {
	Text      string
	Truncated bool
}

// digester renders the recent state ("近况") for a session. Implemented by
// the digest unit.
type digester interface {
	// tail returns the committed end of every source, read in tx. The caller
	// owns tx and stores the result.
	tail(ctx context.Context, tx *gorm.DB) (digestPosition, error)

	// render returns the digest between req.From and req.To, read in tx.
	render(ctx context.Context, tx *gorm.DB, req digestRequest) (digest, error)
}

// liveReplies serves the reply text of a run while it is being written.
// Implemented by the live-reply unit.
type liveReplies interface {
	// read returns the live reply of conv from position from.
	read(ctx context.Context, conv ids.ConversationID, from LivePosition) (LiveReply, error)

	// watch starts following the output of run. It is idempotent, following
	// ends with the output, and ctx carries the conversation's tenant; only
	// its values are used. The dispatcher calls it when it learns a run
	// identifier and again for active runs after a restart.
	watch(ctx context.Context, conv ids.ConversationID, run ids.RunID)
}

// bumper advances intake's change sequence. Every write path bumps once,
// after its own transaction committed.
type bumper interface {
	Bump()
}
