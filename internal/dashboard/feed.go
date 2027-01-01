package dashboard

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ConversationFeeds opens the conversation a connection shows. Open reads the
// part that goes into the snapshot in the caller's read-only transaction tx;
// the live reply is read outside it. For a conversation the tenant does not
// have it returns an OpenConversation with Gone set and a feed that never
// yields an event. Any other error is a failure on which the caller closes the
// connection. It takes the tenant from ctx.
type ConversationFeeds interface {
	Open(ctx context.Context, tx *gorm.DB, conv ids.ConversationID) (*OpenConversation, ConversationFeed, error)
}

// ConversationFeed yields what changed in one open conversation. Next returns
// the MessageEvent and ReplyEvent values produced since the previous call, or
// since Open for the first call, in order and none repeated; an empty result
// means nothing changed. Calling it when nothing changed is harmless. An error
// is a failure on which the caller closes the connection. Not safe for
// concurrent use.
type ConversationFeed interface {
	Next(ctx context.Context) ([]Event, error)
}
