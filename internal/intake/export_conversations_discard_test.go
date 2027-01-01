package intake

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ConversationsResumeDiscards is the service's resumeDiscards method.
var ConversationsResumeDiscards = (*conversationService).resumeDiscards

// conversationDispatchProbe calls its hooks before passing each call on to
// the dispatcher it wraps.
type conversationDispatchProbe struct {
	dispatcher
	onAccept func(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, no EntryNo)
	onWake   func(conv ids.ConversationID)
}

func (p *conversationDispatchProbe) accept(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, no EntryNo) (acceptance, error) {
	p.onAccept(ctx, tx, conv, no)
	return p.dispatcher.accept(ctx, tx, conv, no)
}

func (p *conversationDispatchProbe) wake(conv ids.ConversationID) {
	p.onWake(conv)
	p.dispatcher.wake(conv)
}

// ConversationsProbeDispatch returns c with its dispatcher wrapped so that
// onAccept runs inside every accept, with accept's transaction, and onWake
// before every wake.
func ConversationsProbeDispatch(c ConversationsConfig,
	onAccept func(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, no EntryNo),
	onWake func(conv ids.ConversationID),
) ConversationsConfig {
	c.Dispatch = &conversationDispatchProbe{dispatcher: c.Dispatch, onAccept: onAccept, onWake: onWake}
	return c
}
