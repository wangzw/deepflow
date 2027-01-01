package intake

import (
	"context"
	"errors"
	"fmt"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// guardConfig is what newGuard needs. Both fields are required.
type guardConfig struct {
	// DB reads intake's conversations; the guard writes no table.
	DB *gorm.DB
	// Callers identifies the caller of a request.
	Callers CallerSource
}

// guard is the toolGuard every tool is built with. It is safe for concurrent
// use.
type guard struct {
	db      *gorm.DB
	callers CallerSource
}

var _ toolGuard = (*guard)(nil)

// newGuard returns the guard over c. It returns an error naming the field when
// a field of c is missing.
func newGuard(c guardConfig) (*guard, error) {
	switch {
	case c.DB == nil:
		return nil, errors.New("intake: guard config: DB is missing")
	case c.Callers == nil:
		return nil, errors.New("intake: guard config: Callers is missing")
	}
	return &guard{db: c.DB, callers: c.Callers}, nil
}

// admit implements toolGuard. Source errors are returned unchanged; an
// assistant caller whose conversation intake does not have is a failure
// wrapping ErrConversationNotFound. A call that is not admitted is logged here.
func (g *guard) admit(ctx context.Context, toolID string, aud Audience) (Caller, error) {
	c, err := g.callers.CallerOf(ctx)
	if err != nil {
		guardLog(ctx, nil, toolID, err, false)
		return Caller{}, err
	}
	if err = g.check(ctx, c, aud); err != nil {
		guardLog(ctx, &c, toolID, err, false)
		return Caller{}, err
	}
	return c, nil
}

// check admits c for aud in the request ctx. Every audience other than
// AudienceAll is treated as AudienceAssistant.
func (g *guard) check(ctx context.Context, c Caller, aud Audience) error {
	t, ok := tenant.FromContext(ctx)
	if !ok {
		return fmt.Errorf("%w: the request has no tenant", ErrNoCaller)
	}
	if t != c.Tenant {
		return fmt.Errorf("%w: the run's tenant is not the request's", ErrNoCaller)
	}
	if aud == AudienceAll {
		return nil
	}
	if !c.Assistant() {
		return fmt.Errorf("%w: session kind %q", ErrNotAssistant, c.Kind)
	}
	return g.conversationOpen(ctx, c.Conversation)
}

// conversationOpen returns nil when conv is a conversation of the request's
// tenant that is neither being nor already discarded.
func (g *guard) conversationOpen(ctx context.Context, conv ids.ConversationID) error {
	if conv == "" {
		return fmt.Errorf("intake: assistant caller without a conversation: %w", ErrConversationNotFound)
	}
	var row conversationRow
	err := dbtx.ReadOnly(ctx, g.db, nil, func(tx *gorm.DB) error {
		return tx.Select("discard_requested_at", "discarded_at").
			Where("id = ?", string(conv)).Take(&row).Error
	})
	switch {
	case errors.Is(err, gorm.ErrRecordNotFound):
		return fmt.Errorf("intake: caller's conversation %s: %w", conv, ErrConversationNotFound)
	case err != nil:
		return fmt.Errorf("intake: read caller's conversation %s: %w", conv, err)
	case row.DiscardedAt != nil:
		return fmt.Errorf("%w: conversation %s has been discarded", ErrConversationDiscarded, conv)
	case row.DiscardRequestedAt != nil:
		return fmt.Errorf("%w: conversation %s is being discarded", ErrConversationDiscarded, conv)
	}
	return nil
}
