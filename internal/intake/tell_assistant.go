package intake

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// tellAssistantRequest is a tell whose target is the assistant session of
// another conversation.
type tellAssistantRequest struct {
	// From is the caller's conversation.
	From ids.ConversationID
	// Key is the caller's key, unique within From.
	Key    string
	Target ids.SessionID
	Text   string
	At     time.Time
}

// tellAssistant appends req.Text as user words keyed "<From>:<Key>" and naming
// req.From to the conversation whose session is req.Target, hands them to
// disp.accept and registers the settled tell in From, in one transaction;
// after the commit it wakes the target and bumps seq once. A tell already in
// From under req.Key is returned and nothing else happens. A target being or
// already discarded receives nothing and the tell is TellEnded with the
// reason. An error wrapping ErrInvalidRequest means no conversation of the
// tenant has that session.
func tellAssistant(ctx context.Context, h *gorm.DB, disp dispatcher, seq bumper, req tellAssistantRequest) (Entry, error) {
	scoped, err := toolKey(req.From, req.Key)
	if err != nil {
		return Entry{}, err
	}
	var (
		tell    Entry
		created bool
		woken   ids.ConversationID
	)
	err = db.Transact(ctx, h, func(ctx context.Context, tx *gorm.DB) error {
		var prior entryRow
		lookErr := tx.Where("conversation_id = ? AND kind = ? AND key = ?", string(req.From), string(EntryTell), req.Key).
			Take(&prior).Error
		if lookErr == nil {
			tell = entryFromRow(prior)
			return nil
		}
		if !errors.Is(lookErr, gorm.ErrRecordNotFound) {
			return fmt.Errorf("intake: look up tell %q: %w", req.Key, lookErr)
		}
		var target conversationRow
		lookErr = tx.Select("id", "discard_requested_at", "discarded_at").
			Where("session_id = ?", string(req.Target)).Take(&target).Error
		if errors.Is(lookErr, gorm.ErrRecordNotFound) {
			return fmt.Errorf("%w: session: %s is no conversation's assistant session", ErrInvalidRequest, req.Target)
		}
		if lookErr != nil {
			return fmt.Errorf("intake: read the conversation of session %s: %w", req.Target, lookErr)
		}
		e := newEntry{
			Conversation: req.From, Kind: EntryTell, Time: req.At, Text: req.Text,
			Key: req.Key, Session: req.Target, Settled: true,
		}
		conv := ids.ConversationID(target.ID)
		switch {
		case target.DiscardedAt != nil:
			e.Outcome, e.Reason = string(TellEnded), fmt.Sprintf("conversation %s has been discarded", conv)
		case target.DiscardRequestedAt != nil:
			e.Outcome, e.Reason = string(TellEnded), fmt.Sprintf("conversation %s is being discarded", conv)
		default:
			outcome, fwdErr := tellForward(ctx, tx, disp, conv, scoped, req)
			if fwdErr != nil {
				return fwdErr
			}
			e.Outcome, woken = string(outcome), conv
		}
		var appendErr error
		tell, created, appendErr = appendEntry(ctx, tx, e)
		return appendErr
	})
	if err != nil {
		return Entry{}, err
	}
	if woken != "" {
		disp.wake(woken)
	}
	if created {
		seq.Bump()
	}
	return tell, nil
}

// tellForward appends req's words to conv as user words keyed scoped and
// naming req.From, hands them to disp in tx, and returns the tell outcome the
// acceptance means.
func tellForward(ctx context.Context, tx *gorm.DB, disp dispatcher, conv ids.ConversationID, scoped ids.IdempotencyKey, req tellAssistantRequest) (TellOutcome, error) {
	words, _, err := appendEntry(ctx, tx, newEntry{
		Conversation: conv, Kind: EntryUser, Time: req.At, Text: req.Text,
		Key: string(scoped), Delivery: DeliveryReceived, FromConversation: req.From,
	})
	if err != nil {
		return "", err
	}
	a, err := disp.accept(ctx, tx, conv, words.No)
	if err != nil {
		return "", fmt.Errorf("intake: accept forwarded words in %s: %w", conv, err)
	}
	switch a {
	case acceptDeliver:
		return TellDelivered, nil
	case acceptResume:
		return TellHandedToEngine, nil
	}
	return "", fmt.Errorf("intake: dispatcher answered unknown acceptance %d", a)
}
