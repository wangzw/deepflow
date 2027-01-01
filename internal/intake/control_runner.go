package intake

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// controlWordsFunc returns the user's words run received in conversation,
// read in tx, the caller's transaction: verbatim and possibly empty. An
// error is a failure.
type controlWordsFunc func(ctx context.Context, tx *gorm.DB, conversation ids.ConversationID, run ids.RunID) (string, error)

// newControlRunner returns the controlRunner that writes control entries
// through handle, reads the run's words with words inside the registering
// transaction, stamps times from clk and bumps seq once after each committed
// change.
func newControlRunner(handle *gorm.DB, seq bumper, clk clock.Clock, words controlWordsFunc) controlRunner {
	return &controlSkeleton{db: handle, seq: seq, clk: clk, words: words}
}

type controlSkeleton struct {
	db    *gorm.DB
	seq   bumper
	clk   clock.Clock
	words controlWordsFunc
}

func (s *controlSkeleton) run(ctx context.Context, c Caller, call controlCall) (controlRecord, error) {
	if c.Conversation == "" {
		return controlRecord{}, fmt.Errorf("%w: the caller has no conversation", ErrNotAssistant)
	}
	key, err := toolKey(c.Conversation, call.Key)
	if err != nil {
		return controlRecord{}, err
	}
	e, err := s.register(ctx, c, call)
	if err != nil {
		return controlRecord{}, err
	}
	if e.Settled && !call.Keyed {
		return controlRecordOf(e), nil
	}
	reply, err := call.Invoke(ctx, ControlOrigin{Key: key, Conversation: c.Conversation, Words: e.Control.Words})
	if err != nil {
		return controlRecord{}, err
	}
	if err = controlReplyValid(call.Control, reply); err != nil {
		return controlRecord{}, err
	}
	if e, err = s.finish(ctx, c.Conversation, e.No, reply); err != nil {
		return controlRecord{}, err
	}
	return controlRecordOf(e), nil
}

// register returns the control entry of call's key in the caller's
// conversation, appending it as pending with the run's words when absent.
func (s *controlSkeleton) register(ctx context.Context, c Caller, call controlCall) (Entry, error) {
	var (
		e        Entry
		appended bool
	)
	err := db.Transact(ctx, s.db, func(ctx context.Context, tx *gorm.DB) error {
		if err := controlConversationOpen(ctx, tx, c.Conversation); err != nil {
			return err
		}
		var found bool
		var err error
		if e, found, err = controlEntryByKey(ctx, tx, c.Conversation, call.Key); err != nil {
			return err
		}
		if !found {
			words, werr := s.words(ctx, tx, c.Conversation, c.Run)
			if werr != nil {
				return fmt.Errorf("intake: read the words of run %s: %w", c.Run, werr)
			}
			e, appended, err = appendEntry(ctx, tx, newEntry{
				Conversation: c.Conversation,
				Kind:         EntryControl,
				Time:         s.clk.Now(),
				Key:          call.Key,
				Run:          c.Run,
				Control:      call.Control,
				Target:       call.Target,
				Words:        words,
				Outcome:      string(ControlPending),
			})
			if err != nil {
				return err
			}
		}
		if e.Control.Control != call.Control || e.Control.Target != call.Target {
			return fmt.Errorf("%w: key: %q is already used in this conversation for another call of %s",
				ErrInvalidRequest, call.Key, e.Control.Control)
		}
		return nil
	})
	if err != nil {
		return Entry{}, err
	}
	if appended {
		s.seq.Bump()
	}
	return e, nil
}

// controlReplyValid refuses a reply to control that the provider's contract
// does not allow: an outcome other than ControlApplied, ControlNotApplied and
// ControlPending, ControlNotApplied without a reason, and ControlPending from
// register-project and mark-known, which return their final outcome.
func controlReplyValid(control string, reply ControlReply) error {
	switch reply.Outcome {
	case ControlApplied:
	case ControlNotApplied:
		if strings.TrimSpace(reply.Reason) == "" {
			return fmt.Errorf("intake: invalid reply to %s: not applied without a reason", control)
		}
	case ControlPending:
		if control == controlIDRegisterProject || control == controlIDMarkKnown {
			return fmt.Errorf("intake: invalid reply to %s: pending, but the control returns its final outcome", control)
		}
	default:
		return fmt.Errorf("intake: invalid reply to %s: unknown outcome %q", control, reply.Outcome)
	}
	return nil
}

// finish writes a final reply onto entry no if it is still pending and
// returns the entry as stored; a pending reply changes nothing.
func (s *controlSkeleton) finish(ctx context.Context, conv ids.ConversationID, no EntryNo, reply ControlReply) (Entry, error) {
	var (
		e       Entry
		changed bool
	)
	final := reply.Outcome == ControlApplied || reply.Outcome == ControlNotApplied
	err := db.Transact(ctx, s.db, func(ctx context.Context, tx *gorm.DB) error {
		var err error
		if final {
			if changed, err = controlSettle(ctx, tx, conv, no, reply.Outcome, reply.Reason, s.clk.Now()); err != nil {
				return err
			}
		}
		e, err = controlEntryAt(ctx, tx, conv, no)
		return err
	})
	if err != nil {
		return Entry{}, err
	}
	if changed {
		s.seq.Bump()
	}
	return e, nil
}

// controlSettle writes outcome, reason and settled onto control entry no of
// conv inside the caller's write transaction only while the entry is still
// pending, and reports whether it did. It does not bump the change sequence.
func controlSettle(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, no EntryNo, outcome ControlOutcome, reason string, at time.Time) (bool, error) {
	res := tx.WithContext(ctx).Model(&entryRow{}).
		Where("conversation_id = ? AND no = ? AND kind = ? AND settled = ?", string(conv), int64(no), string(EntryControl), false).
		Updates(map[string]any{"outcome": string(outcome), "reason": reason, "settled": true, "updated_at": at})
	if res.Error != nil {
		return false, fmt.Errorf("intake: settle control entry %d: %w", no, res.Error)
	}
	return res.RowsAffected > 0, nil
}

func controlConversationOpen(ctx context.Context, tx *gorm.DB, conv ids.ConversationID) error {
	var row conversationRow
	err := tx.WithContext(ctx).Select("discard_requested_at", "discarded_at").
		Where("id = ?", string(conv)).Take(&row).Error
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

func controlEntryByKey(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, key string) (Entry, bool, error) {
	var row entryRow
	err := tx.WithContext(ctx).Where("conversation_id = ? AND kind = ? AND key = ?", string(conv), string(EntryControl), key).
		Take(&row).Error
	switch {
	case errors.Is(err, gorm.ErrRecordNotFound):
		return Entry{}, false, nil
	case err != nil:
		return Entry{}, false, fmt.Errorf("intake: look up control key: %w", err)
	}
	return entryFromRow(row), true, nil
}

func controlEntryAt(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, no EntryNo) (Entry, error) {
	var row entryRow
	if err := tx.WithContext(ctx).Where("conversation_id = ? AND no = ?", string(conv), int64(no)).
		Take(&row).Error; err != nil {
		return Entry{}, fmt.Errorf("intake: read control entry %d: %w", no, err)
	}
	return entryFromRow(row), nil
}

func controlRecordOf(e Entry) controlRecord {
	return controlRecord{Entry: e.No, Outcome: e.Control.Outcome, Reason: e.Control.Reason}
}
