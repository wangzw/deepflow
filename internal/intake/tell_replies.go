package intake

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/log"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Sources in intake_positions of flow's replies and of its later tell
// results.
const (
	tellRepliesSource = "flow-replies"
	tellResultsSource = "flow-tell-results"
)

const (
	tellReadBatch = 100
	tellReadPause = 5 * time.Second

	tellSkipMessage       = "intake skipped a tell reply or result change"
	tellPassFailedMessage = "intake failed to register flow's tell replies; retrying"
)

// tellReplyReader registers, for the tenant of the context it runs in, the
// answers flow reads back for tells and the later changes of tell results.
type tellReplyReader struct {
	d     tellDeps
	batch int
	pause time.Duration
}

// newTellReplyReader returns a reader of d.Flow that writes through d.DB and
// bumps d.Seq.
func newTellReplyReader(d tellDeps) *tellReplyReader {
	return &tellReplyReader{d: d, batch: tellReadBatch, pause: tellReadPause}
}

// run reads from the stored positions on, and again each time flow's
// sequence moves past the value taken before the last read, until ctx ends.
// After a full page it reads on at once; a failing pass is logged and
// retried after a pause.
func (r *tellReplyReader) run(ctx context.Context) {
	for ctx.Err() == nil {
		seen := r.d.Flow.ChangeSeq()
		full, err := r.pass(ctx)
		switch {
		case ctx.Err() != nil:
		case err != nil:
			log.FromContext(ctx).WarnContext(ctx, tellPassFailedMessage, "error", err.Error())
			r.sleep(ctx)
		case !full:
			if _, err := r.d.Flow.WaitChange(ctx, seen); err != nil && ctx.Err() == nil {
				r.sleep(ctx)
			}
		}
	}
}

func (r *tellReplyReader) sleep(ctx context.Context) {
	t := time.NewTimer(r.pause)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}

// pass registers, in one transaction, up to a batch of replies and of result
// changes after the stored positions and moves both positions; after the
// commit it bumps once when an entry was written. It reports whether a page
// came back full, so more may be waiting.
func (r *tellReplyReader) pass(ctx context.Context) (bool, error) {
	var changed, full bool
	err := db.Transact(ctx, r.d.DB, func(ctx context.Context, tx *gorm.DB) error {
		now := r.d.Now()
		wroteReplies, fullReplies, err := tellReadSource(ctx, tx, tellRepliesSource, r.batch, now,
			func(after string) ([]TellReply, string, error) {
				page, readErr := r.d.Flow.Replies(ctx, tx, after, r.batch)
				return page.Replies, page.Next, readErr
			},
			func(rep TellReply) (bool, error) { return tellRegisterReply(ctx, tx, rep, now) })
		if err != nil {
			return err
		}
		wroteResults, fullResults, err := tellReadSource(ctx, tx, tellResultsSource, r.batch, now,
			func(after string) ([]TellResultChange, string, error) {
				page, readErr := r.d.Flow.TellResults(ctx, tx, after, r.batch)
				return page.Changes, page.Next, readErr
			},
			func(ch TellResultChange) (bool, error) { return tellRegisterChange(ctx, tx, ch) })
		changed, full = wroteReplies || wroteResults, fullReplies || fullResults
		return err
	})
	if err != nil {
		return false, err
	}
	if changed {
		r.d.Seq.Bump()
	}
	return full, nil
}

// tellReadSource registers, with register, the items read after the position
// stored for source, at most batch, and moves the position to where the read
// ended. It reports whether an entry was written and whether the read came
// back full.
func tellReadSource[T any](ctx context.Context, tx *gorm.DB, source string, batch int, now time.Time,
	read func(after string) ([]T, string, error), register func(T) (bool, error),
) (bool, bool, error) {
	after, err := readPosition(ctx, tx, source)
	if err != nil {
		return false, false, err
	}
	items, next, err := read(after)
	if err != nil {
		return false, false, fmt.Errorf("intake: read %s after %q: %w", source, after, err)
	}
	changed := false
	for _, item := range items {
		wrote, regErr := register(item)
		if regErr != nil {
			return false, false, regErr
		}
		changed = changed || wrote
	}
	if next != after {
		err = writePosition(ctx, tx, source, next, now)
	}
	return changed, len(items) >= batch, err
}

// tellRegisterReply appends rep as a settled answer in the conversation its
// key names, with the number and the words of the tell answered, and settles
// that tell. A reply to a tell that is not registered answers entry 0 with
// flow's copy of the words; one whose conversation is not in the tenant is
// skipped with a log line. It reports whether an entry was written.
func tellRegisterReply(ctx context.Context, tx *gorm.DB, rep TellReply, now time.Time) (bool, error) {
	conv, key, ok := tellSplitKey(rep.Key)
	if !ok {
		tellSkip(ctx, tellRepliesSource, rep.Key, "the key names no conversation")
		return false, nil
	}
	tell, found, err := tellLookup(ctx, tx, conv, key)
	if err != nil {
		return false, err
	}
	e := newEntry{
		Conversation: conv, Kind: EntryAnswer, Time: now, Text: rep.Text, Key: rep.ID,
		Session: rep.Session, Item: rep.Item, Words: rep.Words, Settled: true,
	}
	if found {
		e.Answers, e.Words = EntryNo(tell.No), tell.Text
	} else {
		var n int64
		err = tx.WithContext(ctx).Model(&conversationRow{}).Where("id = ?", string(conv)).Count(&n).Error
		if err != nil {
			return false, fmt.Errorf("intake: look up conversation %s: %w", conv, err)
		}
		if n == 0 {
			tellSkip(ctx, tellRepliesSource, rep.Key, "no such conversation")
			return false, nil
		}
	}
	_, created, err := appendEntry(ctx, tx, e)
	if err != nil || !created {
		return false, err
	}
	if found && !tell.Settled {
		settled := true
		if _, err := updateEntry(ctx, tx, conv, EntryNo(tell.No), entryChange{Settled: &settled}); err != nil {
			return false, err
		}
	}
	return true, nil
}

// tellRegisterChange sets the outcome and the reason of the tell ch names
// and settles it. A change naming no registered tell, or an outcome other
// than the three, is skipped with a log line. It reports whether an entry was
// written.
func tellRegisterChange(ctx context.Context, tx *gorm.DB, ch TellResultChange) (bool, error) {
	conv, key, ok := tellSplitKey(ch.Key)
	if !ok {
		tellSkip(ctx, tellResultsSource, ch.Key, "the key names no conversation")
		return false, nil
	}
	switch ch.Outcome {
	case TellDelivered, TellHandedToEngine, TellEnded:
	default:
		tellSkip(ctx, tellResultsSource, ch.Key, fmt.Sprintf("unknown outcome %q", ch.Outcome))
		return false, nil
	}
	tell, found, err := tellLookup(ctx, tx, conv, key)
	if err != nil {
		return false, err
	}
	if !found {
		tellSkip(ctx, tellResultsSource, ch.Key, "no such tell")
		return false, nil
	}
	outcome, settled := string(ch.Outcome), true
	_, err = updateEntry(ctx, tx, conv, EntryNo(tell.No), entryChange{Outcome: &outcome, Reason: &ch.Reason, Settled: &settled})
	return err == nil, err
}

// tellSplitKey splits "<conversation>:<key>".
func tellSplitKey(scoped ids.IdempotencyKey) (ids.ConversationID, string, bool) {
	convText, key, ok := strings.Cut(string(scoped), ":")
	conv, err := ids.Parse[ids.ConversationID](convText)
	return conv, key, ok && err == nil && key != ""
}

func tellLookup(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, key string) (entryRow, bool, error) {
	var row entryRow
	err := tx.WithContext(ctx).Where("conversation_id = ? AND kind = ? AND key = ?", string(conv), string(EntryTell), key).
		Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return entryRow{}, false, nil
	}
	if err != nil {
		return entryRow{}, false, fmt.Errorf("intake: look up tell %s:%s: %w", conv, key, err)
	}
	return row, true, nil
}

func tellSkip(ctx context.Context, source string, key ids.IdempotencyKey, why string) {
	log.FromContext(ctx).WarnContext(ctx, tellSkipMessage, "source", source, "key", string(key), "reason", why)
}
