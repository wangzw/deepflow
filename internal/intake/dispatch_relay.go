package intake

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// tellAnswers is the relayedReplies of the dispatcher: it registers the reply
// to words a tell forwarded from another conversation as the answer to that
// tell. Its zero value is ready for use.
type tellAnswers struct{}

var _ relayedReplies = tellAnswers{}

// relayed appends to r.Asking, in tx, a settled answer to the tell named by
// the key of r.Words, "<asking conversation>:<tell key>". The answer is from
// r.Session, carries r.Text and, as its words, the tell's text, and answers
// the tell's number; without such a tell it answers 0 with the forwarded
// words. It is keyed "<target conversation>:<message identifier of r.Words>",
// so it is written once. A key that does not name r.Asking, or an asking
// conversation the tenant does not have, is logged as a defect and nothing is
// written.
func (tellAnswers) relayed(ctx context.Context, tx *gorm.DB, r relayedReply) error {
	var key ids.IdempotencyKey
	if r.Words.User != nil {
		key = r.Words.User.Key
	}
	defect := func(msg string) error {
		logLine(ctx, slog.LevelError, msg, r.Target, nil, slog.String("key", string(key)),
			slog.String("from", string(r.Asking)), slog.Int64("entry", int64(r.Words.No)))
		return nil
	}
	asking, tellKey, ok := splitForwardedKey(key)
	if !ok || asking != r.Asking {
		return defect("intake: defect: the key of forwarded words does not name the conversation they came from")
	}
	e := newEntry{
		Conversation: asking, Kind: EntryAnswer, Time: r.At, Text: r.Text,
		Key: string(r.Target) + ":" + messageID(r.Words.No), Session: r.Session, Words: r.Words.Text, Settled: true,
	}
	var tell entryRow
	err := tx.WithContext(ctx).Where("conversation_id = ? AND kind = ? AND key = ?", string(asking), string(EntryTell), tellKey).
		Take(&tell).Error
	switch {
	case err == nil:
		e.Answers, e.Words = EntryNo(tell.No), tell.Text
	case !errors.Is(err, gorm.ErrRecordNotFound):
		return fmt.Errorf("intake: look up tell %s:%s: %w", asking, tellKey, err)
	default:
		var n int64
		if err = tx.WithContext(ctx).Model(&conversationRow{}).Where("id = ?", string(asking)).Count(&n).Error; err != nil {
			return fmt.Errorf("intake: look up conversation %s: %w", asking, err)
		}
		if n == 0 {
			return defect("intake: defect: forwarded words came from a conversation the tenant does not have")
		}
	}
	_, _, err = appendEntry(ctx, tx, e)
	return err
}

// splitForwardedKey splits the key of forwarded words,
// "<asking conversation>:<tell key>".
func splitForwardedKey(key ids.IdempotencyKey) (ids.ConversationID, string, bool) {
	convText, tellKey, ok := strings.Cut(string(key), ":")
	conv, err := ids.Parse[ids.ConversationID](convText)
	return conv, tellKey, ok && err == nil && tellKey != ""
}
