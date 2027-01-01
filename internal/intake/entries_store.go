package intake

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// errEntryNotFound is returned by updateEntry when the conversation has no
// entry with that number.
var errEntryNotFound = errors.New("intake: entry not found")

// newEntry is an entry to append. Only the fields of its Kind are used;
// Settled is true at birth for replies and answers.
type newEntry struct {
	Conversation ids.ConversationID
	Kind         EntryKind
	Time         time.Time
	Text         string
	// Key is the idempotency key, unique per conversation and kind when not
	// empty.
	Key string

	Delivery         Delivery
	FromConversation ids.ConversationID
	Run              ids.RunID
	Control          string
	Target           string
	Words            string
	Outcome          string
	Reason           string
	Session          ids.SessionID
	Item             ids.ItemID
	Answers          EntryNo
	Settled          bool
}

// entryChange names the fields updateEntry sets; a nil field is left alone.
type entryChange struct {
	Text     *string
	Delivery *Delivery
	Run      *ids.RunID
	Outcome  *string
	Reason   *string
	Session  *ids.SessionID
	Settled  *bool
}

// appendEntry appends e to its conversation inside the caller's write
// transaction. It allocates the next number of the conversation and the next
// seq of the tenant. With a non-empty key, an entry of the same conversation,
// kind and key that already exists is returned with false and nothing is
// written. It does not bump the change sequence; the caller does after commit.
func appendEntry(ctx context.Context, tx *gorm.DB, e newEntry) (Entry, bool, error) {
	db := tx.WithContext(ctx)
	conv := string(e.Conversation)
	if e.Key != "" {
		var existing entryRow
		err := db.Where("conversation_id = ? AND kind = ? AND key = ?", conv, string(e.Kind), e.Key).
			Take(&existing).Error
		if err == nil {
			return entryFromRow(existing), false, nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return Entry{}, false, fmt.Errorf("intake: look up entry key: %w", err)
		}
	}
	var no, seq int64
	if err := db.Model(&entryRow{}).Where("conversation_id = ?", conv).
		Select("COALESCE(MAX(no), 0)").Scan(&no).Error; err != nil {
		return Entry{}, false, fmt.Errorf("intake: next entry number: %w", err)
	}
	if err := db.Model(&entryRow{}).
		Select("COALESCE(MAX(seq), 0)").Scan(&seq).Error; err != nil {
		return Entry{}, false, fmt.Errorf("intake: next entry seq: %w", err)
	}
	row := entryRow{
		ConversationID:     conv,
		No:                 no + 1,
		Seq:                seq + 1,
		Kind:               string(e.Kind),
		CreatedAt:          e.Time,
		UpdatedAt:          e.Time,
		Text:               e.Text,
		Key:                e.Key,
		Delivery:           string(e.Delivery),
		FromConversationID: string(e.FromConversation),
		RunID:              string(e.Run),
		Control:            e.Control,
		Target:             e.Target,
		Words:              e.Words,
		Outcome:            e.Outcome,
		Reason:             e.Reason,
		SessionID:          string(e.Session),
		ItemID:             string(e.Item),
		AnswersNo:          int64(e.Answers),
		Settled:            e.Settled,
	}
	if err := db.Create(&row).Error; err != nil {
		return Entry{}, false, fmt.Errorf("intake: append entry: %w", err)
	}
	return entryFromRow(row), true, nil
}

// updateEntry sets the fields ch names and updated_at on one entry inside the
// caller's write transaction and returns the entry as stored. It returns
// errEntryNotFound when the conversation has no such entry. It does not bump
// the change sequence.
func updateEntry(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, no EntryNo, ch entryChange) (Entry, error) {
	db := tx.WithContext(ctx)
	set := map[string]any{"updated_at": time.Now()}
	if ch.Text != nil {
		set["text"] = *ch.Text
	}
	if ch.Delivery != nil {
		set["delivery"] = string(*ch.Delivery)
	}
	if ch.Run != nil {
		set["run_id"] = string(*ch.Run)
	}
	if ch.Outcome != nil {
		set["outcome"] = *ch.Outcome
	}
	if ch.Reason != nil {
		set["reason"] = *ch.Reason
	}
	if ch.Session != nil {
		set["session_id"] = string(*ch.Session)
	}
	if ch.Settled != nil {
		set["settled"] = *ch.Settled
	}
	res := db.Model(&entryRow{}).
		Where("conversation_id = ? AND no = ?", string(conv), int64(no)).
		Updates(set)
	if res.Error != nil {
		return Entry{}, fmt.Errorf("intake: update entry: %w", res.Error)
	}
	if res.RowsAffected == 0 {
		return Entry{}, errEntryNotFound
	}
	var row entryRow
	if err := db.Where("conversation_id = ? AND no = ?", string(conv), int64(no)).
		Take(&row).Error; err != nil {
		return Entry{}, fmt.Errorf("intake: read updated entry: %w", err)
	}
	return entryFromRow(row), nil
}

// readPosition returns the position stored for source, empty when there is no
// row.
func readPosition(ctx context.Context, tx *gorm.DB, source string) (string, error) {
	var row positionRow
	err := tx.WithContext(ctx).Where("source = ?", source).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("intake: read position %q: %w", source, err)
	}
	return row.Position, nil
}

// writePosition stores position for source at time at, inside the caller's
// write transaction.
func writePosition(ctx context.Context, tx *gorm.DB, source, position string, at time.Time) error {
	db := tx.WithContext(ctx)
	res := db.Model(&positionRow{}).Where("source = ?", source).
		Updates(map[string]any{"position": position, "updated_at": at})
	if res.Error != nil {
		return fmt.Errorf("intake: write position %q: %w", source, res.Error)
	}
	if res.RowsAffected > 0 {
		return nil
	}
	if err := db.Create(&positionRow{Source: source, Position: position, UpdatedAt: at}).Error; err != nil {
		return fmt.Errorf("intake: write position %q: %w", source, err)
	}
	return nil
}

// entryFromRow is the one conversion from a stored row to an Entry.
func entryFromRow(r entryRow) Entry {
	e := Entry{
		No:      EntryNo(r.No),
		Kind:    EntryKind(r.Kind),
		Time:    r.CreatedAt,
		Text:    r.Text,
		Settled: r.Settled,
	}
	switch e.Kind {
	case EntryUser:
		e.User = &UserWords{
			Key:              ids.IdempotencyKey(r.Key),
			Delivery:         Delivery(r.Delivery),
			FromConversation: ids.ConversationID(r.FromConversationID),
		}
	case EntryReply:
		e.Reply = &Reply{Run: ids.RunID(r.RunID)}
	case EntryControl:
		e.Control = &Control{
			Key:     r.Key,
			Control: r.Control,
			Target:  r.Target,
			Words:   r.Words,
			Outcome: ControlOutcome(r.Outcome),
			Reason:  r.Reason,
		}
	case EntryTell:
		e.Tell = &Tell{
			Key:     r.Key,
			Session: ids.SessionID(r.SessionID),
			Outcome: TellOutcome(r.Outcome),
			Reason:  r.Reason,
		}
	case EntryAnswer:
		e.Answer = &Answer{
			Session:  ids.SessionID(r.SessionID),
			Item:     ids.ItemID(r.ItemID),
			Answers:  EntryNo(r.AnswersNo),
			Question: r.Words,
		}
	}
	return e
}
