package intake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// noteKind says why a run starts. The values are stored in the note of
// intake_runs.
type noteKind string

const (
	// noteFirstStart: the session has no earlier run to go on.
	noteFirstStart noteKind = "first-start"
	// noteNewWords: the user spoke after the last run ended with a valid
	// result.
	noteNewWords noteKind = "new-words"
	// noteAfterStop: the user stopped the last run.
	noteAfterStop noteKind = "after-stop"
	// noteAfterLoginOrQuota: the last run ended on an expired login, a rate
	// limit or a spent quota.
	noteAfterLoginOrQuota noteKind = "after-login-or-quota"
	// noteAfterLimit: runs without a valid result reached the limit.
	noteAfterLimit noteKind = "after-limit"
	// noteAfterNoResult: the last run handed back no result.
	noteAfterNoResult noteKind = "after-no-result"
	// noteAfterInvalidResult: the result of the last run was not valid.
	noteAfterInvalidResult noteKind = "after-invalid-result"
	// noteAfterLost: the last run was lost midway; the session checks which
	// controls took effect before going on.
	noteAfterLost noteKind = "after-lost"
	// noteAfterServerError: the last run ended on a server error.
	noteAfterServerError noteKind = "after-server-error"
)

// runNote is why a run starts, stored as JSON in intake_runs.note.
type runNote struct {
	Kind noteKind `json:"kind"`
	// Problems says what was wrong with the last run's result.
	Problems []string `json:"problems,omitempty"`
}

// assistantDispatcher implements dispatcher.
type assistantDispatcher struct {
	c dispatchConfig

	mu sync.Mutex
	// tenants holds, per conversation with dispatch work, the tenants it was
	// seen in; a wake carries no tenant.
	tenants map[ids.ConversationID]map[tenant.ID]struct{}
	// lines is the state of the per-conversation processing.
	lines dispatchLines
	// reader reads agent's assistant stream.
	reader dispatchReader
}

// accept implements dispatcher. It moves the conversation's active_at for
// every entry, and returns ErrConversationNotFound, ErrConversationDiscarded,
// or tenant.ErrNoTenantInContext when ctx carries no tenant.
func (d *assistantDispatcher) accept(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, no EntryNo) (acceptance, error) {
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return 0, fmt.Errorf("intake: accept: %w", tenant.ErrNoTenantInContext)
	}
	db := tx.WithContext(ctx)
	var c conversationRow
	if err := db.Where("id = ?", string(conv)).Take(&c).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return 0, ErrConversationNotFound
		}
		return 0, fmt.Errorf("intake: accept: read conversation: %w", err)
	}
	switch {
	case c.DiscardedAt != nil:
		return 0, fmt.Errorf("%w: the conversation is %s", ErrConversationDiscarded, StateDiscarded)
	case c.DiscardRequestedAt != nil:
		return 0, fmt.Errorf("%w: the conversation is %s", ErrConversationDiscarded, StateDiscarding)
	}
	if err := db.Where("conversation_id = ? AND no = ? AND kind = ?", string(conv), int64(no), string(EntryUser)).
		Take(&entryRow{}).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return 0, fmt.Errorf("intake: accept: user entry %d: %w", no, errEntryNotFound)
		}
		return 0, fmt.Errorf("intake: accept: read entry: %w", err)
	}
	now := d.c.Clock.Now()
	if err := db.Model(&conversationRow{}).Where("id = ?", string(conv)).
		Update("active_at", now).Error; err != nil {
		return 0, fmt.Errorf("intake: accept: move active_at: %w", err)
	}
	h, err := loadRuns(ctx, tx, conv)
	if err != nil {
		return 0, err
	}
	d.remember(conv, id)
	if h.open != nil {
		return acceptDeliver, nil
	}
	if _, err := d.planRun(ctx, tx, conv, h.next, acceptNote(c, h), now); err != nil {
		return 0, err
	}
	return acceptResume, nil
}

// acceptNote is why the run planned for new words starts.
func acceptNote(c conversationRow, h runHistory) runNote {
	switch {
	case c.SessionID == "":
		return runNote{Kind: noteFirstStart}
	case c.StuckRaised:
		return runNote{Kind: noteAfterLimit}
	}
	switch h.last {
	case OutcomeStopped:
		return runNote{Kind: noteAfterStop}
	case OutcomeLoginExpired, OutcomeRateLimited:
		return runNote{Kind: noteAfterLoginOrQuota}
	default:
		return runNote{Kind: noteNewWords}
	}
}

// remember records that conv of tenant id has dispatch work.
func (d *assistantDispatcher) remember(conv ids.ConversationID, id tenant.ID) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.tenants == nil {
		d.tenants = map[ids.ConversationID]map[tenant.ID]struct{}{}
	}
	if d.tenants[conv] == nil {
		d.tenants[conv] = map[tenant.ID]struct{}{}
	}
	d.tenants[conv][id] = struct{}{}
}

// runHistory is what the rows of one conversation say about its next row.
type runHistory struct {
	// next is the attempt number of the next row.
	next int
	// open is the row without an outcome, nil when there is none.
	open *runRow
	// last is the outcome of the latest ended row, empty when none ended.
	last RunOutcome
}

// loadRuns reads the rows of conv in tx.
func loadRuns(ctx context.Context, tx *gorm.DB, conv ids.ConversationID) (runHistory, error) {
	var rows []runRow
	if err := tx.WithContext(ctx).Where("conversation_id = ?", string(conv)).Find(&rows).Error; err != nil {
		return runHistory{}, fmt.Errorf("intake: read runs: %w", err)
	}
	h := runHistory{next: 1}
	lastN := 0
	for i := range rows {
		owner, n, err := parseRunKey(ids.IdempotencyKey(rows[i].Key))
		if err != nil {
			return runHistory{}, err
		}
		if owner != conv {
			return runHistory{}, fmt.Errorf("%w: %q belongs to %s", errBadRunKey, rows[i].Key, conv)
		}
		h.next = max(h.next, n+1)
		if rows[i].Outcome == "" {
			h.open = &rows[i]
		} else if n > lastN {
			lastN, h.last = n, RunOutcome(rows[i].Outcome)
		}
	}
	return h, nil
}

// planRun writes row n of conv: every unanswered user entry in order, the
// digest tail read in tx, note, and in planned_at the time at, before which
// the row is not dispatched. It writes through tx only.
func (d *assistantDispatcher) planRun(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, n int, note runNote, at time.Time) (runRow, error) {
	key, err := runKey(conv, n)
	if err != nil {
		return runRow{}, err
	}
	words, err := unansweredWords(ctx, tx, conv)
	if err != nil {
		return runRow{}, err
	}
	tail, err := d.c.Digest.tail(ctx, tx)
	if err != nil {
		return runRow{}, fmt.Errorf("intake: plan run: digest tail: %w", err)
	}
	entries, err := json.Marshal(words)
	if err != nil {
		return runRow{}, fmt.Errorf("intake: plan run: %w", err)
	}
	why, err := json.Marshal(note)
	if err != nil {
		return runRow{}, fmt.Errorf("intake: plan run: %w", err)
	}
	row := runRow{
		Key:            string(key),
		ConversationID: string(conv),
		Entries:        string(entries),
		DigestTo:       string(tail),
		Note:           string(why),
		PlannedAt:      at,
	}
	if err := tx.WithContext(ctx).Create(&row).Error; err != nil {
		return runRow{}, fmt.Errorf("intake: plan run: %w", err)
	}
	return row, nil
}

// unansweredWords returns the user entries of conv in order, without those
// answered. An entry is answered when the run it names produced a reply entry,
// which a run does exactly when it ended with a valid result, stopped or not.
func unansweredWords(ctx context.Context, tx *gorm.DB, conv ids.ConversationID) ([]EntryNo, error) {
	db := tx.WithContext(ctx)
	var replied []string
	if err := db.Model(&entryRow{}).
		Where("conversation_id = ? AND kind = ? AND run_id <> ''", string(conv), string(EntryReply)).
		Pluck("run_id", &replied).Error; err != nil {
		return nil, fmt.Errorf("intake: read replies: %w", err)
	}
	answered := make(map[string]bool, len(replied))
	for _, run := range replied {
		answered[run] = true
	}
	var users []entryRow
	if err := db.Select("no", "run_id").
		Where("conversation_id = ? AND kind = ?", string(conv), string(EntryUser)).
		Order("no").Find(&users).Error; err != nil {
		return nil, fmt.Errorf("intake: read user entries: %w", err)
	}
	out := []EntryNo{}
	for _, u := range users {
		if u.RunID == "" || !answered[u.RunID] {
			out = append(out, EntryNo(u.No))
		}
	}
	return out, nil
}
