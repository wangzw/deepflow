package intake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var (
	// errRunUnknown means a change names a run that no row of intake records.
	errRunUnknown = errors.New("intake: no row records the run")
	// errOutcomeUnknown means an outcome the outcome table has no row for.
	errOutcomeUnknown = errors.New("intake: unknown run outcome")
)

// replySeparator joins the texts of several replies of one result.
const replySeparator = "\n\n"

// applied is what applying a change of the assistant stream, or a start that
// did not start, leaves for the driver to do after commit.
type applied struct {
	// Conversation is the conversation the change concerns, empty when none.
	Conversation ids.ConversationID
	// Dispatch is true when a row was planned for the conversation.
	Dispatch bool
	// Propose and Clear are the stuck reports owed to flow, nil when none.
	Propose *StuckAssistant
	Clear   *StuckAssistant
}

// applyChange applies one change of agent's assistant stream inside the
// caller's write transaction and calls nothing outside it. A change that
// names a run no row records fails with errRunUnknown, and an outcome that is
// missing or of a kind the outcome table has no row for with
// errOutcomeUnknown, both before writing; kinds other than outcome,
// confirmation and session end are passed over.
func (d *assistantDispatcher) applyChange(ctx context.Context, tx *gorm.DB, ch AssistantChange) (applied, error) {
	switch ch.Kind {
	case ChangeRunOutcome:
		return d.applyOutcome(ctx, tx, ch)
	case ChangeMessageConfirmed:
		return applyConfirmed(ctx, tx, ch)
	case ChangeSessionEnded:
		return d.applySessionEnded(ctx, tx, ch)
	default:
		return applied{}, nil
	}
}

// applyOutcome applies the outcome of a run to its row, its conversation and
// its words. An outcome for a row that already ended changes nothing.
func (d *assistantDispatcher) applyOutcome(ctx context.Context, tx *gorm.DB, ch AssistantChange) (applied, error) {
	o := ch.Outcome
	if o == nil {
		return applied{}, fmt.Errorf("%w: run %s carries none", errOutcomeUnknown, ch.Run)
	}
	row, err := rowOfRun(ctx, tx, ch.Run)
	if err != nil {
		return applied{}, err
	}
	conv := ids.ConversationID(row.ConversationID)
	a := applied{Conversation: conv}
	if row.Outcome != "" {
		return a, nil
	}
	valid := o.Kind == OutcomeValidResult || (o.Kind == OutcomeStopped && o.Replies != nil)
	var (
		note    runNote
		counted bool
		resume  = true
		later   bool
	)
	switch o.Kind {
	case OutcomeValidResult:
		note = runNote{Kind: noteNewWords}
	case OutcomeNoResult:
		note, counted = runNote{Kind: noteAfterNoResult, Problems: o.Problems}, true
	case OutcomeInvalidResult:
		note, counted = runNote{Kind: noteAfterInvalidResult, Problems: o.Problems}, true
	case OutcomeLost:
		note, counted = runNote{Kind: noteAfterLost}, !o.NeverConfirmedStarted
	case OutcomeServerError:
		note, later = runNote{Kind: noteAfterServerError}, true
	case OutcomeStopped, OutcomeLoginExpired, OutcomeRateLimited:
		resume = false
	default:
		return applied{}, fmt.Errorf("%w: %q of run %s", errOutcomeUnknown, o.Kind, ch.Run)
	}
	now := d.c.Clock.Now()
	if err = updateRun(ctx, tx, row.Key, map[string]any{
		"outcome": string(o.Kind), "outcome_reason": strings.Join(o.Problems, "; "), "ended_at": now,
	}); err != nil {
		return applied{}, err
	}
	if err = handToNextRun(ctx, tx, conv, o.Unconfirmed); err != nil {
		return applied{}, err
	}
	c, stuckRun, err := conversationOf(ctx, tx, conv)
	if err != nil {
		return applied{}, err
	}
	session := ids.SessionID(row.SessionID)
	switch {
	case valid:
		if err = d.answered(ctx, tx, c, stuckRun, row, session, ch.Run, o.Replies, now, &a); err != nil {
			return applied{}, err
		}
	case resume:
		if resume, err = d.failed(ctx, tx, c, stuckRun, session, ch.Run, counted, &a); err != nil {
			return applied{}, err
		}
	}
	if !resume {
		return a, nil
	}
	if o.SessionNotBegun {
		note = runNote{Kind: noteFirstStart}
	}
	at := now
	if later {
		at = now.Add(d.retryAfter())
	}
	return a, d.planNext(ctx, tx, c, note, at, &a)
}

// answered applies the valid result of run to c and relays the replies to the
// relayed words run received, adding the clear owed to a.
func (d *assistantDispatcher) answered(ctx context.Context, tx *gorm.DB, c conversationRow, stuckRun ids.RunID,
	row runRow, session ids.SessionID, run ids.RunID, replies []AssistantReply, now time.Time, a *applied,
) error {
	conv := ids.ConversationID(c.ID)
	texts := make([]string, len(replies))
	for i, r := range replies {
		texts[i] = r.Text
	}
	whole := strings.Join(texts, replySeparator)
	if _, _, err := appendEntry(ctx, tx, newEntry{
		Conversation: conv, Kind: EntryReply, Time: now, Text: whole, Run: run, Settled: true,
	}); err != nil {
		return err
	}
	if err := setConversation(ctx, tx, conv, map[string]any{
		"failures": 0, "digest_position": row.DigestTo, "active_at": now, "stuck_raised": false,
	}); err != nil {
		return err
	}
	if stuckRun != "" {
		a.Clear = &StuckAssistant{Run: stuckRun, Session: ids.SessionID(c.SessionID), Conversation: conv}
	}
	var relayed []entryRow
	if err := tx.WithContext(ctx).
		Where("conversation_id = ? AND kind = ? AND run_id = ? AND from_conversation_id <> ''", c.ID, string(EntryUser), string(run)).
		Order("no").Find(&relayed).Error; err != nil {
		return fmt.Errorf("intake: read relayed words: %w", err)
	}
	for _, w := range relayed {
		text, ok := addressedTo(replies, messageID(EntryNo(w.No)))
		if !ok {
			text = whole
		}
		if err := d.c.Relay.relayed(ctx, tx, relayedReply{
			Asking: ids.ConversationID(w.FromConversationID), Target: conv, Words: entryFromRow(w),
			Session: session, Run: run, Text: text, At: now,
		}); err != nil {
			return fmt.Errorf("intake: relay the reply to entry %d: %w", w.No, err)
		}
	}
	return nil
}

// addressedTo joins the texts of the replies addressed to msg in result order
// and says whether there was one.
func addressedTo(replies []AssistantReply, msg string) (string, bool) {
	var texts []string
	for _, r := range replies {
		if r.To == msg {
			texts = append(texts, r.Text)
		}
	}
	return strings.Join(texts, replySeparator), len(texts) > 0
}

// failed applies a run of c without a valid result: counted adds one to the
// count, and at the limit the wish to report run is stored unless one stands
// or c is being discarded, adding the reports owed to a. While the withdrawal
// of an earlier report is owed, that report's run stays stored and only the
// withdrawal is owed; clearStuck reports the failure once it is made. It
// returns whether the next attempt may be planned.
func (d *assistantDispatcher) failed(ctx context.Context, tx *gorm.DB, c conversationRow, stuckRun ids.RunID,
	session ids.SessionID, run ids.RunID, counted bool, a *applied,
) (bool, error) {
	if !counted {
		return true, nil
	}
	conv := ids.ConversationID(c.ID)
	failures := c.Failures + 1
	if err := setConversation(ctx, tx, conv, map[string]any{"failures": failures}); err != nil {
		return false, err
	}
	limit, err := d.limitOf(ctx, tx, c)
	if err != nil {
		return false, err
	}
	switch {
	case failures < limit:
		return true, nil
	case c.StuckRaised || discarding(c):
		return false, nil
	case stuckRun != "":
		a.Clear = &StuckAssistant{Run: stuckRun, Session: session, Conversation: conv}
		return false, nil
	}
	if err := setConversation(ctx, tx, conv, map[string]any{"stuck_raised": true, "stuck_run_id": string(run)}); err != nil {
		return false, err
	}
	a.Propose = &StuckAssistant{Run: run, Session: session, Conversation: conv}
	return false, nil
}

// limitOf is the limit of runs without a valid result of c: its project's,
// read in tx, or the global assistant's.
func (d *assistantDispatcher) limitOf(ctx context.Context, tx *gorm.DB, c conversationRow) (int, error) {
	if c.ProjectID == "" {
		return d.c.GlobalLimit, nil
	}
	p, err := d.c.Flow.AssistantPolicy(ctx, tx, ids.ProjectID(c.ProjectID))
	if err != nil {
		return 0, fmt.Errorf("intake: read the assistant policy of %s: %w", c.ProjectID, err)
	}
	return p.Limit, nil
}

// applyNotStarted ends row key, whose start or resume did not start, inside
// the caller's write transaction and calls nothing outside it. It records the
// session agent created, counts the failure unless its reason is no capacity
// or an unreachable backend, and plans the next attempt with the same note
// after the retry interval. A row that already ended changes nothing.
func (d *assistantDispatcher) applyNotStarted(ctx context.Context, tx *gorm.DB, key ids.IdempotencyKey, e *AgentNotStartedError) (applied, error) {
	counted := e.Reason != NotStartedNoCapacity && e.Reason != NotStartedBackendUnreachable
	return d.endNotStarted(ctx, tx, key, notStartedEnd{session: e.Session, run: e.Run, reason: string(e.Reason), counted: counted})
}

// applyEndedSession ends row key, whose resume agent refused because the
// session has ended although the conversation is not being discarded, inside
// the caller's write transaction as a counted run that did not start; at the
// limit the conversation's latest ended run that names a run is reported.
func (d *assistantDispatcher) applyEndedSession(ctx context.Context, tx *gorm.DB, key ids.IdempotencyKey) (applied, error) {
	return d.endNotStarted(ctx, tx, key, notStartedEnd{reason: reasonSessionEnded, counted: true, reportLatest: true})
}

// notStartedEnd is how a row that did not start ends.
type notStartedEnd struct {
	// session and run are what agent created, empty when it created none.
	session ids.SessionID
	run     ids.RunID
	reason  string
	counted bool
	// reportLatest reports, at the limit, the conversation's latest ended
	// run that names a run instead of run.
	reportLatest bool
}

// endNotStarted ends row key as not started with end's reason, records the
// session agent created, counts the failure when end says so and plans the
// next attempt with the same note after the retry interval. A row that
// already ended changes nothing.
func (d *assistantDispatcher) endNotStarted(ctx context.Context, tx *gorm.DB, key ids.IdempotencyKey, end notStartedEnd) (applied, error) {
	row, err := readRunRow(ctx, tx, key)
	if err != nil {
		return applied{}, err
	}
	conv := ids.ConversationID(row.ConversationID)
	a := applied{Conversation: conv}
	if row.Outcome != "" {
		return a, nil
	}
	now := d.c.Clock.Now()
	set := map[string]any{"outcome": string(OutcomeNotStarted), "outcome_reason": end.reason, "ended_at": now}
	if end.session != "" {
		set["session_id"] = string(end.session)
	}
	if end.run != "" {
		set["run_id"] = string(end.run)
	}
	if err = updateRun(ctx, tx, row.Key, set); err != nil {
		return applied{}, err
	}
	c, stuckRun, err := conversationOf(ctx, tx, conv)
	if err != nil {
		return applied{}, err
	}
	if end.session != "" && c.SessionID == "" {
		if err = setConversation(ctx, tx, conv, map[string]any{"session_id": string(end.session)}); err != nil {
			return applied{}, err
		}
		c.SessionID = string(end.session)
	}
	report := end.run
	if end.reportLatest {
		if report, err = latestEndedRun(ctx, tx, conv); err != nil {
			return applied{}, err
		}
	}
	resume, err := d.failed(ctx, tx, c, stuckRun, ids.SessionID(c.SessionID), report, end.counted, &a)
	if err != nil {
		return applied{}, err
	}
	if !resume {
		return a, nil
	}
	var note runNote
	if err = json.Unmarshal([]byte(row.Note), &note); err != nil {
		return applied{}, fmt.Errorf("intake: note of run row %s: %w", row.Key, err)
	}
	return a, d.planNext(ctx, tx, c, note, now.Add(d.retryAfter()), &a)
}

// planNext plans the next row of c, due at at, when c is not being discarded
// and some of its user words are unanswered.
func (d *assistantDispatcher) planNext(ctx context.Context, tx *gorm.DB, c conversationRow, note runNote, at time.Time, a *applied) error {
	if discarding(c) {
		return nil
	}
	conv := ids.ConversationID(c.ID)
	words, err := unansweredWords(ctx, tx, conv)
	if err != nil || len(words) == 0 {
		return err
	}
	h, err := loadRuns(ctx, tx, conv)
	if err != nil {
		return err
	}
	if _, err := d.planRun(ctx, tx, conv, h.next, note, at); err != nil {
		return err
	}
	a.Dispatch = true
	return nil
}

// retryAfter is the interval before a retry.
func (d *assistantDispatcher) retryAfter() time.Duration {
	if d.c.RetryAfter > 0 {
		return d.c.RetryAfter
	}
	return defaultRetryAfter
}

// discarding says whether c is being or has been discarded.
func discarding(c conversationRow) bool {
	return c.DiscardRequestedAt != nil || c.DiscardedAt != nil
}

// handToNextRun makes the user words that msgs name, written to a run and
// never confirmed, wait for the next run: next-reply, no run, not settled.
// Identifiers that name no user words of conv are passed over.
func handToNextRun(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, msgs []string) error {
	next, none, unsettled := DeliveryNextReply, ids.RunID(""), false
	for _, msg := range msgs {
		no, err := parseMessageID(msg)
		if err != nil {
			continue
		}
		_, err = updateEntry(ctx, tx, conv, no, entryChange{Delivery: &next, Run: &none, Settled: &unsettled})
		if err != nil && !errors.Is(err, errEntryNotFound) {
			return err
		}
	}
	return nil
}

// rowOfRun reads the row that records run.
func rowOfRun(ctx context.Context, tx *gorm.DB, run ids.RunID) (runRow, error) {
	if run == "" {
		return runRow{}, fmt.Errorf("%w: the change names no run", errRunUnknown)
	}
	var row runRow
	err := tx.WithContext(ctx).Where("run_id = ?", string(run)).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return runRow{}, fmt.Errorf("%w: %s", errRunUnknown, run)
	}
	if err != nil {
		return runRow{}, fmt.Errorf("intake: read the row of run %s: %w", run, err)
	}
	return row, nil
}

// conversationOf reads conv together with its stuck_run_id, which the row
// type does not map.
func conversationOf(ctx context.Context, tx *gorm.DB, conv ids.ConversationID) (conversationRow, ids.RunID, error) {
	var c conversationRow
	if err := tx.WithContext(ctx).Where("id = ?", string(conv)).Take(&c).Error; err != nil {
		return conversationRow{}, "", fmt.Errorf("intake: read conversation %s: %w", conv, err)
	}
	var stuck []string
	if err := tx.WithContext(ctx).Model(&conversationRow{}).Where("id = ?", string(conv)).
		Pluck("stuck_run_id", &stuck).Error; err != nil {
		return conversationRow{}, "", fmt.Errorf("intake: read stuck_run_id of %s: %w", conv, err)
	}
	if len(stuck) != 1 {
		return conversationRow{}, "", fmt.Errorf("intake: read stuck_run_id of %s: %d values", conv, len(stuck))
	}
	return c, ids.RunID(stuck[0]), nil
}

// setConversation sets columns of conv.
func setConversation(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, set map[string]any) error {
	if err := tx.WithContext(ctx).Model(&conversationRow{}).Where("id = ?", string(conv)).Updates(set).Error; err != nil {
		return fmt.Errorf("intake: update conversation %s: %w", conv, err)
	}
	return nil
}

// updateRun sets columns of the row with key.
func updateRun(ctx context.Context, tx *gorm.DB, key string, set map[string]any) error {
	if err := tx.WithContext(ctx).Model(&runRow{}).Where("key = ?", key).Updates(set).Error; err != nil {
		return fmt.Errorf("intake: update run row %s: %w", key, err)
	}
	return nil
}
