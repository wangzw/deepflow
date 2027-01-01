package intake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
)

var _ dispatcher = (*assistantDispatcher)(nil)

// Reasons intake stores in intake_runs.outcome_reason of rows ended abandoned
// or, for an ended session, not started.
const (
	reasonDiscarding   = "the conversation is being discarded"
	reasonSessionEnded = "the session has ended"
)

// lifecycle is where the dispatcher is between newDispatcher, start and stop.
type lifecycle int

const (
	lifeNew lifecycle = iota
	lifeRunning
	lifeStopped
)

// dispatchLines is the state of the per-conversation processing, guarded by
// the dispatcher's mu.
type dispatchLines struct {
	life   lifecycle
	byKey  map[lineKey]*line
	base   context.Context
	cancel context.CancelFunc
	// restart is the timer of the next start pass after a failed one.
	restart clock.Timer
	// restarting counts the start passes in flight.
	restarting int
	wg         sync.WaitGroup
}

// lineKey names the line of one conversation in one tenant.
type lineKey struct {
	tenant tenant.ID
	conv   ids.ConversationID
}

// line is one conversation's processing.
type line struct {
	// busy is true while a goroutine passes over the conversation.
	busy bool
	// again asks the busy goroutine for one more pass.
	again bool
	// timer is the pass due later, nil when none.
	timer clock.Timer
	// owesDiscard is true while flow must still be asked to discard the
	// session recorded for the conversation after it became discarding.
	owesDiscard bool
}

// step is what a pass leaves its line to do.
type step struct {
	// again asks for another pass at once.
	again bool
	// after asks for another pass after this long; zero asks for none.
	after time.Duration
	// gone says the conversation has no dispatch work left in its tenant.
	gone bool
}

// lineView is what a pass reads of its conversation.
type lineView struct {
	c conversationRow
	// open is the row without an outcome, nil when none.
	open *runRow
}

// runRequest is the start or the resume of a row; exactly one is set.
type runRequest struct {
	start  *AssistantStart
	resume *AssistantResume
}

// newDispatcher returns the dispatcher over c. It fails when a dependency is
// missing or GlobalLimit is not positive. It starts nothing.
func newDispatcher(c dispatchConfig) (*assistantDispatcher, error) {
	var missing []string
	for _, dep := range []struct {
		name   string
		absent bool
	}{
		{"DB", c.DB == nil},
		{"Agent", c.Agent == nil},
		{"Flow", c.Flow == nil},
		{"Tenants", c.Tenants == nil},
		{"Digest", c.Digest == nil},
		{"Live", c.Live == nil},
		{"Relay", c.Relay == nil},
		{"Seq", c.Seq == nil},
		{"Clock", c.Clock == nil},
	} {
		if dep.absent {
			missing = append(missing, dep.name)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("intake: dispatcher without %s", strings.Join(missing, ", "))
	}
	if c.GlobalLimit <= 0 {
		return nil, fmt.Errorf("intake: dispatcher GlobalLimit %d is not positive", c.GlobalLimit)
	}
	return &assistantDispatcher{c: c}, nil
}

// start begins, in the background, reading agent's assistant stream and the
// pass over every tenant of the roster: rows marked and not recorded are sent
// again with their key, planned rows dispatched, waiting words sent, recorded
// runs followed and owed stuck reports made. Wakes before start are ignored.
// The work keeps the values of ctx but not its cancellation; stop ends it.
// start fails when called a second time or after stop.
func (d *assistantDispatcher) start(ctx context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.lines.life != lifeNew {
		return errors.New("intake: the dispatcher was already started or stopped")
	}
	d.lines.base, d.lines.cancel = context.WithCancel(context.WithoutCancel(ctx))
	d.lines.life = lifeRunning
	d.restartLocked()
	d.startReaderLocked()
	return nil
}

// stop ends every line, the timers and the reading, cancelling a read in
// progress, then waits within ctx for the passes in flight, agent calls
// included. When ctx ends first it cancels them and returns an error wrapping
// ctx.Err(). It may be called more than once and before start.
func (d *assistantDispatcher) stop(ctx context.Context) error {
	d.mu.Lock()
	d.lines.life = lifeStopped
	for _, l := range d.lines.byKey {
		if l.timer != nil {
			l.timer.Stop()
			l.timer = nil
		}
	}
	if d.lines.restart != nil {
		d.lines.restart.Stop()
		d.lines.restart = nil
	}
	if d.reader.wait != nil {
		d.reader.wait.Stop()
		d.reader.wait = nil
	}
	cancel := d.lines.cancel
	reader := d.reader
	d.mu.Unlock()
	if cancel != nil {
		defer cancel()
	}
	readErr := reader.stop(ctx)
	done := make(chan struct{})
	go func() {
		d.lines.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return readErr
	case <-ctx.Done():
		return fmt.Errorf("intake: stop the dispatcher: %w", ctx.Err())
	}
}

// wake implements dispatcher: conv gets a pass in every tenant it is known in.
func (d *assistantDispatcher) wake(conv ids.ConversationID) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for id := range d.tenants[conv] {
		d.kickLocked(lineKey{tenant: id, conv: conv})
	}
}

func (d *assistantDispatcher) kick(k lineKey) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.kickLocked(k)
}

// kickLocked starts a goroutine passing over k's line, or asks the one
// running for another pass.
func (d *assistantDispatcher) kickLocked(k lineKey) {
	if d.lines.life != lifeRunning {
		return
	}
	l := d.lineLocked(k)
	if l.busy {
		l.again = true
		return
	}
	l.busy = true
	d.lines.wg.Add(1)
	go d.drive(k, l)
}

func (d *assistantDispatcher) lineLocked(k lineKey) *line {
	if d.lines.byKey == nil {
		d.lines.byKey = map[lineKey]*line{}
	}
	l := d.lines.byKey[k]
	if l == nil {
		l = &line{}
		d.lines.byKey[k] = l
	}
	return l
}

// drive passes over k's line until no pass is asked for.
func (d *assistantDispatcher) drive(k lineKey, l *line) {
	defer d.lines.wg.Done()
	for {
		d.mu.Lock()
		if d.lines.life != lifeRunning {
			l.busy = false
			d.mu.Unlock()
			return
		}
		l.again = false
		d.mu.Unlock()

		s := d.pass(k)

		d.mu.Lock()
		if s.gone {
			d.forgetLocked(k, l)
			l.busy = false
			d.mu.Unlock()
			return
		}
		if s.after > 0 {
			d.armLocked(k, l, s.after)
		}
		if s.again || l.again {
			d.mu.Unlock()
			continue
		}
		l.busy = false
		if l.timer == nil && !l.owesDiscard && d.lines.byKey[k] == l {
			delete(d.lines.byKey, k)
		}
		d.mu.Unlock()
		return
	}
}

// armLocked makes k's line pass again after the delay, replacing an earlier
// timer.
func (d *assistantDispatcher) armLocked(k lineKey, l *line, after time.Duration) {
	if d.lines.life != lifeRunning {
		return
	}
	if l.timer != nil {
		l.timer.Stop()
	}
	var t clock.Timer
	t = d.c.Clock.AfterFunc(after, func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		if l.timer == t {
			l.timer = nil
		}
		d.kickLocked(k)
	})
	l.timer = t
}

// forgetLocked drops k's line and the tenant of its conversation.
func (d *assistantDispatcher) forgetLocked(k lineKey, l *line) {
	if l.timer != nil {
		l.timer.Stop()
		l.timer = nil
	}
	if d.lines.byKey[k] == l {
		delete(d.lines.byKey, k)
	}
	delete(d.tenants[k.conv], k.tenant)
	if len(d.tenants[k.conv]) == 0 {
		delete(d.tenants, k.conv)
	}
}

func (d *assistantDispatcher) running() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.lines.life == lifeRunning
}

func (d *assistantDispatcher) owesDiscard(k lineKey) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	l := d.lines.byKey[k]
	return l != nil && l.owesDiscard
}

func (d *assistantDispatcher) setOwesDiscard(k lineKey, owed bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.lines.life != lifeRunning {
		return
	}
	if l := d.lines.byKey[k]; l != nil || owed {
		d.lineLocked(k).owesDiscard = owed
	}
}

// pass does the next thing k's conversation needs: the discard owed to flow,
// the dispatch of a planned row once it is due, the resend of a row marked and
// not recorded, or the words waiting for the recorded run.
func (d *assistantDispatcher) pass(k lineKey) step {
	ctx, err := d.c.Tenants.EnterRegistered(d.lines.base, k.tenant)
	if err != nil {
		logLine(d.lines.base, slog.LevelWarn, "intake: cannot enter the tenant of a conversation", k.conv, err,
			slog.String("tenant", string(k.tenant)))
		return step{}
	}
	v, err := d.load(ctx, k.conv)
	switch {
	case errors.Is(err, gorm.ErrRecordNotFound):
		return step{}
	case err != nil:
		logLine(ctx, slog.LevelWarn, "intake: cannot read a conversation to dispatch", k.conv, err)
		return step{after: d.retryAfter()}
	case v.c.DiscardedAt != nil:
		return step{gone: true}
	}
	if d.owesDiscard(k) {
		return d.discardLate(ctx, k, v)
	}
	switch {
	case v.open == nil:
		return step{}
	case v.open.DispatchedAt == nil:
		if wait := v.open.PlannedAt.Sub(d.c.Clock.Now()); wait > 0 {
			return step{after: wait}
		}
		return d.dispatch(ctx, k, v, true)
	case v.open.RunID == "":
		return d.dispatch(ctx, k, v, false)
	default:
		return d.sendPending(ctx, k, v)
	}
}

// load reads conv and its open row. A missing conversation is an error
// matching gorm.ErrRecordNotFound.
func (d *assistantDispatcher) load(ctx context.Context, conv ids.ConversationID) (lineView, error) {
	var v lineView
	err := dbtx.ReadOnly(ctx, d.c.DB, nil, func(tx *gorm.DB) error {
		if err := tx.Where("id = ?", string(conv)).Take(&v.c).Error; err != nil {
			return err
		}
		var open []runRow
		if err := tx.Where("conversation_id = ? AND outcome = ''", string(conv)).Find(&open).Error; err != nil {
			return err
		}
		if len(open) > 0 {
			v.open = &open[0]
		}
		return nil
	})
	if err != nil {
		return lineView{}, fmt.Errorf("intake: read conversation %s: %w", conv, err)
	}
	return v, nil
}

// discardLate asks flow to discard the session of v's conversation while it
// is being discarded.
func (d *assistantDispatcher) discardLate(ctx context.Context, k lineKey, v lineView) step {
	if v.c.DiscardRequestedAt != nil && v.c.SessionID != "" {
		err := d.c.Flow.DiscardConversation(ctx, k.conv, ids.SessionID(v.c.SessionID), ids.IdempotencyKey(v.c.DiscardKey))
		if err != nil {
			logLine(ctx, slog.LevelWarn, "intake: flow did not take the discard of a session started late", k.conv, err,
				slog.String("session", v.c.SessionID))
			return step{after: d.retryAfter()}
		}
	}
	d.setOwesDiscard(k, false)
	return step{again: true}
}

// dispatch starts or resumes the session for v's open row: it builds the
// request, marks the row when mark is set, calls agent and applies the answer.
func (d *assistantDispatcher) dispatch(ctx context.Context, k lineKey, v lineView, mark bool) step {
	key := ids.IdempotencyKey(v.open.Key)
	req, err := d.request(ctx, v)
	if err != nil {
		logLine(ctx, slog.LevelWarn, "intake: cannot prepare an assistant run; retrying later", k.conv, err,
			slog.String("key", string(key)))
		return step{after: d.retryAfter()}
	}
	if mark {
		var marked bool
		if marked, err = d.mark(ctx, key); err != nil {
			logLine(ctx, slog.LevelWarn, "intake: cannot mark an assistant run; retrying later", k.conv, err,
				slog.String("key", string(key)))
			return step{after: d.retryAfter()}
		}
		if !marked {
			return step{}
		}
	}
	var started AssistantStarted
	if req.start != nil {
		started, err = d.c.Agent.Start(ctx, *req.start)
	} else {
		started, err = d.c.Agent.Resume(ctx, *req.resume)
	}
	return d.answer(ctx, k, key, started, err)
}

// request builds the start or resume of v's open row: the message from the
// row's note and words and the digest, read in one read-only transaction, and
// for the first start of a project's conversation the project's image.
func (d *assistantDispatcher) request(ctx context.Context, v lineView) (runRequest, error) {
	conv := ids.ConversationID(v.c.ID)
	project := ids.ProjectID(v.c.ProjectID)
	first := v.c.SessionID == ""
	var msg, image string
	err := dbtx.ReadOnly(ctx, d.c.DB, nil, func(tx *gorm.DB) error {
		var note runNote
		if err := json.Unmarshal([]byte(v.open.Note), &note); err != nil {
			return fmt.Errorf("intake: note of run row %s: %w", v.open.Key, err)
		}
		words, err := handedWords(ctx, tx, *v.open)
		if err != nil {
			return err
		}
		dg, err := d.c.Digest.render(ctx, tx, digestRequest{
			Conversation: conv, Project: project,
			From: digestPosition(v.c.DigestPosition), To: digestPosition(v.open.DigestTo),
		})
		if err != nil {
			return fmt.Errorf("intake: render the digest: %w", err)
		}
		msg = composeRunMessage(note, words, dg)
		if !first || project == "" {
			return nil
		}
		p, err := d.c.Flow.AssistantPolicy(ctx, tx, project)
		if err != nil {
			return fmt.Errorf("intake: read the assistant policy of %s: %w", project, err)
		}
		image = p.Image
		return nil
	})
	if err != nil {
		return runRequest{}, err
	}
	key := ids.IdempotencyKey(v.open.Key)
	if first {
		return runRequest{start: &AssistantStart{Key: key, Conversation: conv, Project: project, Image: image, Message: msg}}, nil
	}
	return runRequest{resume: &AssistantResume{Key: key, Session: ids.SessionID(v.c.SessionID), Message: msg}}, nil
}

// handedWords returns the user entries row hands over, in order.
func handedWords(ctx context.Context, tx *gorm.DB, row runRow) ([]Entry, error) {
	nos, err := rowEntries(row)
	if err != nil || len(nos) == 0 {
		return nil, err
	}
	var rows []entryRow
	if err := tx.WithContext(ctx).Where("conversation_id = ? AND kind = ? AND no IN ?", row.ConversationID, string(EntryUser), nos).
		Order("no").Find(&rows).Error; err != nil {
		return nil, fmt.Errorf("intake: read the words of run row %s: %w", row.Key, err)
	}
	out := make([]Entry, len(rows))
	for i := range rows {
		out[i] = entryFromRow(rows[i])
	}
	return out, nil
}

// rowEntries returns the entry numbers row hands over.
func rowEntries(row runRow) ([]int64, error) {
	var nos []int64
	if err := json.Unmarshal([]byte(row.Entries), &nos); err != nil {
		return nil, fmt.Errorf("intake: entries of run row %s: %w", row.Key, err)
	}
	return nos, nil
}

// mark sets dispatched_at on row key just before its first agent call and
// reports whether the call may go ahead. A row that ended or was marked is
// left alone; when the conversation is being discarded the row ends
// abandoned instead.
func (d *assistantDispatcher) mark(ctx context.Context, key ids.IdempotencyKey) (bool, error) {
	marked := false
	err := d.write(ctx, func(ctx context.Context, tx *gorm.DB) (bool, error) {
		marked = false
		row, err := readRunRow(ctx, tx, key)
		if err != nil || row.Outcome != "" || row.DispatchedAt != nil {
			return false, err
		}
		c, _, err := conversationOf(ctx, tx, ids.ConversationID(row.ConversationID))
		if err != nil {
			return false, err
		}
		now := d.c.Clock.Now()
		if discarding(c) {
			return true, updateRun(ctx, tx, row.Key, map[string]any{
				"outcome": string(OutcomeAbandoned), "outcome_reason": reasonDiscarding, "ended_at": now,
			})
		}
		marked = true
		return true, updateRun(ctx, tx, row.Key, map[string]any{"dispatched_at": now})
	})
	return marked && err == nil, err
}

// answer applies what agent answered to the start or resume of row key. A
// key agent holds for a different request gives the row the run the conflict
// names, if it names one.
func (d *assistantDispatcher) answer(ctx context.Context, k lineKey, key ids.IdempotencyKey, started AssistantStarted, err error) step {
	var (
		notStarted *AgentNotStartedError
		conflict   *AgentKeyConflictError
	)
	switch {
	case err == nil && started.Run != "":
		return d.record(ctx, k, key, started)
	case err == nil:
		err = errors.New("intake: agent answered without a run")
	case errors.As(err, &notStarted):
		return d.notStarted(ctx, k, key, notStarted)
	case errors.As(err, &conflict) && conflict.Run != "":
		logLine(ctx, slog.LevelError, "intake: defect: agent holds the run key for a different request; the row takes the run it names", k.conv, nil,
			slog.String("key", string(key)), slog.String("session", string(conflict.Session)), slog.String("run", string(conflict.Run)))
		return d.record(ctx, k, key, AssistantStarted{Session: conflict.Session, Run: conflict.Run})
	case errors.Is(err, ErrAgentKeyConflict):
		logLine(ctx, slog.LevelError, "intake: defect: agent holds the run key for another request", k.conv, err,
			slog.String("key", string(key)))
		return d.notStarted(ctx, k, key, &AgentNotStartedError{Reason: NotStartedOther})
	case errors.Is(err, ErrAgentSessionEnded):
		return d.sessionEnded(ctx, k, key)
	}
	logLine(ctx, slog.LevelWarn, "intake: starting or resuming an assistant session failed; sending it again later", k.conv, err,
		slog.String("key", string(key)))
	return step{after: d.retryAfter()}
}

// record stores the session and run agent answered for row key, gives the
// row's words that run and follows its output.
func (d *assistantDispatcher) record(ctx context.Context, k lineKey, key ids.IdempotencyKey, started AssistantStarted) step {
	var recorded, late bool
	err := d.write(ctx, func(ctx context.Context, tx *gorm.DB) (bool, error) {
		recorded, late = false, false
		row, err := readRunRow(ctx, tx, key)
		if err != nil || row.Outcome != "" || row.RunID != "" {
			return false, err
		}
		conv := ids.ConversationID(row.ConversationID)
		c, _, err := conversationOf(ctx, tx, conv)
		if err != nil {
			return false, err
		}
		session := started.Session
		if session == "" {
			session = ids.SessionID(c.SessionID)
		}
		if err = updateRun(ctx, tx, row.Key, map[string]any{"session_id": string(session), "run_id": string(started.Run)}); err != nil {
			return false, err
		}
		if c.SessionID == "" && session != "" {
			if err = setConversation(ctx, tx, conv, map[string]any{"session_id": string(session)}); err != nil {
				return false, err
			}
			late = discarding(c)
		}
		if err = giveWords(ctx, tx, row, started.Run); err != nil {
			return false, err
		}
		recorded = true
		return true, nil
	})
	if err != nil {
		logLine(ctx, slog.LevelWarn, "intake: cannot record an assistant run; sending it again later", k.conv, err,
			slog.String("key", string(key)), slog.String("run", string(started.Run)))
		return step{after: d.retryAfter()}
	}
	if recorded {
		d.wakeReader()
		d.c.Live.watch(ctx, k.conv, started.Run)
	}
	if late {
		d.setOwesDiscard(k, true)
	}
	return step{again: true}
}

// giveWords records run as the run that received the words row hands over.
func giveWords(ctx context.Context, tx *gorm.DB, row runRow, run ids.RunID) error {
	nos, err := rowEntries(row)
	if err != nil {
		return err
	}
	for _, no := range nos {
		_, err = updateEntry(ctx, tx, ids.ConversationID(row.ConversationID), EntryNo(no), entryChange{Run: &run})
		if err != nil && !errors.Is(err, errEntryNotFound) {
			return err
		}
	}
	return nil
}

// notStarted applies a start or resume of row key that did not start.
func (d *assistantDispatcher) notStarted(ctx context.Context, k lineKey, key ids.IdempotencyKey, e *AgentNotStartedError) step {
	var (
		a    applied
		late bool
	)
	err := d.write(ctx, func(ctx context.Context, tx *gorm.DB) (bool, error) {
		a, late = applied{}, false
		row, err := readRunRow(ctx, tx, key)
		if err != nil || row.Outcome != "" {
			return false, err
		}
		c, _, err := conversationOf(ctx, tx, ids.ConversationID(row.ConversationID))
		if err != nil {
			return false, err
		}
		late = c.SessionID == "" && e.Session != "" && discarding(c)
		a, err = d.applyNotStarted(ctx, tx, key, e)
		return err == nil, err
	})
	if err != nil {
		logLine(ctx, slog.LevelWarn, "intake: cannot apply a run that did not start; retrying later", k.conv, err,
			slog.String("key", string(key)), slog.String("reason", string(e.Reason)))
		return step{after: d.retryAfter()}
	}
	if late {
		d.setOwesDiscard(k, true)
	}
	d.wakeReader()
	d.afterApply(ctx, k.tenant, a)
	return step{again: true}
}

// sessionEnded applies a resume of row key that agent refused because the
// session has ended. The row ends abandoned when the conversation is being
// discarded; otherwise the end is logged as a defect and counted as a run
// that did not start.
func (d *assistantDispatcher) sessionEnded(ctx context.Context, k lineKey, key ids.IdempotencyKey) step {
	var (
		a       applied
		session string
	)
	err := d.write(ctx, func(ctx context.Context, tx *gorm.DB) (bool, error) {
		a, session = applied{}, ""
		row, err := readRunRow(ctx, tx, key)
		if err != nil || row.Outcome != "" {
			return false, err
		}
		c, _, err := conversationOf(ctx, tx, ids.ConversationID(row.ConversationID))
		if err != nil {
			return false, err
		}
		if discarding(c) {
			return true, updateRun(ctx, tx, row.Key, map[string]any{
				"outcome": string(OutcomeAbandoned), "outcome_reason": reasonSessionEnded, "ended_at": d.c.Clock.Now(),
			})
		}
		session = c.SessionID
		a, err = d.applyEndedSession(ctx, tx, key)
		return err == nil, err
	})
	if err != nil {
		logLine(ctx, slog.LevelWarn, "intake: cannot apply a resume refused because the session has ended; retrying later", k.conv, err,
			slog.String("key", string(key)))
		return step{after: d.retryAfter()}
	}
	if session != "" {
		logLine(ctx, slog.LevelError, "intake: defect: the assistant session of a conversation not being discarded has ended", k.conv, nil,
			slog.String("key", string(key)), slog.String("session", session))
	}
	d.wakeReader()
	d.afterApply(ctx, k.tenant, a)
	return step{again: true}
}

// sendPending sends the words waiting for v's recorded run, in order, each
// under its message identifier, and records what became of each.
func (d *assistantDispatcher) sendPending(ctx context.Context, k lineKey, v lineView) step {
	run := ids.RunID(v.open.RunID)
	var words []Entry
	err := dbtx.ReadOnly(ctx, d.c.DB, nil, func(tx *gorm.DB) error {
		var err error
		words, err = pendingWords(ctx, tx, *v.open)
		return err
	})
	if err != nil {
		logLine(ctx, slog.LevelWarn, "intake: cannot read the words waiting for a run; retrying later", k.conv, err)
		return step{after: d.retryAfter()}
	}
	for _, e := range words {
		if !d.running() {
			return step{}
		}
		msg := messageID(e.No)
		delivery, sendErr := d.c.Agent.Send(ctx, run, msg, composeSentWords(e))
		switch {
		case errors.Is(sendErr, ErrAgentUnknownRun):
			delivery = MessageNotDelivered
		case sendErr != nil:
			logLine(ctx, slog.LevelWarn, "intake: sending words to a run failed; sending them again later", k.conv, sendErr,
				slog.String("run", string(run)), slog.String("message", msg))
			return step{after: d.retryAfter()}
		}
		if err = d.sent(ctx, k.conv, run, e.No, delivery); err != nil {
			logLine(ctx, slog.LevelWarn, "intake: cannot record words sent to a run; retrying later", k.conv, err,
				slog.String("run", string(run)), slog.String("message", msg))
			return step{after: d.retryAfter()}
		}
	}
	return step{}
}

// pendingWords returns the user entries of open's conversation that wait for
// its run: received, given to no run and not handed over by the row.
func pendingWords(ctx context.Context, tx *gorm.DB, open runRow) ([]Entry, error) {
	handed, err := rowEntries(open)
	if err != nil {
		return nil, err
	}
	var rows []entryRow
	if err := tx.WithContext(ctx).
		Where("conversation_id = ? AND kind = ? AND delivery = ? AND run_id = ''", open.ConversationID, string(EntryUser), string(DeliveryReceived)).
		Order("no").Find(&rows).Error; err != nil {
		return nil, fmt.Errorf("intake: read the words waiting for run row %s: %w", open.Key, err)
	}
	var out []Entry
	for i := range rows {
		if !slices.Contains(handed, rows[i].No) {
			out = append(out, entryFromRow(rows[i]))
		}
	}
	return out, nil
}

// sent records what became of user entry no sent to run: given to the run,
// confirmed as well, or left for the next run. Nothing changes when the
// run's row has ended or the entry no longer waits.
func (d *assistantDispatcher) sent(ctx context.Context, conv ids.ConversationID, run ids.RunID, no EntryNo, delivery MessageDelivery) error {
	return d.write(ctx, func(ctx context.Context, tx *gorm.DB) (bool, error) {
		var open []runRow
		if err := tx.WithContext(ctx).Where("conversation_id = ? AND outcome = '' AND run_id = ?", string(conv), string(run)).
			Find(&open).Error; err != nil {
			return false, fmt.Errorf("intake: read the row of run %s: %w", run, err)
		}
		var e entryRow
		if err := tx.WithContext(ctx).Where("conversation_id = ? AND no = ?", string(conv), int64(no)).Take(&e).Error; err != nil {
			return false, fmt.Errorf("intake: read entry %d: %w", no, err)
		}
		if len(open) == 0 || e.Delivery != string(DeliveryReceived) || e.RunID != "" {
			return false, nil
		}
		ch := entryChange{Run: &run}
		switch delivery {
		case MessageConfirmed:
			delivered, settled := DeliveryDelivered, true
			ch.Delivery, ch.Settled = &delivered, &settled
		case MessageNotDelivered:
			next, none := DeliveryNextReply, ids.RunID("")
			ch.Delivery, ch.Run = &next, &none
		}
		_, err := updateEntry(ctx, tx, conv, no, ch)
		return err == nil, err
	})
}

// afterApply does, after the commit of an applied change, what the change
// left: a pass over its conversation when a row was planned, and the stuck
// reports owed to flow.
func (d *assistantDispatcher) afterApply(ctx context.Context, id tenant.ID, a applied) {
	if a.Dispatch && a.Conversation != "" {
		d.remember(a.Conversation, id)
		d.kick(lineKey{tenant: id, conv: a.Conversation})
	}
	d.tellStuck(ctx, a)
}

// restartLocked runs the start pass in the background and, when it fails,
// again after the retry interval.
func (d *assistantDispatcher) restartLocked() {
	d.lines.restarting++
	d.lines.wg.Add(1)
	go func() {
		defer d.lines.wg.Done()
		ok := d.restart(d.lines.base)
		d.mu.Lock()
		defer d.mu.Unlock()
		d.lines.restarting--
		if ok || d.lines.life != lifeRunning {
			return
		}
		d.lines.restart = d.c.Clock.AfterFunc(d.retryAfter(), func() {
			d.mu.Lock()
			defer d.mu.Unlock()
			if d.lines.life == lifeRunning {
				d.restartLocked()
			}
		})
	}()
}

// restart passes over every tenant of the roster that can be entered, makes
// the stuck reports each owes, and reports whether all of it succeeded.
func (d *assistantDispatcher) restart(ctx context.Context) bool {
	tenants, err := d.c.Tenants.List(ctx)
	if err != nil {
		log.FromContext(ctx).LogAttrs(ctx, slog.LevelWarn, "intake: cannot list the tenants to dispatch for; retrying later",
			slog.String("error_class", errclass.Of(err)))
		return false
	}
	ok := true
	for _, t := range tenants {
		tctx, enterErr := d.c.Tenants.EnterRegistered(ctx, t.ID)
		if enterErr != nil {
			continue
		}
		if err = d.restartTenant(tctx, t.ID); err != nil {
			log.FromContext(tctx).LogAttrs(tctx, slog.LevelWarn, "intake: cannot read a tenant's dispatch work; retrying later",
				slog.String("error_class", errclass.Of(err)))
			ok = false
		}
		if err = d.stuckAtStart(tctx); err != nil {
			log.FromContext(tctx).LogAttrs(tctx, slog.LevelWarn, "intake: cannot make a tenant's owed stuck reports; retrying later",
				slog.String("error_class", errclass.Of(err)))
			ok = false
		}
	}
	return ok
}

// restartTenant learns every conversation of tenant id with an open row, or
// being discarded with a session, follows the output of the recorded runs
// and passes over each conversation.
func (d *assistantDispatcher) restartTenant(ctx context.Context, id tenant.ID) error {
	var (
		open []runRow
		late []conversationRow
	)
	err := dbtx.ReadOnly(ctx, d.c.DB, nil, func(tx *gorm.DB) error {
		if err := tx.Where("outcome = ''").Order("conversation_id").Find(&open).Error; err != nil {
			return err
		}
		return tx.Where("discard_requested_at IS NOT NULL AND discarded_at IS NULL AND session_id <> ''").Find(&late).Error
	})
	if err != nil {
		return fmt.Errorf("intake: read the dispatch work of tenant %s: %w", id, err)
	}
	if !d.running() {
		return nil
	}
	var convs []ids.ConversationID
	for _, c := range late {
		conv := ids.ConversationID(c.ID)
		d.remember(conv, id)
		d.setOwesDiscard(lineKey{tenant: id, conv: conv}, true)
		convs = append(convs, conv)
	}
	for _, row := range open {
		conv := ids.ConversationID(row.ConversationID)
		d.remember(conv, id)
		if row.RunID != "" {
			d.c.Live.watch(ctx, conv, ids.RunID(row.RunID))
		}
		convs = append(convs, conv)
	}
	for _, conv := range convs {
		d.kick(lineKey{tenant: id, conv: conv})
	}
	return nil
}

// write runs fn in a db.Transact on the dispatcher's database and, when fn
// reports a change, bumps intake's sequence once after the commit.
func (d *assistantDispatcher) write(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) (bool, error)) error {
	return db.Transact(ctx, d.c.DB, func(ctx context.Context, tx *gorm.DB) error {
		changed, err := fn(ctx, tx)
		if err != nil || !changed {
			return err
		}
		return db.AfterCommit(ctx, func(context.Context) { d.c.Seq.Bump() })
	})
}

// readRunRow reads the row with key.
func readRunRow(ctx context.Context, tx *gorm.DB, key ids.IdempotencyKey) (runRow, error) {
	var row runRow
	if err := tx.WithContext(ctx).Where("key = ?", string(key)).Take(&row).Error; err != nil {
		return runRow{}, fmt.Errorf("intake: read run row %s: %w", key, err)
	}
	return row, nil
}

// lineErrorClasses are the errors the records of a line tell apart.
var lineErrorClasses = []errclass.Named{
	{Err: ErrAgentNotStarted, Name: "not-started"},
	{Err: ErrAgentSessionRunning, Name: "session-running"},
	{Err: ErrAgentSessionEnded, Name: "session-ended"},
	{Err: ErrAgentUnknownRun, Name: "unknown-run"},
	{Err: ErrAgentKeyConflict, Name: "key-conflict"},
	{Err: gorm.ErrRecordNotFound, Name: "not-found"},
}

// logLine writes a record about conv through the logger of ctx.
func logLine(ctx context.Context, level slog.Level, msg string, conv ids.ConversationID, err error, attrs ...slog.Attr) {
	all := append([]slog.Attr{slog.String("conversation", string(conv))}, attrs...)
	if err != nil {
		all = append(all, slog.String("error_class", errclass.Of(err, lineErrorClasses...)))
	}
	log.FromContext(ctx).LogAttrs(ctx, level, msg, all...)
}
