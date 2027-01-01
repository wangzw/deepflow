package intake_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

// dispatchSession is the session the tests record runs in.
const dispatchSession ids.SessionID = "session-1"

// record marks and records the open row of conv as run in session, as the
// dispatcher does once agent answered a start or resume, and gives the row's
// words that run.
func (r *dispatchRig) record(t *testing.T, ctx context.Context, conv ids.ConversationID, session ids.SessionID, run ids.RunID) {
	t.Helper()
	open := dispatchOpenRun(t, ctx, r.h, conv)
	commit(t, ctx, r.h, func(tx *gorm.DB) error {
		if err := tx.Model(&intake.RunRow{}).Where("key = ?", open.Key).Updates(map[string]any{
			"session_id": string(session), "run_id": string(run), "dispatched_at": r.clock.Now(),
		}).Error; err != nil {
			return err
		}
		if err := tx.Model(&intake.ConversationRow{}).Where("id = ?", string(conv)).
			Update("session_id", string(session)).Error; err != nil {
			return err
		}
		for _, no := range open.Words {
			if _, err := intake.UpdateEntry(ctx, tx, conv, no, intake.EntryChange{Run: &run}); err != nil {
				return err
			}
		}
		return nil
	})
}

// mark marks the open row of conv dispatched, as the dispatcher does just
// before calling agent, and returns its key.
func (r *dispatchRig) mark(t *testing.T, ctx context.Context, conv ids.ConversationID) ids.IdempotencyKey {
	t.Helper()
	open := dispatchOpenRun(t, ctx, r.h, conv)
	commit(t, ctx, r.h, func(tx *gorm.DB) error {
		return tx.Model(&intake.RunRow{}).Where("key = ?", open.Key).Update("dispatched_at", r.clock.Now()).Error
	})
	return ids.IdempotencyKey(open.Key)
}

// sendMidRun records that user entry no was written to run.
func (r *dispatchRig) sendMidRun(t *testing.T, ctx context.Context, conv ids.ConversationID, no intake.EntryNo, run ids.RunID) {
	t.Helper()
	commit(t, ctx, r.h, func(tx *gorm.DB) error {
		_, err := intake.UpdateEntry(ctx, tx, conv, no, intake.EntryChange{Run: &run})
		return err
	})
}

// apply applies ch in a transaction of its own and returns what was applied
// and that transaction.
func (r *dispatchRig) apply(t *testing.T, ctx context.Context, ch intake.AssistantChange) (intake.Applied, *gorm.DB) {
	t.Helper()
	var (
		a  intake.Applied
		in *gorm.DB
	)
	commit(t, ctx, r.h, func(tx *gorm.DB) error {
		in = tx
		var err error
		a, err = intake.DispatchApply(ctx, r.d, tx, ch)
		return err
	})
	return a, in
}

// dispatchOutcome is the change that reports outcome o of run.
func dispatchOutcome(run ids.RunID, o intake.AssistantOutcome) intake.AssistantChange {
	return intake.AssistantChange{Kind: intake.ChangeRunOutcome, At: dispatchNow, Run: run, Session: dispatchSession, Outcome: &o}
}

func dispatchValid() intake.AssistantOutcome {
	return intake.AssistantOutcome{Kind: intake.OutcomeValidResult, Replies: []intake.AssistantReply{{Text: "done"}}}
}

func dispatchInvalid() intake.AssistantOutcome {
	return intake.AssistantOutcome{Kind: intake.OutcomeInvalidResult, Problems: []string{"replies missing"}}
}

func dispatchSet(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID, set map[string]any) {
	t.Helper()
	commit(t, ctx, h, func(tx *gorm.DB) error {
		return tx.Model(&intake.ConversationRow{}).Where("id = ?", string(conv)).Updates(set).Error
	})
}

func dispatchStuckRunOf(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID) string {
	t.Helper()
	var got []string
	if err := h.WithContext(ctx).Model(&intake.ConversationRow{}).Where("id = ?", string(conv)).
		Pluck("stuck_run_id", &got).Error; err != nil || len(got) != 1 {
		t.Fatalf("read stuck_run_id of %s: %q, %v", conv, got, err)
	}
	return got[0]
}

// dispatchCheckStuck fails unless conv holds the count, the wish and the run.
func dispatchCheckStuck(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID, failures int, raised bool, run string) {
	t.Helper()
	c := dispatchConversationRow(t, ctx, h, conv)
	if got := dispatchStuckRunOf(t, ctx, h, conv); c.Failures != failures || c.StuckRaised != raised || got != run {
		t.Errorf("failures %d stuck %v run %q, want %d, %v, %q", c.Failures, c.StuckRaised, got, failures, raised, run)
	}
}

func dispatchReplies(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID) []intake.EntryRow {
	t.Helper()
	var rows []intake.EntryRow
	if err := h.WithContext(ctx).Where("conversation_id = ? AND kind = ?", string(conv), string(intake.EntryReply)).
		Order("no").Find(&rows).Error; err != nil {
		t.Fatalf("read replies: %v", err)
	}
	return rows
}

// dispatchCheckNoCallsOut fails when anything outside the transaction was
// called: agent, flow's reports and discards, live replies or the sequence.
func dispatchCheckNoCallsOut(t *testing.T, r *dispatchRig) {
	t.Helper()
	if calls := r.agent.Calls(); len(calls) != 0 {
		t.Errorf("agent calls = %+v, want none", calls)
	}
	if n := len(r.flow.Proposals()) + len(r.flow.Clears()) + len(r.flow.Discards()); n != 0 {
		t.Errorf("flow reports and discards = %d, want none", n)
	}
	if w := intake.LiveWatches(r.live); len(w) != 0 {
		t.Errorf("live watches = %v, want none", w)
	}
	if n := intake.SeqBumps(r.seq); n != 0 {
		t.Errorf("bumps = %d, want 0", n)
	}
}

// dispatchView is the state IF-0123-2 derives for a conversation from its
// rows.
type dispatchView struct {
	State    intake.ConversationState
	Stop     intake.StopReason
	Starting bool
}

func dispatchStateOf(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID) dispatchView {
	t.Helper()
	c := dispatchConversationRow(t, ctx, h, conv)
	switch {
	case c.DiscardedAt != nil:
		return dispatchView{State: intake.StateDiscarded}
	case c.DiscardRequestedAt != nil:
		return dispatchView{State: intake.StateDiscarding}
	}
	var open *dispatchRun
	last := intake.RunOutcome("")
	runs := dispatchRuns(t, ctx, h, conv)
	for i := range runs {
		if runs[i].Outcome == "" {
			open = &runs[i]
		} else {
			last = intake.RunOutcome(runs[i].Outcome)
		}
	}
	if open != nil {
		retry := []intake.RunOutcome{intake.OutcomeNoResult, intake.OutcomeInvalidResult, intake.OutcomeLost, intake.OutcomeServerError, intake.OutcomeNotStarted}
		if open.DispatchedAt == nil && slices.Contains(retry, last) {
			return dispatchView{State: intake.StateRetrying}
		}
		return dispatchView{State: intake.StateReplying, Starting: open.RunID == ""}
	}
	if c.StuckRaised {
		return dispatchView{State: intake.StateStopped, Stop: intake.StopLimit}
	}
	switch last {
	case intake.OutcomeLoginExpired:
		return dispatchView{State: intake.StateStopped, Stop: intake.StopLoginExpired}
	case intake.OutcomeRateLimited:
		return dispatchView{State: intake.StateStopped, Stop: intake.StopRateLimited}
	case intake.OutcomeStopped:
		words, err := intake.UnansweredWords(ctx, h, conv)
		if err != nil {
			t.Fatalf("unanswered words: %v", err)
		}
		if len(words) > 0 {
			return dispatchView{State: intake.StateStopped, Stop: intake.StopByUser}
		}
	}
	return dispatchView{State: intake.StateIdle}
}

// TestOutcomeTable checks each row of the outcome table of design-intake and
// each class of start that did not start: the row planned or its absence,
// the count, the digest position and the derived state.
func TestOutcomeTable(t *testing.T) {
	const run ids.RunID = "run-1"
	later := intake.DefaultRetryAfter
	reply := []intake.AssistantReply{{Text: "done"}}
	problems := []string{"no result file"}
	retrying := dispatchView{State: intake.StateRetrying}
	type want struct {
		failures int
		note     intake.NoteKind // empty when no row is planned
		words    []intake.EntryNo
		after    time.Duration
		digest   string
		view     dispatchView
	}
	cases := []struct {
		name       string
		unsent     bool // words said while the run runs and never sent
		outcome    intake.AssistantOutcome
		notStarted intake.NotStartedReason
		want       want
	}{
		{
			name: "valid result", outcome: intake.AssistantOutcome{Kind: intake.OutcomeValidResult, Replies: reply},
			want: want{0, "", nil, 0, dispatchTail, dispatchView{State: intake.StateIdle}},
		},
		{
			name: "valid result with unsent words", unsent: true, outcome: intake.AssistantOutcome{Kind: intake.OutcomeValidResult, Replies: reply},
			want: want{0, intake.NoteNewWords, []intake.EntryNo{2}, 0, dispatchTail, dispatchView{State: intake.StateReplying, Starting: true}},
		},
		{
			name: "no result", outcome: intake.AssistantOutcome{Kind: intake.OutcomeNoResult, Problems: problems},
			want: want{2, intake.NoteAfterNoResult, []intake.EntryNo{1}, 0, "p0", retrying},
		},
		{
			name: "invalid result", outcome: intake.AssistantOutcome{Kind: intake.OutcomeInvalidResult, Problems: problems},
			want: want{2, intake.NoteAfterInvalidResult, []intake.EntryNo{1}, 0, "p0", retrying},
		},
		{
			name: "lost", outcome: intake.AssistantOutcome{Kind: intake.OutcomeLost},
			want: want{2, intake.NoteAfterLost, []intake.EntryNo{1}, 0, "p0", retrying},
		},
		{
			name: "lost never confirmed started", outcome: intake.AssistantOutcome{Kind: intake.OutcomeLost, NeverConfirmedStarted: true},
			want: want{1, intake.NoteAfterLost, []intake.EntryNo{1}, 0, "p0", retrying},
		},
		{
			name: "server error", outcome: intake.AssistantOutcome{Kind: intake.OutcomeServerError},
			want: want{1, intake.NoteAfterServerError, []intake.EntryNo{1}, later, "p0", retrying},
		},
		{
			name: "login expired", outcome: intake.AssistantOutcome{Kind: intake.OutcomeLoginExpired},
			want: want{1, "", nil, 0, "p0", dispatchView{State: intake.StateStopped, Stop: intake.StopLoginExpired}},
		},
		{
			name: "rate limited", outcome: intake.AssistantOutcome{Kind: intake.OutcomeRateLimited},
			want: want{1, "", nil, 0, "p0", dispatchView{State: intake.StateStopped, Stop: intake.StopRateLimited}},
		},
		{
			name: "stopped", outcome: intake.AssistantOutcome{Kind: intake.OutcomeStopped},
			want: want{1, "", nil, 0, "p0", dispatchView{State: intake.StateStopped, Stop: intake.StopByUser}},
		},
		{
			name: "stopped with a valid result", outcome: intake.AssistantOutcome{Kind: intake.OutcomeStopped, Replies: reply},
			want: want{0, "", nil, 0, dispatchTail, dispatchView{State: intake.StateIdle}},
		},
		{
			name: "stopped with a valid result and unsent words", unsent: true, outcome: intake.AssistantOutcome{Kind: intake.OutcomeStopped, Replies: reply},
			want: want{0, "", nil, 0, dispatchTail, dispatchView{State: intake.StateStopped, Stop: intake.StopByUser}},
		},
		{
			name: "session not begun", outcome: intake.AssistantOutcome{Kind: intake.OutcomeNoResult, SessionNotBegun: true},
			want: want{2, intake.NoteFirstStart, []intake.EntryNo{1}, 0, "p0", retrying},
		},
		{
			name: "not started: no capacity", notStarted: intake.NotStartedNoCapacity,
			want: want{1, intake.NoteFirstStart, []intake.EntryNo{1}, later, "p0", retrying},
		},
		{
			name: "not started: backend unreachable", notStarted: intake.NotStartedBackendUnreachable,
			want: want{1, intake.NoteFirstStart, []intake.EntryNo{1}, later, "p0", retrying},
		},
		{
			name: "not started: image unusable", notStarted: intake.NotStartedImageUnusable,
			want: want{2, intake.NoteFirstStart, []intake.EntryNo{1}, later, "p0", retrying},
		},
		{
			name: "not started: sandbox unavailable", notStarted: intake.NotStartedSandboxUnavailable,
			want: want{2, intake.NoteFirstStart, []intake.EntryNo{1}, later, "p0", retrying},
		},
		{
			name: "not started: other", notStarted: intake.NotStartedOther,
			want: want{2, intake.NoteFirstStart, []intake.EntryNo{1}, later, "p0", retrying},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newDispatchRig(t)
			ctx := inTenant(t, tenantA)
			conv := ids.New[ids.ConversationID]()
			r.conversation(t, ctx, conv)
			r.say(t, ctx, conv, "first")
			dispatchSet(t, ctx, r.h, conv, map[string]any{"failures": 1, "digest_position": "p0"})

			var a intake.Applied
			wantOutcome, wantReason := string(tc.outcome.Kind), strings.Join(tc.outcome.Problems, "; ")
			if tc.notStarted != "" {
				wantOutcome, wantReason = string(intake.OutcomeNotStarted), string(tc.notStarted)
				key := r.mark(t, ctx, conv)
				intake.SetDigesterTail(r.digest, "tail-2")
				commit(t, ctx, r.h, func(tx *gorm.DB) error {
					var err error
					a, err = intake.DispatchNotStarted(ctx, r.d, tx, key, &intake.AgentNotStartedError{Session: dispatchSession, Run: run, Reason: tc.notStarted})
					return err
				})
			} else {
				r.record(t, ctx, conv, dispatchSession, run)
				if tc.unsent {
					if _, got := r.say(t, ctx, conv, "second"); got != intake.AcceptDeliver {
						t.Fatalf("accept while running = %v, want AcceptDeliver", got)
					}
				}
				intake.SetDigesterTail(r.digest, "tail-2")
				a, _ = r.apply(t, ctx, dispatchOutcome(run, tc.outcome))
			}

			runs := dispatchRuns(t, ctx, r.h, conv)
			ended := runs[0]
			if ended.Outcome != wantOutcome || ended.OutcomeReason != wantReason || ended.EndedAt == nil || !ended.EndedAt.Equal(dispatchNow) {
				t.Errorf("ended row: outcome %q reason %q at %v, want %q, %q, %v", ended.Outcome, ended.OutcomeReason, ended.EndedAt, wantOutcome, wantReason, dispatchNow)
			}
			planned := tc.want.note != ""
			if a.Conversation != conv || a.Dispatch != planned || a.Propose != nil || a.Clear != nil {
				t.Errorf("applied = %+v, want conversation %s, dispatch %v, no report", a, conv, planned)
			}
			switch {
			case planned && len(runs) == 2:
				next := runs[1]
				var problems []string
				if tc.want.note == intake.NoteAfterNoResult || tc.want.note == intake.NoteAfterInvalidResult {
					problems = tc.outcome.Problems
				}
				if next.N != 2 || next.Outcome != "" || next.DispatchedAt != nil || next.DigestTo != "tail-2" {
					t.Errorf("planned row = %+v, want attempt 2, planned only, digest to tail-2", next.RunRow)
				}
				if next.Note.Kind != tc.want.note || !slices.Equal(next.Note.Problems, problems) || !slices.Equal(next.Words, tc.want.words) {
					t.Errorf("planned row: note %+v hands %v, want %q with %q handing %v", next.Note, next.Words, tc.want.note, problems, tc.want.words)
				}
				if want := dispatchNow.Add(tc.want.after); !next.PlannedAt.Equal(want) {
					t.Errorf("planned row due at %v, want %v", next.PlannedAt, want)
				}
			case planned || len(runs) != 1:
				t.Fatalf("rows = %d, want %d", len(runs), map[bool]int{false: 1, true: 2}[planned])
			}
			c := dispatchConversationRow(t, ctx, r.h, conv)
			if c.Failures != tc.want.failures || c.DigestPosition != tc.want.digest {
				t.Errorf("failures %d digest position %q, want %d and %q", c.Failures, c.DigestPosition, tc.want.failures, tc.want.digest)
			}
			if got := dispatchStateOf(t, ctx, r.h, conv); got != tc.want.view {
				t.Errorf("state = %+v, want %+v", got, tc.want.view)
			}
			replies := dispatchReplies(t, ctx, r.h, conv)
			if valid := tc.want.digest == dispatchTail; valid != (len(replies) == 1) || len(replies) > 1 {
				t.Errorf("reply entries = %+v, want %d", replies, map[bool]int{false: 0, true: 1}[valid])
			} else if valid && (replies[0].RunID != string(run) || replies[0].Text != "done" || !replies[0].Settled) {
				t.Errorf("reply entry = %+v, want settled %q from %s", replies[0], "done", run)
			}
			if tc.notStarted != "" && c.SessionID != string(dispatchSession) {
				t.Errorf("session of the conversation = %q, want %q left by the start", c.SessionID, dispatchSession)
			}
			dispatchCheckNoCallsOut(t, r)
		})
	}
}

// TestOutcomeValidMovesDigestPositionWithReply checks that the reply entry,
// the count reset and the digest position commit together.
func TestOutcomeValidMovesDigestPositionWithReply(t *testing.T) {
	r := newDispatchRig(t)
	ctx := inTenant(t, tenantA)
	conv := ids.New[ids.ConversationID]()
	r.conversation(t, ctx, conv)
	dispatchSet(t, ctx, r.h, conv, map[string]any{"failures": 2, "digest_position": "p0"})
	r.say(t, ctx, conv, "first")
	r.record(t, ctx, conv, dispatchSession, "run-1")

	errRollback := errors.New("roll back")
	err := db.Transact(ctx, r.h, func(_ context.Context, tx *gorm.DB) error {
		if _, err := intake.DispatchApply(ctx, r.d, tx, dispatchOutcome("run-1", dispatchValid())); err != nil {
			return err
		}
		var c intake.ConversationRow
		if err := tx.Where("id = ?", string(conv)).Take(&c).Error; err != nil {
			return err
		}
		var n int64
		if err := tx.Model(&intake.EntryRow{}).Where("kind = ?", string(intake.EntryReply)).Count(&n).Error; err != nil {
			return err
		}
		if n != 1 || c.Failures != 0 || c.DigestPosition != dispatchTail {
			t.Errorf("inside: replies %d failures %d position %q, want 1, 0, %q", n, c.Failures, c.DigestPosition, dispatchTail)
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatalf("transaction = %v, want %v", err, errRollback)
	}
	c := dispatchConversationRow(t, ctx, r.h, conv)
	if n := len(dispatchReplies(t, ctx, r.h, conv)); n != 0 || c.Failures != 2 || c.DigestPosition != "p0" {
		t.Errorf("after the rollback: replies %d failures %d position %q, want 0, 2, p0", n, c.Failures, c.DigestPosition)
	}
	if open := dispatchOpenRun(t, ctx, r.h, conv); open.RunID != "run-1" {
		t.Errorf("open row after the rollback = %+v, want run-1's", open.RunRow)
	}

	r.clock.Advance(time.Minute)
	r.apply(t, ctx, dispatchOutcome("run-1", dispatchValid()))
	c = dispatchConversationRow(t, ctx, r.h, conv)
	if n := len(dispatchReplies(t, ctx, r.h, conv)); n != 1 || c.Failures != 0 || c.DigestPosition != dispatchTail {
		t.Errorf("after commit: replies %d failures %d position %q, want 1, 0, %q", n, c.Failures, c.DigestPosition, dispatchTail)
	}
	if !c.ActiveAt.Equal(r.clock.Now()) {
		t.Errorf("active at %v, want %v", c.ActiveAt, r.clock.Now())
	}
	if runs := dispatchRuns(t, ctx, r.h, conv); len(runs) != 1 || runs[0].Outcome != string(intake.OutcomeValidResult) {
		t.Errorf("rows = %+v, want the one row ended %s", runs, intake.OutcomeValidResult)
	}
}

// TestOutcomeInvalidKeepsDigestPosition checks that a run without a valid
// result leaves the digest position, so the next row's digest starts where
// the last valid result left it.
func TestOutcomeInvalidKeepsDigestPosition(t *testing.T) {
	r := newDispatchRig(t)
	ctx := inTenant(t, tenantA)
	conv := ids.New[ids.ConversationID]()
	r.conversation(t, ctx, conv)
	r.say(t, ctx, conv, "first")
	r.record(t, ctx, conv, dispatchSession, "run-1")
	r.apply(t, ctx, dispatchOutcome("run-1", dispatchValid()))

	intake.SetDigesterTail(r.digest, "tail-2")
	second, _ := r.say(t, ctx, conv, "second")
	r.record(t, ctx, conv, dispatchSession, "run-2")
	intake.SetDigesterTail(r.digest, "tail-3")
	r.apply(t, ctx, dispatchOutcome("run-2", dispatchInvalid()))

	if c := dispatchConversationRow(t, ctx, r.h, conv); c.DigestPosition != dispatchTail {
		t.Errorf("position after the invalid result %q, want %q", c.DigestPosition, dispatchTail)
	}
	open := dispatchOpenRun(t, ctx, r.h, conv)
	if open.N != 3 || open.DigestTo != "tail-3" || !slices.Equal(open.Words, []intake.EntryNo{second}) {
		t.Errorf("next row: attempt %d digest to %q hands %v, want 3, tail-3, [%d]", open.N, open.DigestTo, open.Words, second)
	}

	r.record(t, ctx, conv, dispatchSession, "run-3")
	r.apply(t, ctx, dispatchOutcome("run-3", dispatchValid()))
	if c := dispatchConversationRow(t, ctx, r.h, conv); c.DigestPosition != "tail-3" {
		t.Errorf("position after the next valid result %q, want tail-3", c.DigestPosition)
	}
}

// TestOutcomeUnconfirmedWordsHandedNext checks that words written to a run
// and never confirmed wait for the next run, which is planned for them.
func TestOutcomeUnconfirmedWordsHandedNext(t *testing.T) {
	r := newDispatchRig(t)
	ctx := inTenant(t, tenantA)
	conv := ids.New[ids.ConversationID]()
	r.conversation(t, ctx, conv)
	r.say(t, ctx, conv, "first")
	r.record(t, ctx, conv, dispatchSession, "run-1")
	second, _ := r.say(t, ctx, conv, "second")
	r.sendMidRun(t, ctx, conv, second, "run-1")
	third, _ := r.say(t, ctx, conv, "third")
	r.sendMidRun(t, ctx, conv, third, "run-1")
	r.apply(t, ctx, intake.AssistantChange{Kind: intake.ChangeMessageConfirmed, Run: "run-1", Session: dispatchSession, Message: intake.MessageID(second)})

	o := dispatchValid()
	o.Unconfirmed = []string{intake.MessageID(third)}
	a, _ := r.apply(t, ctx, dispatchOutcome("run-1", o))

	if row := storedRow(t, ctx, r.h, conv, third); row.Delivery != string(intake.DeliveryNextReply) || row.RunID != "" || row.Settled {
		t.Errorf("unconfirmed entry: delivery %q run %q settled %v, want next-reply, none, false", row.Delivery, row.RunID, row.Settled)
	}
	if row := storedRow(t, ctx, r.h, conv, second); row.Delivery != string(intake.DeliveryDelivered) || row.RunID != "run-1" || !row.Settled {
		t.Errorf("confirmed entry: delivery %q run %q settled %v, want delivered, run-1, true", row.Delivery, row.RunID, row.Settled)
	}
	if !a.Dispatch {
		t.Errorf("applied = %+v, want a dispatch", a)
	}
	open := dispatchOpenRun(t, ctx, r.h, conv)
	if open.N != 2 || open.Note.Kind != intake.NoteNewWords || !slices.Equal(open.Words, []intake.EntryNo{third}) {
		t.Errorf("next row: attempt %d note %q hands %v, want 2, %q, [%d]", open.N, open.Note.Kind, open.Words, intake.NoteNewWords, third)
	}
}

// TestOutcomeLimitMarksStuck checks that the counted failure that reaches the
// limit stores the wish to report its run and plans nothing: the project's
// limit read in the outcome's transaction, the global one for a global
// conversation. Words at the limit resume once; a further failure reports
// nothing new.
func TestOutcomeLimitMarksStuck(t *testing.T) {
	t.Run("project", func(t *testing.T) {
		const project ids.ProjectID = "project-1"
		r := newDispatchRig(t)
		r.flow.Policies = map[ids.ProjectID]intake.AssistantPolicy{project: {Limit: 2}}
		ctx := inTenant(t, tenantA)
		conv := ids.New[ids.ConversationID]()
		r.conversation(t, ctx, conv)
		dispatchSet(t, ctx, r.h, conv, map[string]any{"project_id": string(project)})
		r.say(t, ctx, conv, "first")

		r.record(t, ctx, conv, dispatchSession, "run-1")
		a, tx1 := r.apply(t, ctx, dispatchOutcome("run-1", dispatchInvalid()))
		if a.Propose != nil || !a.Dispatch {
			t.Errorf("first failure: applied %+v, want a dispatch and no report", a)
		}
		r.record(t, ctx, conv, dispatchSession, "run-2")
		a, tx2 := r.apply(t, ctx, dispatchOutcome("run-2", dispatchInvalid()))
		want := intake.StuckAssistant{Run: "run-2", Session: dispatchSession, Conversation: conv}
		if a.Propose == nil || *a.Propose != want || a.Clear != nil || a.Dispatch {
			t.Errorf("failure at the limit: applied %+v, want the report %+v and no dispatch", a, want)
		}
		dispatchCheckStuck(t, ctx, r.h, conv, 2, true, "run-2")
		if runs := dispatchRuns(t, ctx, r.h, conv); len(runs) != 2 || runs[1].Outcome == "" {
			t.Errorf("rows = %+v, want two ended rows", runs)
		}
		if txs := r.flow.PolicyTxs(); len(txs) != 2 || txs[0] != tx1 || txs[1] != tx2 {
			t.Errorf("policy read in %v, want the outcomes' transactions %p and %p", txs, tx1, tx2)
		}
		if got := dispatchStateOf(t, ctx, r.h, conv); got != (dispatchView{State: intake.StateStopped, Stop: intake.StopLimit}) {
			t.Errorf("state = %+v, want stopped at the limit", got)
		}

		if _, got := r.say(t, ctx, conv, "again"); got != intake.AcceptResume {
			t.Fatalf("accept at the limit = %v, want AcceptResume", got)
		}
		r.record(t, ctx, conv, dispatchSession, "run-3")
		a, _ = r.apply(t, ctx, dispatchOutcome("run-3", dispatchInvalid()))
		if a.Propose != nil || a.Clear != nil || a.Dispatch {
			t.Errorf("failure past the limit: applied %+v, want nothing", a)
		}
		dispatchCheckStuck(t, ctx, r.h, conv, 3, true, "run-2")
		dispatchCheckNoCallsOut(t, r)
	})
	t.Run("global", func(t *testing.T) {
		r := newDispatchRig(t)
		r.flow.Default = intake.AssistantPolicy{Limit: 10}
		ctx := inTenant(t, tenantA)
		conv := ids.New[ids.ConversationID]()
		r.conversation(t, ctx, conv)
		r.say(t, ctx, conv, "first")
		for i := 1; i <= 3; i++ {
			run := ids.RunID(fmt.Sprintf("run-%d", i))
			r.record(t, ctx, conv, dispatchSession, run)
			a, _ := r.apply(t, ctx, dispatchOutcome(run, dispatchInvalid()))
			if stuck := i == 3; (a.Propose != nil) != stuck || a.Dispatch == stuck {
				t.Errorf("failure %d: applied %+v, want report %v", i, a, stuck)
			}
		}
		dispatchCheckStuck(t, ctx, r.h, conv, 3, true, "run-3")
		if txs := r.flow.PolicyTxs(); len(txs) != 0 {
			t.Errorf("policy reads = %d, want none for a global conversation", len(txs))
		}
		dispatchCheckNoCallsOut(t, r)
	})
}

// TestOutcomeValidClearsStuck checks that the next valid result drops the
// wish and owes flow the clear of the reported run, which stays stored until
// the clear is made; a new report still goes with a clear owed.
func TestOutcomeValidClearsStuck(t *testing.T) {
	r := newDispatchRig(t)
	ctx := inTenant(t, tenantA)
	conv := ids.New[ids.ConversationID]()
	r.conversation(t, ctx, conv)
	fail := func(from, to int) intake.Applied {
		var a intake.Applied
		for i := from; i <= to; i++ {
			run := ids.RunID(fmt.Sprintf("run-%d", i))
			r.record(t, ctx, conv, dispatchSession, run)
			a, _ = r.apply(t, ctx, dispatchOutcome(run, dispatchInvalid()))
		}
		return a
	}
	r.say(t, ctx, conv, "first")
	fail(1, 3)
	dispatchCheckStuck(t, ctx, r.h, conv, 3, true, "run-3")

	if _, got := r.say(t, ctx, conv, "again"); got != intake.AcceptResume {
		t.Fatalf("accept at the limit = %v, want AcceptResume", got)
	}
	r.record(t, ctx, conv, dispatchSession, "run-4")
	a, _ := r.apply(t, ctx, dispatchOutcome("run-4", dispatchValid()))
	cleared := intake.StuckAssistant{Run: "run-3", Session: dispatchSession, Conversation: conv}
	if a.Clear == nil || *a.Clear != cleared || a.Propose != nil || a.Dispatch {
		t.Errorf("valid result: applied %+v, want the clear %+v only", a, cleared)
	}
	dispatchCheckStuck(t, ctx, r.h, conv, 0, false, "run-3")
	if got := dispatchStateOf(t, ctx, r.h, conv); got != (dispatchView{State: intake.StateIdle}) {
		t.Errorf("state = %+v, want idle", got)
	}

	r.say(t, ctx, conv, "more")
	a = fail(5, 7)
	report := intake.StuckAssistant{Run: "run-7", Session: dispatchSession, Conversation: conv}
	if a.Propose == nil || *a.Propose != report || a.Clear == nil || *a.Clear != cleared {
		t.Errorf("limit with a clear owed: applied %+v, want report %+v and clear %+v", a, report, cleared)
	}
	dispatchCheckStuck(t, ctx, r.h, conv, 3, true, "run-7")
	dispatchCheckNoCallsOut(t, r)
}

// TestOutcomeRelaysRepliesToRelayedWords checks that a valid result relays,
// inside its transaction, the reply addressed to each relayed entry, or the
// whole reply when none is, and that a failing relay rolls the outcome back.
func TestOutcomeRelaysRepliesToRelayedWords(t *testing.T) {
	setup := func(t *testing.T, r *dispatchRig, ctx context.Context) (ids.ConversationID, ids.ConversationID, []intake.EntryNo) {
		t.Helper()
		conv, asking := ids.New[ids.ConversationID](), ids.New[ids.ConversationID]()
		r.conversation(t, ctx, conv)
		relayed := func(text, key string) intake.NewEntry {
			e := words(conv, text, string(asking)+":"+key)
			e.FromConversation = asking
			return e
		}
		var nos []intake.EntryNo
		commit(t, ctx, r.h, func(tx *gorm.DB) error {
			for _, e := range []intake.NewEntry{relayed("asked one", "k1"), words(conv, "own words", ""), relayed("asked two", "k2")} {
				got, _, err := intake.AppendEntry(ctx, tx, e)
				if err != nil {
					return err
				}
				nos = append(nos, got.No)
			}
			_, err := intake.DispatchAccept(ctx, r.d, tx, conv, nos[2])
			return err
		})
		r.record(t, ctx, conv, dispatchSession, "run-1")
		return conv, asking, nos
	}

	t.Run("relayed", func(t *testing.T) {
		r := newDispatchRig(t)
		ctx := inTenant(t, tenantA)
		conv, asking, nos := setup(t, r, ctx)
		o := intake.AssistantOutcome{Kind: intake.OutcomeValidResult, Replies: []intake.AssistantReply{
			{To: intake.MessageID(nos[0]), Text: "to one"}, {Text: "general"}, {To: intake.MessageID(nos[1]), Text: "to own"},
		}}
		_, in := r.apply(t, ctx, dispatchOutcome("run-1", o))

		whole := "to one\n\ngeneral\n\nto own"
		calls := r.relay.Calls()
		if len(calls) != 2 {
			t.Fatalf("relay calls = %+v, want 2", calls)
		}
		for i, want := range []struct {
			no   intake.EntryNo
			key  string
			text string
		}{{nos[0], "k1", "to one"}, {nos[2], "k2", whole}} {
			c, rep := calls[i], calls[i].Reply
			if c.Tx != in {
				t.Errorf("relay %d in %p, want the outcome's transaction %p", i, c.Tx, in)
			}
			if rep.Asking != asking || rep.Target != conv || rep.Session != dispatchSession || rep.Run != "run-1" || rep.Text != want.text {
				t.Errorf("relay %d = %+v, want from %s to %s in session-1/run-1 with %q", i, rep, asking, conv, want.text)
			}
			if u := rep.Words.User; rep.Words.No != want.no || u == nil || u.FromConversation != asking || string(u.Key) != string(asking)+":"+want.key {
				t.Errorf("relay %d words = %+v (%+v), want entry %d from %s keyed %s:%s", i, rep.Words, u, want.no, asking, asking, want.key)
			}
		}
		if replies := dispatchReplies(t, ctx, r.h, conv); len(replies) != 1 || replies[0].Text != whole {
			t.Errorf("reply entries = %+v, want one with %q", replies, whole)
		}
	})
	t.Run("failing relay", func(t *testing.T) {
		r := newDispatchRig(t)
		r.relay.Err = errors.New("tell refused")
		ctx := inTenant(t, tenantA)
		conv, _, _ := setup(t, r, ctx)
		err := db.Transact(ctx, r.h, func(_ context.Context, tx *gorm.DB) error {
			_, err := intake.DispatchApply(ctx, r.d, tx, dispatchOutcome("run-1", dispatchValid()))
			return err
		})
		if !errors.Is(err, r.relay.Err) {
			t.Fatalf("apply = %v, want %v", err, r.relay.Err)
		}
		if open := dispatchOpenRun(t, ctx, r.h, conv); open.RunID != "run-1" {
			t.Errorf("open row = %+v, want run-1's still open", open.RunRow)
		}
		if replies := dispatchReplies(t, ctx, r.h, conv); len(replies) != 0 {
			t.Errorf("reply entries = %+v, want none", replies)
		}
	})
}

// TestStoppedResumesOnNextMessage checks that login expired, rate limited and
// stopped plan nothing, and that the next words plan a resume saying why.
func TestStoppedResumesOnNextMessage(t *testing.T) {
	cases := []struct {
		outcome intake.RunOutcome
		note    intake.NoteKind
	}{
		{intake.OutcomeLoginExpired, intake.NoteAfterLoginOrQuota},
		{intake.OutcomeRateLimited, intake.NoteAfterLoginOrQuota},
		{intake.OutcomeStopped, intake.NoteAfterStop},
	}
	for _, tc := range cases {
		t.Run(string(tc.outcome), func(t *testing.T) {
			r := newDispatchRig(t)
			ctx := inTenant(t, tenantA)
			conv := ids.New[ids.ConversationID]()
			r.conversation(t, ctx, conv)
			first, _ := r.say(t, ctx, conv, "first")
			r.record(t, ctx, conv, dispatchSession, "run-1")
			if a, _ := r.apply(t, ctx, dispatchOutcome("run-1", intake.AssistantOutcome{Kind: tc.outcome})); a.Dispatch {
				t.Errorf("applied = %+v, want no dispatch", a)
			}
			if runs := dispatchRuns(t, ctx, r.h, conv); len(runs) != 1 {
				t.Fatalf("rows after the outcome = %d, want 1", len(runs))
			}

			second, got := r.say(t, ctx, conv, "second")
			if got != intake.AcceptResume {
				t.Fatalf("accept = %v, want AcceptResume", got)
			}
			open := dispatchOpenRun(t, ctx, r.h, conv)
			if open.N != 2 || open.Note.Kind != tc.note || !slices.Equal(open.Words, []intake.EntryNo{first, second}) {
				t.Errorf("row: attempt %d note %q hands %v, want 2, %q, [%d %d]", open.N, open.Note.Kind, open.Words, tc.note, first, second)
			}
		})
	}
}
