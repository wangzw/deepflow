package intake_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

var tellReplyAt = born.Add(time.Hour)

// tellReplyBumps counts bumps from any goroutine and signals each on bumped;
// probe, when set, runs before a bump is counted.
type tellReplyBumps struct {
	mu     sync.Mutex
	n      int
	probe  func()
	bumped chan struct{}
}

func (b *tellReplyBumps) Bump() {
	if b.probe != nil {
		b.probe()
	}
	b.mu.Lock()
	b.n++
	b.mu.Unlock()
	b.bumped <- struct{}{}
}

func (b *tellReplyBumps) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.n
}

// tellReplyEnv is a reader over a fake flow in tenant A of a fresh database,
// logging into logs.
type tellReplyEnv struct {
	h     *gorm.DB
	ctx   context.Context
	logs  *guardLogStore
	flow  *intake.TellReplyFlow
	disp  *intake.TellDispatcher
	bumps *tellReplyBumps
}

func newTellReplyEnv(t *testing.T) *tellReplyEnv {
	t.Helper()
	ctx, logs := guardRequest(t, tenantA)
	return &tellReplyEnv{
		h: openIntakeDB(t), ctx: ctx, logs: logs, flow: &intake.TellReplyFlow{},
		disp: &intake.TellDispatcher{}, bumps: &tellReplyBumps{bumped: make(chan struct{}, 16)},
	}
}

func (e *tellReplyEnv) reader() *intake.TellReplyReader {
	return intake.NewTellReplyReader(intake.TellDeps{
		DB: e.h, Dispatcher: e.disp, Flow: e.flow, Seq: e.bumps, Now: func() time.Time { return tellReplyAt },
	})
}

// tellAsked registers in conv a tell under key with outcome.
func tellAsked(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID, key, text string, outcome intake.TellOutcome, settled bool) intake.EntryNo {
	t.Helper()
	got, _ := appendIn(t, ctx, h, intake.NewEntry{
		Conversation: conv, Kind: intake.EntryTell, Time: born, Text: text, Key: key,
		Session: ids.New[ids.SessionID](), Outcome: string(outcome), Settled: settled,
	})
	return got.No
}

func tellScoped(conv ids.ConversationID, key string) ids.IdempotencyKey {
	return ids.IdempotencyKey(string(conv) + ":" + key)
}

func tellPosition(t *testing.T, ctx context.Context, h *gorm.DB, source string) string {
	t.Helper()
	pos, err := intake.ReadPosition(ctx, h, source)
	if err != nil {
		t.Fatalf("read position %s: %v", source, err)
	}
	return pos
}

// tellLogged takes the records of logs as "<message>: <reason or class>".
func tellLogged(logs *guardLogStore) []string {
	var out []string
	for _, r := range logs.take() {
		out = append(out, r.Msg+": "+r.Attrs["reason"]+r.Attrs["class"]+r.Attrs["error"])
	}
	return out
}

func tellAwait[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(10 * time.Second):
	}
	t.Fatalf("timed out waiting for %s", what)
	var zero T
	return zero
}

// tellStart runs r in its own goroutine; stop ends its context and waits for
// it to return.
func tellStart(t *testing.T, ctx context.Context, r *intake.TellReplyReader) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		tellAwait(t, done, "the reader to return at cleanup")
	})
	return func() {
		t.Helper()
		cancel()
		tellAwait(t, done, "the reader to return after its context ended")
	}
}

// tellAnswerView is what a test checks of a stored answer.
type tellAnswerView struct {
	Key, Text, Words, Session, Item string
	Answers                         int64
	Settled                         bool
}

func tellAnswerViewOf(r intake.EntryRow) tellAnswerView {
	return tellAnswerView{r.Key, r.Text, r.Words, r.SessionID, r.ItemID, r.AnswersNo, r.Settled}
}

// TestReplyRegisteredWithoutRun checks that flow's reply lands as a settled
// answer in the asking conversation with the tell's number and words, that
// the tell is settled, and that no run starts and one bump follows the
// commit; a reply to an unregistered tell answers the entry kept, not
// settled, under its key with flow's copy of the words.
func TestReplyRegisteredWithoutRun(t *testing.T) {
	e := newTellReplyEnv(t)
	conv := tellConv(t, e.ctx, e.h, ids.New[ids.SessionID](), nil)
	tellNo := tellAsked(t, e.ctx, e.h, conv, "k-1", "which unit is next?", intake.TellDelivered, false)
	answering, item := ids.New[ids.SessionID](), ids.New[ids.ItemID]()
	e.flow.QueueReply(intake.TellReply{ID: "reply-1", Key: tellScoped(conv, "k-1"), Session: answering, Item: item, Text: "unit 7", Words: "flow's copy", At: born})
	e.flow.QueueReply(intake.TellReply{ID: "reply-2", Key: tellScoped(conv, "k-lost"), Session: answering, Item: item, Text: "done", Words: "words never registered", At: born})
	e.bumps.probe = func() {
		if rows := tellRows(t, e.ctx, e.h, conv); len(rows) != 4 || !rows[0].Settled {
			t.Errorf("at the bump: %d entries committed, want the tell settled, the kept tell and two answers", len(rows))
		}
	}

	r := e.reader()
	if full, err := r.Pass(e.ctx); err != nil || full {
		t.Fatalf("pass = %v, %v; want a pass that is not full", full, err)
	}
	rows := tellRows(t, e.ctx, e.h, conv)
	if len(rows) != 4 {
		t.Fatalf("entries = %d, want the tell, its answer, the kept tell and its answer", len(rows))
	}
	if tell := rows[0]; !tell.Settled || tell.Outcome != string(intake.TellDelivered) {
		t.Errorf("tell = %+v, want delivered and settled", tell)
	}
	if kept := rows[2]; kept.Kind != string(intake.EntryTell) || kept.Key != "k-lost" || kept.Text != "words never registered" ||
		kept.SessionID != "" || kept.Outcome != "" || kept.Settled || !kept.CreatedAt.Equal(tellReplyAt) {
		t.Errorf("entry 3 = %+v, want a tell kept under k-lost, not settled, with flow's copy of the words", kept)
	}
	want := map[int]tellAnswerView{
		1: {"reply-1", "unit 7", "which unit is next?", string(answering), string(item), int64(tellNo), true},
		3: {"reply-2", "done", "words never registered", string(answering), string(item), rows[2].No, true},
	}
	for i, w := range want {
		row := rows[i]
		if got := tellAnswerViewOf(row); row.Kind != string(intake.EntryAnswer) || got != w || !row.CreatedAt.Equal(tellReplyAt) {
			t.Errorf("entry %d = %s %+v at %v, want %+v at %v", i+1, row.Kind, got, row.CreatedAt, w, tellReplyAt)
		}
	}
	if a, w := e.disp.Accepts(), e.disp.Wakes(); len(a) != 0 || len(w) != 0 || e.bumps.count() != 1 {
		t.Errorf("%d accepts, %d wakes, %d bumps; want no run and one bump", len(a), len(w), e.bumps.count())
	}
	for i, tx := range e.flow.ReadTxs() {
		if tx == nil || tx == e.h {
			t.Errorf("read %d ran outside the pass's transaction", i)
		}
	}
	if p, q := tellPosition(t, e.ctx, e.h, "flow-replies"), tellPosition(t, e.ctx, e.h, "flow-tell-results"); p != "2" || q != "" {
		t.Errorf("positions = %q, %q; want 2 and none", p, q)
	}

	if _, err := r.Pass(e.ctx); err != nil || len(tellRows(t, e.ctx, e.h, conv)) != 4 || e.bumps.count() != 1 {
		t.Errorf("pass with nothing new: %v, %d bumps; want nothing written", err, e.bumps.count())
	}
	if logged := tellLogged(e.logs); len(logged) != 0 {
		t.Errorf("logged %q, want nothing", logged)
	}
}

// TestTellResultChangeUpdatesEntry checks that a delivered tell changed to
// handed-to-engine is updated and settled, that a change naming no registered
// tell is kept, not settled, under its key, and that changes naming no
// conversation or an unknown outcome are skipped with a log line.
func TestTellResultChangeUpdatesEntry(t *testing.T) {
	e := newTellReplyEnv(t)
	conv := tellConv(t, e.ctx, e.h, ids.New[ids.SessionID](), nil)
	no := tellAsked(t, e.ctx, e.h, conv, "k-1", "please rebase", intake.TellDelivered, false)
	e.flow.QueueChange(intake.TellResultChange{Key: tellScoped(conv, "k-gone"), Outcome: intake.TellEnded})
	e.flow.QueueChange(intake.TellResultChange{Key: "not-scoped", Outcome: intake.TellEnded})
	e.flow.QueueChange(intake.TellResultChange{Key: tellScoped(conv, "k-1"), Outcome: "lost"})
	e.flow.QueueChange(intake.TellResultChange{Key: tellScoped(conv, "k-1"), Outcome: intake.TellHandedToEngine, Reason: "the run ended before reading", At: born})

	if _, err := e.reader().Pass(e.ctx); err != nil {
		t.Fatalf("pass: %v", err)
	}
	row := storedRow(t, e.ctx, e.h, conv, no)
	if row.Outcome != string(intake.TellHandedToEngine) || row.Reason != "the run ended before reading" || !row.Settled {
		t.Errorf("tell = %+v, want handed to the engine with the reason, settled", row)
	}
	rows := tellRows(t, e.ctx, e.h, conv)
	if len(rows) != 2 || e.bumps.count() != 1 {
		t.Fatalf("%d entries, %d bumps; want 2 and 1", len(rows), e.bumps.count())
	}
	if kept := rows[1]; kept.Kind != string(intake.EntryTell) || kept.Key != "k-gone" || kept.Text != "" || kept.SessionID != "" ||
		kept.Outcome != string(intake.TellEnded) || kept.Settled || !kept.CreatedAt.Equal(tellReplyAt) {
		t.Errorf("entry 2 = %+v, want a tell kept under k-gone, ended, not settled", kept)
	}
	if p, q := tellPosition(t, e.ctx, e.h, "flow-replies"), tellPosition(t, e.ctx, e.h, "flow-tell-results"); p != "" || q != "4" {
		t.Errorf("positions = %q, %q; want none and 4", p, q)
	}
	skip := intake.TellSkipMessage + ": "
	want := []string{skip + "the key names no conversation", skip + `unknown outcome "lost"`}
	if logged := tellLogged(e.logs); !slices.Equal(logged, want) {
		t.Errorf("logged %q, want %q", logged, want)
	}
}

// TestTellChangeAndReplyBeforeRegistration checks that a result change and a
// reply flow reports for a tell that intake has handed over but not yet
// registered are not passed over: once the registration has committed, the
// tell shows the change, settled, and the reply answers it, with no failed
// pass and no skip.
func TestTellChangeAndReplyBeforeRegistration(t *testing.T) {
	e := newTellReplyEnv(t)
	caller := tellConv(t, e.ctx, e.h, ids.New[ids.SessionID](), nil)
	target, item := ids.New[ids.SessionID](), ids.New[ids.ItemID]()
	read := make(chan struct{}, 8)
	e.flow.OnReplies = func() { read <- struct{}{} }
	r := e.reader()
	r.SetPause(time.Hour)
	stop := func() {}
	e.flow.OnTell = func(req intake.TellFlowRequest) {
		e.flow.QueueChange(intake.TellResultChange{Key: req.Key, Outcome: intake.TellHandedToEngine, Reason: "the run ended before reading"})
		e.flow.QueueReply(intake.TellReply{ID: "reply-1", Key: req.Key, Session: target, Item: item, Text: "rebased", Words: "flow's copy"})
		stop = tellStart(t, e.ctx, r)
		tellAwait(t, read, "the reader's read of flow's replies before the registration")
	}

	var registered tellBumps
	tell, err := intake.TellFlowTarget(e.ctx, e.h, e.flow, &registered, intake.TellFlowTargetRequest{
		From: caller, Run: ids.New[ids.RunID](), Key: "k-1", Target: target, Text: "please rebase", At: born,
	})
	if err != nil || tell.Tell == nil || tell.Tell.Outcome != intake.TellDelivered {
		t.Fatalf("tell = %+v, %v; want delivered", tell, err)
	}
	tellAwait(t, e.bumps.bumped, "the reader's bump")
	stop()

	rows := tellRows(t, e.ctx, e.h, caller)
	if len(rows) != 2 {
		t.Fatalf("entries = %+v, want the tell and its answer", rows)
	}
	if got := rows[0]; got.No != int64(tell.No) || got.Outcome != string(intake.TellHandedToEngine) ||
		got.Reason != "the run ended before reading" || !got.Settled {
		t.Errorf("entry 1 = %s %q %q settled %v answering %d; want tell %d handed to the engine with the reason, settled",
			got.Kind, got.Outcome, got.Reason, got.Settled, got.AnswersNo, tell.No)
	}
	want := tellAnswerView{"reply-1", "rebased", "please rebase", string(target), string(item), int64(tell.No), true}
	if got := tellAnswerViewOf(rows[1]); rows[1].Kind != string(intake.EntryAnswer) || got != want {
		t.Errorf("entry 2 = %s %q %+v, want an answer %+v", rows[1].Kind, rows[1].Outcome, got, want)
	}
	if p, q := tellPosition(t, e.ctx, e.h, "flow-replies"), tellPosition(t, e.ctx, e.h, "flow-tell-results"); p != "1" || q != "1" {
		t.Errorf("positions = %q, %q; want 1 and 1", p, q)
	}
	if registered.n != 1 || e.bumps.count() != 1 {
		t.Errorf("%d bumps of the registration, %d of the reader; want 1 and 1", registered.n, e.bumps.count())
	}
	if logged := tellLogged(e.logs); len(logged) != 0 {
		t.Errorf("logged %q, want nothing", logged)
	}
}

// TestTellReportsKeptAfterFailedRegistration checks that a result change and
// a reply flow reports for a tell whose registration failed are kept, and
// that the session's retry with the same key registers the tell on them: the
// tell shows the change, settled, with the caller's words and target, and the
// reply answers it, with nothing skipped. A tell kept for a reply alone takes
// flow's outcome at the retry and is settled, being answered.
func TestTellReportsKeptAfterFailedRegistration(t *testing.T) {
	e := newTellReplyEnv(t)
	caller := tellConv(t, e.ctx, e.h, ids.New[ids.SessionID](), nil)
	target, item := ids.New[ids.SessionID](), ids.New[ids.ItemID]()
	errInjected := errors.New("injected registration failure")
	armed := false
	if err := e.h.Callback().Create().Before("gorm:create").Register("tell_test:fail_registration", func(tx *gorm.DB) {
		if armed && tx.Statement.Table == "intake_entries" {
			_ = tx.AddError(errInjected)
		}
	}); err != nil {
		t.Fatalf("register the failure: %v", err)
	}
	var registered tellBumps
	tell := func(key string) (intake.Entry, error) {
		return intake.TellFlowTarget(e.ctx, e.h, e.flow, &registered, intake.TellFlowTargetRequest{
			From: caller, Run: ids.New[ids.RunID](), Key: key, Target: target, Text: "please rebase", At: born,
		})
	}
	failed := func(key string) {
		t.Helper()
		armed = true
		defer func() { armed = false }()
		if _, err := tell(key); !errors.Is(err, errInjected) {
			t.Fatalf("tell %s with a failing registration: error %v, want %v", key, err, errInjected)
		}
	}
	failed("k-1")

	scoped := tellScoped(caller, "k-1")
	e.flow.QueueChange(intake.TellResultChange{Key: scoped, Outcome: intake.TellHandedToEngine, Reason: "the run ended before reading"})
	e.flow.QueueReply(intake.TellReply{ID: "reply-1", Key: scoped, Session: target, Item: item, Text: "rebased", Words: "flow's copy"})
	if _, err := e.reader().Pass(e.ctx); err != nil {
		t.Fatalf("pass: %v", err)
	}
	got, err := tell("k-1")
	if err != nil || got.Tell == nil || got.Tell.Outcome != intake.TellHandedToEngine || !got.Settled {
		t.Fatalf("retried tell = %+v, %v; want handed to the engine, settled", got, err)
	}

	rows := tellRows(t, e.ctx, e.h, caller)
	if len(rows) != 2 {
		t.Fatalf("entries = %+v, want the tell and its answer", rows)
	}
	if r := rows[0]; r.No != int64(got.No) || r.Kind != string(intake.EntryTell) || r.Key != "k-1" || r.Text != "please rebase" ||
		r.SessionID != string(target) || r.Outcome != string(intake.TellHandedToEngine) || r.Reason != "the run ended before reading" || !r.Settled {
		t.Errorf("entry 1 = %+v, want tell %d to %s handed to the engine with the reason, settled", r, got.No, target)
	}
	want := tellAnswerView{"reply-1", "rebased", "flow's copy", string(target), string(item), int64(got.No), true}
	if a := tellAnswerViewOf(rows[1]); rows[1].Kind != string(intake.EntryAnswer) || a != want {
		t.Errorf("entry 2 = %s %+v, want an answer %+v", rows[1].Kind, a, want)
	}

	failed("k-2")
	e.flow.QueueReply(intake.TellReply{ID: "reply-2", Key: tellScoped(caller, "k-2"), Session: target, Item: item, Text: "on it", Words: "please rebase"})
	if _, err = e.reader().Pass(e.ctx); err != nil {
		t.Fatalf("pass: %v", err)
	}
	second, err := tell("k-2")
	if err != nil || second.Tell == nil || second.Tell.Outcome != intake.TellDelivered || second.Tell.Session != target || !second.Settled {
		t.Fatalf("retried tell k-2 = %+v, %v; want delivered to %s, settled", second, err, target)
	}
	if rows = tellRows(t, e.ctx, e.h, caller); len(rows) != 4 || rows[3].AnswersNo != int64(second.No) {
		t.Errorf("entries = %+v, want reply-2 answering tell %d", rows, second.No)
	}
	if logged := tellLogged(e.logs); len(logged) != 0 {
		t.Errorf("logged %q, want nothing", logged)
	}
}

// TestTellKeptUnsettledUntilRegistered checks that a tell entry kept for
// flow's reports is not settled while it has no target, whichever report
// opened it and whatever reached it after, and that the retry registering it
// settles it unless it is delivered with no answer.
func TestTellKeptUnsettledUntilRegistered(t *testing.T) {
	e := newTellReplyEnv(t)
	caller := tellConv(t, e.ctx, e.h, ids.New[ids.SessionID](), nil)
	target, item := ids.New[ids.SessionID](), ids.New[ids.ItemID]()
	reply := func(id, key string) {
		e.flow.QueueReply(intake.TellReply{ID: id, Key: tellScoped(caller, key), Session: target, Item: item, Text: "done", Words: "please rebase"})
	}
	change := func(key string, outcome intake.TellOutcome) {
		e.flow.QueueChange(intake.TellResultChange{Key: tellScoped(caller, key), Outcome: outcome})
	}
	reply("reply-1", "k-answered")
	reply("reply-2", "k-ended")
	change("k-handed", intake.TellHandedToEngine)
	change("k-delivered", intake.TellDelivered)
	change("k-ended", intake.TellEnded)
	if _, err := e.reader().Pass(e.ctx); err != nil {
		t.Fatalf("pass: %v", err)
	}
	cases := []struct {
		key     string
		settled bool
	}{{"k-answered", true}, {"k-ended", true}, {"k-handed", true}, {"k-delivered", false}}
	kept := map[string]intake.EntryRow{}
	for _, r := range tellRows(t, e.ctx, e.h, caller) {
		if r.Kind == string(intake.EntryTell) {
			kept[r.Key] = r
		}
	}
	for _, c := range cases {
		if r, ok := kept[c.key]; !ok || r.SessionID != "" || r.Settled {
			t.Errorf("kept tell %s = %+v, found %v; want one with no target, not settled", c.key, r, ok)
		}
	}

	for _, c := range cases {
		got, err := intake.TellFlowTarget(e.ctx, e.h, e.flow, &tellBumps{}, intake.TellFlowTargetRequest{
			From: caller, Run: ids.New[ids.RunID](), Key: c.key, Target: target, Text: "please rebase", At: born,
		})
		if err != nil || got.Tell == nil {
			t.Fatalf("retried tell %s = %+v, %v", c.key, got, err)
		}
		if r := storedRow(t, e.ctx, e.h, caller, got.No); r.SessionID != string(target) || r.Settled != c.settled || got.Settled != c.settled {
			t.Errorf("retried tell %s: stored to %q settled %v, returned settled %v; want to %s, settled %v",
				c.key, r.SessionID, r.Settled, got.Settled, target, c.settled)
		}
	}

	reply("reply-3", "k-delivered")
	if _, err := e.reader().Pass(e.ctx); err != nil {
		t.Fatalf("pass after the retries: %v", err)
	}
	if r := storedRow(t, e.ctx, e.h, caller, intake.EntryNo(kept["k-delivered"].No)); !r.Settled {
		t.Errorf("tell k-delivered after its answer = %+v, want settled", r)
	}
}

// TestTellReplyAfterKeptChangeKeepsFlowWords checks that a reply read after a
// result change opened the kept entry of its tell registers flow's copy of the
// words in the answer and as the kept tell's text, and that the retry replaces
// the tell's text alone with the caller's words.
func TestTellReplyAfterKeptChangeKeepsFlowWords(t *testing.T) {
	e := newTellReplyEnv(t)
	caller := tellConv(t, e.ctx, e.h, ids.New[ids.SessionID](), nil)
	target, item := ids.New[ids.SessionID](), ids.New[ids.ItemID]()
	scoped := tellScoped(caller, "k-1")
	r := e.reader()
	e.flow.QueueChange(intake.TellResultChange{Key: scoped, Outcome: intake.TellHandedToEngine, Reason: "the run ended before reading"})
	if _, err := r.Pass(e.ctx); err != nil {
		t.Fatalf("pass of the change: %v", err)
	}
	e.flow.QueueReply(intake.TellReply{ID: "reply-1", Key: scoped, Session: target, Item: item, Text: "rebased", Words: "w"})
	if _, err := r.Pass(e.ctx); err != nil {
		t.Fatalf("pass of the reply: %v", err)
	}

	rows := tellRows(t, e.ctx, e.h, caller)
	if len(rows) != 2 {
		t.Fatalf("entries = %+v, want the kept tell and its answer", rows)
	}
	kept, answer := rows[0], rows[1]
	if answer.Kind != string(intake.EntryAnswer) || answer.AnswersNo != kept.No || answer.Words != "w" {
		t.Errorf("entry 2 = %s answering %d with words %q; want an answer to entry %d with flow's words %q",
			answer.Kind, answer.AnswersNo, answer.Words, kept.No, "w")
	}
	if kept.Kind != string(intake.EntryTell) || kept.Text != "w" {
		t.Errorf("entry 1 = %s with text %q, want the kept tell with flow's words %q", kept.Kind, kept.Text, "w")
	}

	got, err := intake.TellFlowTarget(e.ctx, e.h, e.flow, &tellBumps{}, intake.TellFlowTargetRequest{
		From: caller, Run: ids.New[ids.RunID](), Key: "k-1", Target: target, Text: "please rebase", At: born,
	})
	if err != nil || int64(got.No) != kept.No || got.Text != "please rebase" {
		t.Fatalf("retried tell = %+v, %v; want entry %d with the caller's words", got, err, kept.No)
	}
	if a := storedRow(t, e.ctx, e.h, caller, intake.EntryNo(answer.No)); a.Words != "w" {
		t.Errorf("answer after the retry has words %q, want flow's %q", a.Words, "w")
	}
}

// TestReplyReaderResumesFromPosition checks that a failed pass leaves
// neither entries nor positions and is retried, that an unknown conversation
// is skipped while the position moves, and that a new reader continues
// after the stored positions, reading full pages without waiting.
func TestReplyReaderResumesFromPosition(t *testing.T) {
	e := newTellReplyEnv(t)
	conv := tellConv(t, e.ctx, e.h, ids.New[ids.SessionID](), nil)
	first := tellAsked(t, e.ctx, e.h, conv, "k-1", "first", intake.TellDelivered, false)
	second := tellAsked(t, e.ctx, e.h, conv, "k-2", "second", intake.TellDelivered, false)
	e.flow.QueueReply(intake.TellReply{ID: "reply-1", Key: tellScoped(ids.New[ids.ConversationID](), "k-1"), Text: "lost"})
	e.flow.QueueReply(intake.TellReply{ID: "reply-2", Key: tellScoped(conv, "k-1"), Text: "one"})
	errInjected := errors.New("open /srv/deepflow/secret/path: injected failure before commit")
	var reads atomic.Int32
	e.flow.OnResults = func() error {
		if reads.Add(1) <= 2 {
			return errInjected
		}
		return nil
	}

	r := e.reader()
	if _, err := r.Pass(e.ctx); !errors.Is(err, errInjected) {
		t.Fatalf("pass = %v, want %v", err, errInjected)
	}
	if n, p := len(tellRows(t, e.ctx, e.h, conv)), countRows(t, e.ctx, e.h, &intake.PositionRow{}); n != 2 || p != 0 || e.bumps.count() != 0 {
		t.Fatalf("after the failed pass: %d entries, %d positions, %d bumps; want 2, 0, 0", n, p, e.bumps.count())
	}
	e.logs.take()

	r.SetPause(time.Millisecond)
	stop := tellStart(t, e.ctx, r)
	tellAwait(t, e.bumps.bumped, "the bump of the retried pass")
	stop()
	rows := tellRows(t, e.ctx, e.h, conv)
	if len(rows) != 3 || rows[2].Key != "reply-2" || rows[2].AnswersNo != int64(first) || reads.Load() != 3 {
		t.Fatalf("after the retry: %d entries, %d result reads; want reply-2 answering entry %d after 3 reads", len(rows), reads.Load(), first)
	}
	if p := tellPosition(t, e.ctx, e.h, "flow-replies"); p != "2" {
		t.Errorf("replies position = %q, want 2 past the unknown conversation", p)
	}
	skip := intake.TellSkipMessage + ": no such conversation"
	if logged := tellLogged(e.logs); len(logged) != 3 || logged[0] != skip || logged[2] != skip ||
		logged[1] != intake.TellPassFailedMessage+": failed" {
		t.Errorf("logged %q, want a skip, the failed pass with class failed and no error text, a skip", logged)
	}

	e.flow.QueueReply(intake.TellReply{ID: "reply-3", Key: tellScoped(conv, "k-2"), Text: "two"})
	e.flow.QueueReply(intake.TellReply{ID: "reply-4", Key: tellScoped(conv, "k-1"), Text: "again"})
	waits := make(chan uint64, 4)
	e.flow.OnWait = func(seen uint64) { waits <- seen }
	next := e.reader()
	next.SetBatch(1)
	stop = tellStart(t, e.ctx, next)
	if seen := tellAwait(t, waits, "the new reader's wait"); seen != 4 {
		t.Errorf("new reader waits from %d, want 4", seen)
	}
	stop()
	rows = tellRows(t, e.ctx, e.h, conv)
	if len(rows) != 5 || rows[3].Key != "reply-3" || rows[3].AnswersNo != int64(second) ||
		rows[4].Key != "reply-4" || rows[4].AnswersNo != int64(first) || e.bumps.count() != 3 {
		t.Errorf("after the new reader: %d entries, %d bumps; want reply-3 and reply-4 and 3 bumps", len(rows), e.bumps.count())
	}
	if after := e.flow.RepliesAfter(); !slices.Equal(after, []string{"", "", "", "2", "3", "4"}) {
		t.Errorf("replies read after %q, want three from the start, then one full page after another", after)
	}
}

// TestReplyReaderTenantIsolation checks that a reader in tenant A writes only
// tenant A's entries and positions, also for a conversation identifier both
// tenants hold.
func TestReplyReaderTenantIsolation(t *testing.T) {
	h := openIntakeDB(t)
	ctxA, logsA := guardRequest(t, tenantA)
	ctxB, _ := guardRequest(t, tenantB)
	twin := ids.New[ids.ConversationID]()
	for _, ctx := range []context.Context{ctxA, ctxB} {
		commit(t, ctx, h, func(tx *gorm.DB) error {
			return tx.Create(&intake.ConversationRow{ID: string(twin), CreateKey: "create-twin", CreatedAt: born, ActiveAt: born}).Error
		})
		tellAsked(t, ctx, h, twin, "k-1", "same words", intake.TellDelivered, false)
	}
	onlyB := tellConv(t, ctxB, h, ids.New[ids.SessionID](), nil)
	tellAsked(t, ctxB, h, onlyB, "k-1", "only in B", intake.TellDelivered, false)
	commit(t, ctxB, h, func(tx *gorm.DB) error { return intake.WritePosition(ctxB, tx, "flow-replies", "b-7", born) })

	flow := &intake.TellReplyFlow{}
	flow.QueueReply(intake.TellReply{ID: "reply-1", Key: tellScoped(twin, "k-1"), Text: "answer"})
	flow.QueueReply(intake.TellReply{ID: "reply-2", Key: tellScoped(onlyB, "k-1"), Text: "answer"})
	flow.QueueChange(intake.TellResultChange{Key: tellScoped(twin, "k-1"), Outcome: intake.TellEnded, Reason: "the session ended"})
	flow.QueueChange(intake.TellResultChange{Key: tellScoped(onlyB, "k-1"), Outcome: intake.TellEnded})
	r := intake.NewTellReplyReader(intake.TellDeps{
		DB: h, Dispatcher: &intake.TellDispatcher{}, Flow: flow,
		Seq: &tellReplyBumps{bumped: make(chan struct{}, 1)}, Now: func() time.Time { return tellReplyAt },
	})
	if _, err := r.Pass(ctxA); err != nil {
		t.Fatalf("pass in A: %v", err)
	}

	if rows := tellRows(t, ctxA, h, twin); len(rows) != 2 || rows[0].Outcome != string(intake.TellEnded) || !rows[0].Settled || rows[1].Key != "reply-1" {
		t.Errorf("tenant A's entries = %+v, want the ended tell and its answer", rows)
	}
	for _, conv := range []ids.ConversationID{twin, onlyB} {
		if rows := tellRows(t, ctxB, h, conv); len(rows) != 1 || rows[0].Outcome != string(intake.TellDelivered) || rows[0].Settled {
			t.Errorf("tenant B's entries of %s = %+v, want the delivered tell alone", conv, rows)
		}
	}
	if p, q := tellPosition(t, ctxA, h, "flow-replies"), tellPosition(t, ctxA, h, "flow-tell-results"); p != "2" || q != "2" {
		t.Errorf("tenant A's positions = %q, %q; want 2 and 2", p, q)
	}
	if p, q := tellPosition(t, ctxB, h, "flow-replies"), tellPosition(t, ctxB, h, "flow-tell-results"); p != "b-7" || q != "" {
		t.Errorf("tenant B's positions = %q, %q; want b-7 and none", p, q)
	}
	skip := intake.TellSkipMessage + ": "
	if logged := tellLogged(logsA); !slices.Equal(logged, []string{skip + "no such conversation", skip + "no such conversation"}) {
		t.Errorf("logged %q, want the reply and the change of B's conversation skipped", logged)
	}
}

// TestReplyReaderWaitsForFlowChange checks that with nothing to read the
// reader waits on flow's sequence from the value taken before reading,
// registers a reply that arrives with a bump, and returns when ctx ends.
func TestReplyReaderWaitsForFlowChange(t *testing.T) {
	e := newTellReplyEnv(t)
	conv := tellConv(t, e.ctx, e.h, ids.New[ids.SessionID](), nil)
	no := tellAsked(t, e.ctx, e.h, conv, "k-1", "anyone there?", intake.TellDelivered, false)
	waits := make(chan uint64, 8)
	e.flow.OnWait = func(seen uint64) { waits <- seen }

	stop := tellStart(t, e.ctx, e.reader())
	if seen := tellAwait(t, waits, "the first wait"); seen != 0 {
		t.Errorf("first wait from %d, want 0", seen)
	}
	if n := len(e.flow.ReadTxs()); n != 2 || e.bumps.count() != 0 {
		t.Errorf("before any reply: %d reads, %d bumps; want one pass and no bump", n, e.bumps.count())
	}

	e.flow.QueueReply(intake.TellReply{ID: "reply-1", Key: tellScoped(conv, "k-1"), Text: "yes"})
	tellAwait(t, e.bumps.bumped, "the bump after the reply")
	if seen := tellAwait(t, waits, "the wait after the reply"); seen != 1 {
		t.Errorf("wait after the reply from %d, want 1", seen)
	}
	if rows := tellRows(t, e.ctx, e.h, conv); len(rows) != 2 || rows[1].AnswersNo != int64(no) {
		t.Errorf("entries = %+v, want the tell and its answer", rows)
	}

	stop()
	if logged := tellLogged(e.logs); len(logged) != 0 {
		t.Errorf("logged %q, want nothing", logged)
	}
}

// TestTellRegistryCountsEndedRegistrations checks that a pass whose
// transaction began before a registration ended is told to run again even
// when no key is being registered any more, and that a second call of leave
// ends nothing.
func TestTellRegistryCountsEndedRegistrations(t *testing.T) {
	const key = ids.IdempotencyKey("k")
	g := intake.NewTestTellRegistry()

	since := g.Mark()
	g.Enter(key)()
	if err := g.Check(key, since); err == nil {
		t.Errorf("Check after a registration ended since mark = nil, want an error")
	}
	if err := g.Check(key, g.Mark()); err != nil {
		t.Errorf("Check with a fresh mark and no registration under way = %v, want nil", err)
	}

	first, second := g.Enter(key), g.Enter(key)
	first()
	first()
	if err := g.Check(key, g.Mark()); err == nil {
		t.Errorf("Check with a second registration under way after a repeated leave = nil, want an error")
	}
	second()
	if err := g.Check(key, g.Mark()); err != nil {
		t.Errorf("Check after both registrations left = %v, want nil", err)
	}
}
