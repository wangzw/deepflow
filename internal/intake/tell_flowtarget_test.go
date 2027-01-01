package intake_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

// tellUserWords appends user words of conv received by run, sent from from
// when it is not empty.
func tellUserWords(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID, text string, run ids.RunID, from ids.ConversationID) intake.EntryNo {
	t.Helper()
	e := words(conv, text, "")
	e.Run, e.FromConversation = run, from
	got, _ := appendIn(t, ctx, h, e)
	return got.No
}

// tellRun stores r in intake_runs with the entry numbers handed to it.
func tellRun(t *testing.T, ctx context.Context, h *gorm.DB, r intake.RunRow, handed ...intake.EntryNo) {
	t.Helper()
	list, err := json.Marshal(append([]intake.EntryNo{}, handed...))
	if err != nil {
		t.Fatal(err)
	}
	r.Entries = string(list)
	commit(t, ctx, h, func(tx *gorm.DB) error { return tx.Create(&r).Error })
}

func tellConnsInUse(t *testing.T, h *gorm.DB) int {
	t.Helper()
	pool, err := h.DB()
	if err != nil {
		t.Fatalf("connection pool: %v", err)
	}
	return pool.Stats().InUse
}

// TestTellOtherSessionThreeResults checks that each result flow gives is
// registered as given, settled unless delivered, with flow called while no
// transaction is open, and that an unknown session or a failing flow
// registers nothing.
func TestTellOtherSessionThreeResults(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	caller := tellConv(t, ctx, h, ids.New[ids.SessionID](), nil)
	target := ids.New[ids.SessionID]()
	var (
		flow  intake.TellFlowDouble
		bumps tellBumps
	)
	flow.OnTell = func(req intake.TellFlowRequest) {
		if n := tellConnsInUse(t, h); n != 0 {
			t.Errorf("flow called for %s with %d connections in use, want none", req.Key, n)
		}
		for _, r := range tellRows(t, ctx, h, caller) {
			if string(caller)+":"+r.Key == string(req.Key) {
				t.Errorf("tell %s registered before flow was called", req.Key)
			}
		}
	}
	tell := func(key string, s ids.SessionID) (intake.Entry, error) {
		return intake.TellFlowTarget(ctx, h, &flow, &bumps, intake.TellFlowTargetRequest{
			From: caller, Run: ids.New[ids.RunID](), Key: key, Target: s, Text: "status of " + key, At: born.Add(time.Minute),
		})
	}

	cases := []struct {
		key     string
		res     intake.TellFlowResult
		settled bool
	}{
		{"k-1", intake.TellFlowResult{Outcome: intake.TellDelivered}, false},
		{"k-2", intake.TellFlowResult{Outcome: intake.TellHandedToEngine, Reason: "session is idle"}, true},
		{"k-3", intake.TellFlowResult{Outcome: intake.TellEnded, Reason: "unit withdrawn"}, true},
	}
	for i, c := range cases {
		flow.Script(ids.IdempotencyKey(string(caller)+":"+c.key), c.res)
		got, err := tell(c.key, target)
		if err != nil {
			t.Fatalf("tell %s: %v", c.key, err)
		}
		if got.Kind != intake.EntryTell || got.Tell == nil || got.Text != "status of "+c.key || got.Tell.Key != c.key ||
			got.Tell.Session != target || got.Tell.Outcome != c.res.Outcome || got.Tell.Reason != c.res.Reason || got.Settled != c.settled {
			t.Errorf("tell %s = %+v %+v, want %+v to %s, settled %v", c.key, got, got.Tell, c.res, target, c.settled)
		}
		rows := tellRows(t, ctx, h, caller)
		if len(rows) != i+1 || rows[i].No != int64(got.No) || rows[i].Outcome != string(c.res.Outcome) || rows[i].Settled != c.settled {
			t.Errorf("caller entries after %s = %+v, want the tell as number %d", c.key, rows, got.No)
		}
		if bumps.n != i+1 {
			t.Errorf("bumps after %s = %d, want %d", c.key, bumps.n, i+1)
		}
	}

	stranger := ids.New[ids.SessionID]()
	flow.MarkUnknown(stranger)
	if _, err := tell("k-4", stranger); !errors.Is(err, intake.ErrInvalidRequest) || !strings.Contains(err.Error(), string(stranger)) {
		t.Errorf("tell to an unknown session: error %v, want %v naming %s", err, intake.ErrInvalidRequest, stranger)
	}
	errFlow := errors.New("flow unreachable")
	flow.Fail(errFlow)
	if _, err := tell("k-5", target); !errors.Is(err, intake.ErrTellFlowFailed) || !errors.Is(err, errFlow) {
		t.Errorf("tell with a failing flow: error %v, want %v wrapping %v", err, intake.ErrTellFlowFailed, errFlow)
	}
	flow.Fail(nil)
	flow.Script(ids.IdempotencyKey(string(caller)+":k-6"), intake.TellFlowResult{Outcome: "lost"})
	if _, err := tell("k-6", target); !errors.Is(err, intake.ErrTellFlowFailed) {
		t.Errorf("tell answered with an unknown outcome: error %v, want %v", err, intake.ErrTellFlowFailed)
	}
	if rows := tellRows(t, ctx, h, caller); len(rows) != 3 || bumps.n != 3 || len(flow.TellCalls()) != 6 {
		t.Errorf("after refused tells: %d entries, %d bumps, %d flow calls; want 3, 3, 6", len(rows), bumps.n, len(flow.TellCalls()))
	}
}

// TestTellOtherSessionAttachesRunWords checks that flow receives the scoped
// key and exactly the user words the caller's run received, in number order,
// with words from another conversation marked with their source.
func TestTellOtherSessionAttachesRunWords(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	caller := tellConv(t, ctx, h, ids.New[ids.SessionID](), nil)
	other := tellConv(t, ctx, h, ids.New[ids.SessionID](), nil)
	run, earlier := ids.New[ids.RunID](), ids.New[ids.RunID]()

	handed := tellUserWords(t, ctx, h, caller, "rebase the unit", "", "")
	before := tellUserWords(t, ctx, h, caller, "an earlier request", earlier, "")
	tellUserWords(t, ctx, h, caller, "and then land it", run, "")
	unconfirmed := tellUserWords(t, ctx, h, caller, "not delivered yet", "", "")
	tellUserWords(t, ctx, h, caller, "can you check CI", run, other)
	appendIn(t, ctx, h, intake.NewEntry{Conversation: caller, Kind: intake.EntryReply, Time: born, Text: "on it", Run: run})
	tellUserWords(t, ctx, h, other, "words of the other conversation", run, "")
	tellRun(t, ctx, h, intake.RunRow{Key: "intake:" + string(caller) + ":1", ConversationID: string(caller), RunID: string(earlier), Outcome: "valid", PlannedAt: born}, before)
	tellRun(t, ctx, h, intake.RunRow{Key: "intake:" + string(caller) + ":2", ConversationID: string(caller), RunID: string(run), PlannedAt: born}, handed)
	tellRun(t, ctx, h, intake.RunRow{Key: "intake:" + string(other) + ":1", ConversationID: string(other), RunID: string(run), PlannedAt: born}, unconfirmed)

	var (
		flow  intake.TellFlowDouble
		bumps tellBumps
	)
	target := ids.New[ids.SessionID]()
	if _, err := intake.TellFlowTarget(ctx, h, &flow, &bumps, intake.TellFlowTargetRequest{
		From: caller, Run: run, Key: "k-1", Target: target, Text: "please look at CI", At: born,
	}); err != nil {
		t.Fatalf("tell: %v", err)
	}
	want := intake.TellFlowRequest{
		Key: ids.IdempotencyKey(string(caller) + ":k-1"), Conversation: caller, Session: target, Text: "please look at CI",
		Words: "rebase the unit\n\nand then land it\n\nFrom conversation " + string(other) + ":\ncan you check CI",
	}
	if calls := flow.TellCalls(); len(calls) != 1 || calls[0] != want {
		t.Errorf("flow calls = %+v, want one %+v", calls, want)
	}
}

// TestTellOtherSessionRetriesAfterFailedRegistration checks that a tell whose
// registration failed after flow answered calls flow again with the same key
// on retry and is then registered once.
func TestTellOtherSessionRetriesAfterFailedRegistration(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	caller := tellConv(t, ctx, h, ids.New[ids.SessionID](), nil)
	errInjected := errors.New("injected registration failure")
	armed := false
	if err := h.Callback().Create().Before("gorm:create").Register("tell_test:fail_registration", func(tx *gorm.DB) {
		if armed && tx.Statement.Table == "intake_entries" {
			_ = tx.AddError(errInjected)
		}
	}); err != nil {
		t.Fatalf("register the failure: %v", err)
	}

	var (
		flow  intake.TellFlowDouble
		bumps tellBumps
	)
	scoped := ids.IdempotencyKey(string(caller) + ":k-1")
	flow.Script(scoped, intake.TellFlowResult{Outcome: intake.TellHandedToEngine, Reason: "session is idle"})
	tell := func() (intake.Entry, error) {
		return intake.TellFlowTarget(ctx, h, &flow, &bumps, intake.TellFlowTargetRequest{
			From: caller, Run: ids.New[ids.RunID](), Key: "k-1", Target: ids.New[ids.SessionID](), Text: "hello", At: born,
		})
	}

	armed = true
	if _, err := tell(); !errors.Is(err, errInjected) {
		t.Fatalf("tell with a failing registration: error %v, want %v", err, errInjected)
	}
	if rows := tellRows(t, ctx, h, caller); len(rows) != 0 || bumps.n != 0 {
		t.Errorf("after the failed registration: %d entries, %d bumps; want none", len(rows), bumps.n)
	}

	armed = false
	first, err := tell()
	if err != nil || first.Tell == nil || first.Tell.Outcome != intake.TellHandedToEngine || first.Tell.Reason != "session is idle" {
		t.Fatalf("retried tell = %+v, %v; want handed to the engine", first, err)
	}
	if calls := flow.TellCalls(); len(calls) != 2 || calls[0].Key != scoped || calls[1].Key != scoped {
		t.Errorf("flow calls = %+v, want two with key %s", calls, scoped)
	}
	again, err := tell()
	if err != nil || again.No != first.No {
		t.Errorf("third tell = %+v, %v; want entry %d", again, err, first.No)
	}
	if rows := tellRows(t, ctx, h, caller); len(rows) != 1 || bumps.n != 1 || len(flow.TellCalls()) != 2 {
		t.Errorf("after the retry: %d entries, %d bumps, %d flow calls; want 1, 1, 2", len(rows), bumps.n, len(flow.TellCalls()))
	}
}

// TestTellRunWordsFindsTheRun checks which intake_runs row stands for the
// run: the row recording it, else the conversation's open row whose run
// identifier is not stored yet, else none and the words are empty.
func TestTellRunWordsFindsTheRun(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	conv := tellConv(t, ctx, h, ids.New[ids.SessionID](), nil)
	other := tellConv(t, ctx, h, ids.New[ids.SessionID](), nil)
	run := ids.New[ids.RunID]()
	wordsOf := func(c ids.ConversationID, r ids.RunID) (string, error) {
		var got string
		err := db.Transact(ctx, h, func(ctx context.Context, tx *gorm.DB) error {
			var err error
			got, err = intake.TellRunWords(ctx, tx, c, r)
			return err
		})
		return got, err
	}
	runRow := func(c ids.ConversationID, n string, r ids.RunID, outcome string, planned time.Time) intake.RunRow {
		return intake.RunRow{Key: "intake:" + string(c) + ":" + n, ConversationID: string(c), RunID: string(r), Outcome: outcome, PlannedAt: planned}
	}

	if got, err := wordsOf(conv, run); err != nil || got != "" {
		t.Errorf("words with no run row = %q, %v; want empty", got, err)
	}
	first := tellUserWords(t, ctx, h, conv, "start the project", "", "")
	second := tellUserWords(t, ctx, h, conv, "use the default image", "", "")
	third := tellUserWords(t, ctx, h, conv, "and keep the logs", "", "")
	tellRun(t, ctx, h, runRow(conv, "1", "", "valid", born.Add(2*time.Hour)), first)
	tellRun(t, ctx, h, runRow(conv, "2", "", "", born), second, third)
	tellRun(t, ctx, h, runRow(other, "1", "", "", born.Add(time.Hour)), first)
	if got, err := wordsOf(conv, run); err != nil || got != "use the default image\n\nand keep the logs" {
		t.Errorf("words of the run not recorded yet = %q, %v; want the open row's", got, err)
	}

	tellRun(t, ctx, h, runRow(conv, "3", run, "valid", born), first)
	if got, err := wordsOf(conv, run); err != nil || got != "start the project" {
		t.Errorf("words of the recorded run = %q, %v; want its row's only", got, err)
	}

	busy := tellConv(t, ctx, h, ids.New[ids.SessionID](), nil)
	tellRun(t, ctx, h, runRow(busy, "1", ids.New[ids.RunID](), "", born), tellUserWords(t, ctx, h, busy, "another run's words", "", ""))
	if got, err := wordsOf(busy, run); err != nil || got != "" {
		t.Errorf("words beside another run's open row = %q, %v; want empty", got, err)
	}
	if _, err := wordsOf(conv, ""); err == nil {
		t.Error("words of an empty run identifier: no error")
	}
}
