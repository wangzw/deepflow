package service_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storefake"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

func isTx(db *gorm.DB) bool {
	_, ok := db.Statement.ConnPool.(gorm.TxCommitter)
	return ok
}

func lastCall(t *testing.T, r rig) porttest.Call {
	t.Helper()
	calls := r.agent.Calls()
	if len(calls) == 0 {
		t.Fatal("the agent was not called")
	}
	return calls[len(calls)-1]
}

// TestReadsInCallerTx checks that a read uses the caller's transaction, a
// write one included, and opens a read-only transaction of its own only for a
// nil tx.
func TestReadsInCallerTx(t *testing.T) {
	r := open(t)
	r.sessions(port.SessionInfo{ID: sessionA, Kind: port.SessionKindEngineer})
	r.addControl("conv:tell", flow.TellSession{Session: sessionA, Text: "hi"})
	r.result("conv:tell", flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.TellDetail{Outcome: flow.TellDelivered}}, 2)
	r.reply("conv:tell", sessionA, records.ReplyBySession, "answer", 3)

	errRollback := errors.New("roll back")
	err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		// This control exists only inside the transaction.
		if _, _, err := r.s.AddControlResult(ctx, tx, pendingResult("conv:inside")); err != nil {
			return err
		}
		if _, err := records.RecordControl(ctx, tx, r.s, "conv:inside", at(4)); err != nil {
			return err
		}
		if _, err := r.svc.Control(ctx, tx, "conv:inside"); err != nil {
			t.Errorf("Control of an uncommitted control: %v", err)
		}
		if tail, err := r.svc.ControlTail(ctx, tx); err != nil || tail != 2 {
			t.Errorf("ControlTail in the write transaction = %d, %v; want 2", tail, err)
		}
		if page, err := r.svc.ControlRecords(ctx, tx, 1, 10); err != nil || len(page.Records) != 1 {
			t.Errorf("ControlRecords in the write transaction = %+v, %v; want the uncommitted record", page, err)
		}
		if _, err := r.svc.Replies(ctx, tx, 0, 10); err != nil {
			t.Errorf("Replies in the write transaction: %v", err)
		}
		last := lastCall(t, r)
		if last.Method != "Session" || last.Tx == nil || last.Tx.Statement.ConnPool != tx.Statement.ConnPool {
			t.Errorf("agent read = %s in %v, want Session in the caller's transaction", last.Method, last.Tx)
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatalf("Transact = %v", err)
	}

	if _, err := r.svc.Control(r.ctx, nil, "conv:inside"); !errors.Is(err, flow.ErrUnknownControl) {
		t.Errorf("Control of a rolled-back control = %v, want flow.ErrUnknownControl", err)
	}
	if tail, err := r.svc.ControlTail(r.ctx, nil); err != nil || tail != 1 {
		t.Errorf("ControlTail with a nil tx = %d, %v; want 1", tail, err)
	}
	if _, err := r.svc.Replies(r.ctx, nil, 0, 10); err != nil {
		t.Fatalf("Replies with a nil tx: %v", err)
	}
	last := lastCall(t, r)
	if last.Tx == nil || !isTx(last.Tx) || last.Tx == r.db {
		t.Errorf("agent read with a nil tx ran on %v, want a transaction of the service's own", last.Tx)
	}
}

func TestControlView(t *testing.T) {
	r := open(t)
	submitReq := flow.ControlRequest{ID: "conv:submit", Conversation: conversation, Words: "words of conv:submit", Control: submit("s")}
	r.addControl("conv:submit", submit("s"))

	got, err := r.svc.Control(r.ctx, nil, "conv:submit")
	if err != nil {
		t.Fatalf("Control: %v", err)
	}
	want := flow.ControlView{
		Request: submitReq, Project: registered, Target: string(registered), Step: records.StepRecorded,
		Outcome: flow.OutcomePending, RecordedAt: at(1),
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("pending control = %+v, want %+v", got, want)
	}

	applied := flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.SubmitRequirementDetail{Requirement: "req-a"}}
	r.result("conv:submit", applied, 3)
	if got, err = r.svc.Control(r.ctx, nil, "conv:submit"); err != nil {
		t.Fatalf("Control after the result: %v", err)
	}
	if got.Step != records.StepResulted || got.Outcome != flow.OutcomeApplied || !reflect.DeepEqual(got.Detail, applied.Detail) {
		t.Errorf("resulted control = %+v, want step resulted, applied, detail %v", got, applied.Detail)
	}
	if !got.RecordedAt.Equal(at(1)) || got.ResultAt == nil || !got.ResultAt.Equal(at(3)) {
		t.Errorf("times = recorded %v, result %v; want %v and %v", got.RecordedAt, got.ResultAt, at(1), at(3))
	}

	refused := flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "gone"}
	r.result("conv:submit", refused, 5)
	if got, err = r.svc.Control(r.ctx, nil, "conv:submit"); err != nil {
		t.Fatal(err)
	}
	if got.Outcome != flow.OutcomeNotApplied || got.Reason != "gone" || got.Detail != nil || !got.ResultAt.Equal(at(5)) {
		t.Errorf("latest result = %+v, want not applied for \"gone\" at %v", got, at(5))
	}

	if _, err = r.svc.Control(r.ctx, nil, "conv:none"); !errors.Is(err, flow.ErrUnknownControl) {
		t.Errorf("unknown control = %v, want flow.ErrUnknownControl", err)
	}

	r.addControl("conv:tell", flow.TellSession{Session: sessionA, Text: "hi"})
	if got, err = r.svc.Control(r.ctx, nil, "conv:tell"); err != nil || got.Target != string(sessionA) || got.Detail != nil {
		t.Errorf("pending tell = %+v, %v; want the session as target and no detail", got, err)
	}
}

func TestControlRecordsPage(t *testing.T) {
	r := open(t)
	if page, err := r.svc.ControlRecords(r.ctx, nil, 0, 5); err != nil || len(page.Records) != 0 || page.Next != 0 {
		t.Fatalf("empty log = %+v, %v; want no records and Next 0", page, err)
	}
	if tail, err := r.svc.ControlTail(r.ctx, nil); err != nil || tail != 0 {
		t.Fatalf("empty ControlTail = %d, %v", tail, err)
	}
	r.addControl("conv:a", submit("a"))
	r.addControl("conv:tell", flow.TellSession{Session: sessionA, Text: "hi"})
	r.result("conv:tell", flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.TellDetail{Outcome: flow.TellHandedToEngine}}, 2)
	r.result("conv:tell", flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.TellDetail{Outcome: flow.TellDelivered}}, 3)
	r.result("conv:a", flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "gone"}, 4)

	tail, err := r.svc.ControlTail(r.ctx, nil)
	if err != nil || tail != 4 {
		t.Fatalf("ControlTail = %d, %v; want 4", tail, err)
	}
	first, err := r.svc.ControlRecords(r.ctx, nil, 0, 3)
	if err != nil || len(first.Records) != 3 || first.Next != 3 {
		t.Fatalf("first page = %+v, %v; want three records, Next 3", first, err)
	}
	second, err := r.svc.ControlRecords(r.ctx, nil, first.Next, 3)
	if err != nil || len(second.Records) != 1 || second.Next != 4 {
		t.Fatalf("second page = %+v, %v; want one record, Next 4", second, err)
	}
	if end, err := r.svc.ControlRecords(r.ctx, nil, 4, 3); err != nil || len(end.Records) != 0 || end.Next != 4 {
		t.Errorf("page at the tail = %+v, %v; want no records, Next 4", end, err)
	}
	all := append(first.Records, second.Records...)
	for i, rec := range all {
		if rec.Pos != uint64(i+1) {
			t.Errorf("record %d has position %d", i, rec.Pos)
		}
		if err := rec.Validate(); err != nil {
			t.Errorf("record %d does not validate: %v", rec.Pos, err)
		}
	}
	if a := all[0]; a.Kind != flow.ControlRecordRecorded || a.ID != "conv:a" || a.Conversation != conversation ||
		a.Project != registered || a.Control != flow.ControlSubmitRequirement || a.Target != string(registered) ||
		a.Outcome != flow.OutcomePending || !a.At.Equal(at(1)) {
		t.Errorf("first record = %+v", a)
	}
	if tell := all[1]; tell.Kind != flow.ControlRecordRecorded || tell.Control != flow.ControlTellSession ||
		tell.Tell != flow.TellHandedToEngine || tell.Target != string(sessionA) {
		t.Errorf("recorded tell = %+v, want the first outcome with Tell handed-to-engine", tell)
	}
	if tell := all[2]; tell.Kind != flow.ControlRecordResulted || tell.Tell != flow.TellDelivered {
		t.Errorf("resulted tell = %+v, want Tell delivered", tell)
	}
	if last := all[3]; last.Kind != flow.ControlRecordResulted || last.Outcome != flow.OutcomeNotApplied || last.Reason != "gone" {
		t.Errorf("last record = %+v", last)
	}

	if _, err := r.svc.ControlRecords(r.ctx, nil, 0, 0); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("limit 0 = %v, want flow.ErrInvalidRequest", err)
	}
	if _, err := r.svc.ControlRecords(r.ctx, nil, 5, 3); !errors.Is(err, flow.ErrInvalidPosition) {
		t.Errorf("after beyond the tail = %v, want flow.ErrInvalidPosition", err)
	}
}

func TestRepliesPage(t *testing.T) {
	r := open(t)
	if page, err := r.svc.Replies(r.ctx, nil, 0, 5); err != nil || len(page.Replies) != 0 || page.Next != 0 {
		t.Fatalf("no replies = %+v, %v", page, err)
	}
	r.sessions(
		port.SessionInfo{ID: sessionEng, Kind: port.SessionKindEngineer, Owner: port.Owner{Project: registered, Item: "unit-1"}},
		port.SessionInfo{ID: sessionArc, Kind: port.SessionKindArchitect, Owner: port.Owner{Project: registered, Item: "task-1"}},
		port.SessionInfo{ID: sessionTri, Kind: port.SessionKindTriager, Owner: port.Owner{Project: registered, Report: "report-1"}},
		port.SessionInfo{ID: sessionDis, Kind: port.SessionKindDispatcher, Owner: port.Owner{Project: registered}},
		port.SessionInfo{ID: sessionAss, Kind: port.SessionKindAssistant, Owner: port.Owner{Conversation: conversation}},
	)
	for i, s := range []ids.SessionID{sessionEng, sessionArc, sessionTri, sessionDis, sessionAss, sessionGone} {
		id := ids.IdempotencyKey("conv:tell-" + string(s))
		r.addControl(id, flow.TellSession{Session: s, Text: "words to " + string(s)})
		by := records.ReplyBySession
		if s == sessionGone {
			by = records.ReplyByEngine
		}
		r.reply(id, s, by, "answer of "+string(s), i+2)
	}

	tail, err := r.svc.ReplyTail(r.ctx, nil)
	if err != nil || tail != 6 {
		t.Fatalf("ReplyTail = %d, %v; want 6", tail, err)
	}
	first, err := r.svc.Replies(r.ctx, nil, 0, 4)
	if err != nil || len(first.Replies) != 4 || first.Next != 4 {
		t.Fatalf("first page = %+v, %v; want four replies, Next 4", first, err)
	}
	second, err := r.svc.Replies(r.ctx, nil, first.Next, 4)
	if err != nil || len(second.Replies) != 2 || second.Next != 6 {
		t.Fatalf("second page = %+v, %v; want two replies, Next 6", second, err)
	}
	if end, err := r.svc.Replies(r.ctx, nil, 6, 4); err != nil || len(end.Replies) != 0 || end.Next != 6 {
		t.Errorf("page at the tail = %+v, %v", end, err)
	}
	all := append(first.Replies, second.Replies...)
	owners := []flow.ObjectRef{
		{Kind: flow.ObjectUnit, Project: registered, ID: "unit-1"},
		{Kind: flow.ObjectTask, Project: registered, ID: "task-1"},
		{Kind: flow.ObjectReport, Project: registered, ID: "report-1"},
		{Kind: flow.ObjectProject, Project: registered},
		{},
		{},
	}
	names := []ids.SessionID{sessionEng, sessionArc, sessionTri, sessionDis, sessionAss, sessionGone}
	for i, rep := range all {
		if err := rep.Validate(); err != nil {
			t.Errorf("reply %d does not validate: %v", rep.Pos, err)
		}
		id := ids.IdempotencyKey("conv:tell-" + string(names[i]))
		want := flow.Reply{
			Pos: uint64(i + 1), ID: string(id), Control: id, Session: names[i], Owner: owners[i],
			Text: "answer of " + string(names[i]), Words: "words to " + string(names[i]), ByEngine: names[i] == sessionGone, At: at(i + 2),
		}
		if !rep.At.Equal(want.At) {
			t.Errorf("reply %d at %v, want %v", rep.Pos, rep.At, want.At)
		}
		rep.At = want.At
		if !reflect.DeepEqual(rep, want) {
			t.Errorf("reply %d = %+v, want %+v", rep.Pos, rep, want)
		}
	}

	if _, err := r.svc.Replies(r.ctx, nil, 0, 0); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("limit 0 = %v, want flow.ErrInvalidRequest", err)
	}
	if _, err := r.svc.Replies(r.ctx, nil, 7, 3); !errors.Is(err, flow.ErrInvalidPosition) {
		t.Errorf("after beyond the tail = %v, want flow.ErrInvalidPosition", err)
	}
}

// TestRepliesOfMissingControl checks that a reply whose tell is gone is an
// error that names the class, not a reply without words.
func TestRepliesOfMissingControl(t *testing.T) {
	r := open(t)
	r.reply("conv:never", sessionA, records.ReplyBySession, "answer", 2)
	if _, err := r.svc.Replies(r.ctx, nil, 0, 5); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Replies = %v, want an error wrapping store.ErrNotFound", err)
	}
}

// TestRepliesAfterPruning checks that a reply whose tell passed the retention
// still reads with its words after PruneControlResults.
func TestRepliesAfterPruning(t *testing.T) {
	r := open(t)
	r.sessions(port.SessionInfo{ID: sessionA, Kind: port.SessionKindEngineer})
	tell := r.addControl("conv:tell", flow.TellSession{Session: sessionA, Text: "hi"})
	r.addControl("conv:newer", submit("newer"))
	r.reply(tell, sessionA, records.ReplyBySession, "answer", 3)
	if err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		c, err := r.s.ControlResult(ctx, tx, tell)
		if err != nil {
			return err
		}
		c.Final = true
		_, err = r.s.PutControlResult(ctx, tx, c)
		return err
	}); err != nil {
		t.Fatalf("finish the tell: %v", err)
	}
	if err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		c, err := r.s.ControlResult(ctx, tx, "conv:newer")
		if err != nil {
			return err
		}
		c.Final = true
		_, err = r.s.PutControlResult(ctx, tx, c)
		return err
	}); err != nil {
		t.Fatalf("finish the newer control: %v", err)
	}
	if err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		_, err := r.s.PruneControlResults(ctx, tx, registered, at(100))
		return err
	}); err != nil {
		t.Fatalf("prune: %v", err)
	}
	page, err := r.svc.Replies(r.ctx, nil, 0, 5)
	if err != nil || len(page.Replies) != 1 || page.Replies[0].Words != "hi" || page.Replies[0].Text != "answer" {
		t.Errorf("Replies after pruning = %+v, %v; want one reply with its words", page, err)
	}
}

// TestReadsStoreFailure checks that an error of the store, or of the agent,
// comes back from each read wrapping the failure without its text, with the
// class of the failure named.
func TestReadsStoreFailure(t *testing.T) {
	const marker = "driver: secret-host-marker unreachable"
	r := open(t)
	r.sessions(port.SessionInfo{ID: sessionA, Kind: port.SessionKindEngineer})
	r.addControl("conv:a", submit("a"))
	r.addControl("conv:tell", flow.TellSession{Session: sessionA, Text: "hi"})
	r.reply("conv:tell", sessionA, records.ReplyBySession, "answer", 3)
	failing := storefake.NewFailing(r.s)
	svc := r.serviceOver(failing)
	boom := errors.New(marker)
	busy := fmt.Errorf("%w: %s", db.ErrBusy, marker)
	reads := map[string]func() error{
		"ControlResult":     func() error { _, err := svc.Control(r.ctx, nil, "conv:a"); return err },
		"LastControlRecord": func() error { _, err := svc.Control(r.ctx, nil, "conv:a"); return err },
		"ControlRecordTail": func() error { _, err := svc.ControlTail(r.ctx, nil); return err },
		"ControlRecordTail page": func() error {
			_, err := svc.ControlRecords(r.ctx, nil, 0, 5)
			return err
		},
		"ControlRecordsAfter": func() error { _, err := svc.ControlRecords(r.ctx, nil, 0, 5); return err },
		"ReplyPosition":       func() error { _, err := svc.ReplyTail(r.ctx, nil); return err },
		"ReplyPosition page":  func() error { _, err := svc.Replies(r.ctx, nil, 0, 5); return err },
		"RepliesAfter":        func() error { _, err := svc.Replies(r.ctx, nil, 0, 5); return err },
	}
	methods := map[string]string{
		"ControlRecordTail page": "ControlRecordTail", "ReplyPosition page": "ReplyPosition",
	}
	for name, read := range reads {
		method := name
		if m, ok := methods[name]; ok {
			method = m
		}
		for _, injected := range []error{boom, busy} {
			failing.Fail(method, injected, 1)
			err := read()
			if !errors.Is(err, injected) || strings.Contains(err.Error(), marker) {
				t.Errorf("%s failing with %v: the read returned %v, want an error wrapping the failure without its text", name, injected, err)
			}
			if errors.Is(injected, db.ErrBusy) && !strings.Contains(err.Error(), "busy") {
				t.Errorf("%s failing busy: the read returned %v, want the class busy named", name, err)
			}
			if err := read(); err != nil {
				t.Errorf("%s: the read still fails after the injected failure was used: %v", name, err)
			}
		}
	}

	t.Run("the tell of a reply", func(t *testing.T) {
		failing.Fail("ControlResult", boom, 1)
		_, err := svc.Replies(r.ctx, nil, 0, 5)
		if !errors.Is(err, boom) || strings.Contains(err.Error(), marker) {
			t.Errorf("Replies = %v, want an error wrapping the failure without its text", err)
		}
	})

	t.Run("the owner of a reply", func(t *testing.T) {
		r.agent.SessionFunc = func(context.Context, *gorm.DB, ids.SessionID) (port.SessionInfo, error) {
			return port.SessionInfo{}, boom
		}
		_, err := svc.Replies(r.ctx, nil, 0, 5)
		if !errors.Is(err, boom) || strings.Contains(err.Error(), marker) {
			t.Errorf("Replies = %v, want an error wrapping the failure without its text", err)
		}
	})
}
