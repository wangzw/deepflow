package flowtest_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/flowtest"
)

const (
	convID    = ids.ConversationID("5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d")
	project   = ids.ProjectID("0b9e8f2a-3c4d-4e5f-8a6b-7c8d9e0f1a2b")
	otherProj = ids.ProjectID("4e5f6a7b-8c9d-4e0f-8a1b-2c3d4e5f6a7b")
	unitA     = ids.ItemID("1c2d3e4f-5a6b-4c7d-8e9f-0a1b2c3d4e5f")
	unitB     = ids.ItemID("2d3e4f5a-6b7c-4d8e-9f0a-1b2c3d4e5f6a")
	sessionID = ids.SessionID("6b7c8d9e-0f1a-4b2c-9d3e-4f5a6b7c8d9e")
	runA      = ids.RunID("7c8d9e0f-1a2b-4c3d-8e4f-5a6b7c8d9e0f")
	runB      = ids.RunID("8d9e0f1a-2b3c-4d4e-9f5a-6b7c8d9e0f1a")
)

func key(name string) ids.IdempotencyKey { return ids.IdempotencyKey(string(convID) + ":" + name) }

func hold(name string, item ids.ItemID) flow.ControlRequest {
	return flow.ControlRequest{ID: key(name), Conversation: convID, Control: flow.HoldItem{Item: item}}
}

func tell(name string) flow.ControlRequest {
	return flow.ControlRequest{
		ID: key(name), Conversation: convID, Words: "use the new schema",
		Control: flow.TellSession{Session: sessionID, Text: "use the new schema"},
	}
}

func mustCall(t *testing.T, f *flowtest.Fake, req flow.ControlRequest) flow.ControlReply {
	t.Helper()
	reply, err := f.Call(context.Background(), req)
	if err != nil {
		t.Fatalf("Call %s: %v", req.ID, err)
	}
	return reply
}

func TestFakeControlsRepeat(t *testing.T) {
	ctx := context.Background()
	f := &flowtest.Fake{}

	if got := mustCall(t, f, hold("h1", unitA)); got.Outcome != flow.OutcomeApplied {
		t.Fatalf("default reply = %+v, want applied", got)
	}
	refused := flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "the unit has ended"}
	if err := f.SetReply(flow.ControlHoldItem, refused); err != nil {
		t.Fatal(err)
	}
	if got := mustCall(t, f, hold("h1", unitA)); got.Outcome != flow.OutcomeApplied {
		t.Errorf("repeat = %+v, want the first reply", got)
	}
	if got := mustCall(t, f, hold("h2", unitA)); got != refused {
		t.Errorf("new control = %+v, want %+v", got, refused)
	}
	if n, _ := f.ControlTail(ctx, nil); n != 2 {
		t.Errorf("a repeat wrote a record: tail = %d, want 2", n)
	}

	if _, err := f.Call(ctx, hold("h1", unitB)); !errors.Is(err, flow.ErrIDConflict) {
		t.Errorf("same ID, other target: err = %v, want ErrIDConflict", err)
	}
	other := flow.ControlRequest{ID: key("h1"), Conversation: convID, Control: flow.ReleaseHold{Item: unitA}}
	if _, err := f.Call(ctx, other); !errors.Is(err, flow.ErrIDConflict) {
		t.Errorf("same ID, other kind: err = %v, want ErrIDConflict", err)
	}
	if _, err := f.Call(ctx, flow.ControlRequest{ID: key("bad"), Control: flow.HoldItem{Item: unitA}}); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("no conversation: err = %v, want ErrInvalidRequest", err)
	}
	if _, err := f.Control(ctx, nil, key("bad")); !errors.Is(err, flow.ErrUnknownControl) {
		t.Errorf("invalid request was recorded: err = %v", err)
	}
	if err := f.SetReply(flow.ControlHoldItem, flow.ControlReply{Outcome: flow.OutcomeNotApplied}); err == nil {
		t.Error("SetReply accepted a refusal without a reason")
	}

	boom := errors.New("not recorded")
	f.SetError(flow.ControlReleaseHold, boom)
	if _, err := f.Call(ctx, flow.ControlRequest{ID: key("r1"), Conversation: convID, Control: flow.ReleaseHold{Item: unitA}}); !errors.Is(err, boom) {
		t.Errorf("SetError: err = %v", err)
	}
	if _, err := f.Control(ctx, nil, key("r1")); !errors.Is(err, flow.ErrUnknownControl) {
		t.Errorf("an errored call was kept: err = %v", err)
	}

	if got := mustCall(t, f, tell("t1")); got.Detail != (flow.TellDetail{Outcome: flow.TellDelivered}) {
		t.Errorf("default tell reply = %+v", got)
	}

	var methods []string
	for _, c := range f.Calls() {
		methods = append(methods, c.Method)
	}
	if want := 9; len(methods) < want {
		t.Fatalf("recorded %d calls, want at least %d", len(methods), want)
	}
	first := f.Calls()[0]
	if first.Method != "Call" || first.Request.ID != key("h1") {
		t.Errorf("first recorded call = %+v", first)
	}
}

func TestFakeStreams(t *testing.T) {
	ctx := context.Background()
	f := &flowtest.Fake{Now: func() time.Time { return time.Date(2027, 2, 1, 9, 0, 0, 0, time.UTC) }}

	if n, _ := f.ControlTail(ctx, nil); n != 0 {
		t.Fatalf("empty tail = %d, want 0", n)
	}
	mustCall(t, f, hold("h1", unitA))
	mustCall(t, f, tell("t1"))
	mustCall(t, f, hold("h2", unitB))

	got, err := f.ControlRecords(ctx, nil, 0, 2)
	if err != nil || len(got.Records) != 2 || got.Next != 2 {
		t.Fatalf("first page = %+v, %v", got, err)
	}
	for i, r := range got.Records {
		if r.Pos != uint64(i+1) || r.Kind != flow.ControlRecordRecorded {
			t.Errorf("record %d = %+v", i, r)
		}
	}
	if got.Records[1].Tell != flow.TellDelivered {
		t.Errorf("tell record lacks its tell outcome: %+v", got.Records[1])
	}
	got, err = f.ControlRecords(ctx, nil, 2, 2)
	if err != nil || len(got.Records) != 1 || got.Records[0].ID != key("h2") || got.Next != 3 {
		t.Fatalf("second page = %+v, %v", got, err)
	}
	got, err = f.ControlRecords(ctx, nil, 3, 5)
	if err != nil || len(got.Records) != 0 || got.Next != 3 {
		t.Errorf("page at the tail = %+v, %v; want empty with Next 3", got, err)
	}
	if _, err = f.ControlRecords(ctx, nil, 4, 5); !errors.Is(err, flow.ErrInvalidPosition) {
		t.Errorf("after beyond the tail: err = %v", err)
	}
	if _, err = f.ControlRecords(ctx, nil, 0, 0); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("limit 0: err = %v", err)
	}

	res, err := f.Result(key("t1"), flow.ControlReply{
		Outcome: flow.OutcomeApplied, Detail: flow.TellDetail{Outcome: flow.TellHandedToEngine},
	})
	if err != nil || res.Pos != 4 || res.Kind != flow.ControlRecordResulted || res.Tell != flow.TellHandedToEngine {
		t.Fatalf("Result = %+v, %v", res, err)
	}
	if _, err = f.Result(key("t1"), flow.ControlReply{Outcome: flow.OutcomeApplied}); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("tell result without a tell outcome: err = %v", err)
	}
	if _, err = f.Result(key("nope"), flow.ControlReply{Outcome: flow.OutcomeApplied}); !errors.Is(err, flow.ErrUnknownControl) {
		t.Errorf("result of an unknown control: err = %v", err)
	}
	if n, _ := f.ControlTail(ctx, nil); n != 4 {
		t.Errorf("tail after a rejected result = %d, want 4", n)
	}
	var tells []flow.ControlRecord
	all, _ := f.ControlRecords(ctx, nil, 0, 10)
	for _, r := range all.Records {
		if r.Control == flow.ControlTellSession {
			tells = append(tells, r)
		}
	}
	if len(tells) != 2 || tells[0].Tell != flow.TellDelivered || tells[1].Tell != flow.TellHandedToEngine {
		t.Errorf("tell records = %+v", tells)
	}
	view, err := f.Control(ctx, nil, key("t1"))
	if err != nil || view.Step != "resulted" || view.ResultAt == nil || view.Detail != (flow.TellDetail{Outcome: flow.TellHandedToEngine}) {
		t.Errorf("Control = %+v, %v", view, err)
	}

	if n, _ := f.ReplyTail(ctx, nil); n != 0 {
		t.Fatalf("empty reply tail = %d", n)
	}
	for _, text := range []string{"done", "also done"} {
		if _, err = f.AddReply(flow.Reply{Control: key("t1"), Session: sessionID, Text: text, Words: "use the new schema"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = f.AddReply(flow.Reply{Control: key("t1"), Session: sessionID, Words: "w"}); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("reply without text: err = %v", err)
	}
	rp, err := f.Replies(ctx, nil, 1, 5)
	if err != nil || len(rp.Replies) != 1 || rp.Replies[0].Pos != 2 || rp.Replies[0].Text != "also done" || rp.Next != 2 {
		t.Errorf("Replies after 1 = %+v, %v", rp, err)
	}
	if _, err := f.Replies(ctx, nil, 3, 5); !errors.Is(err, flow.ErrInvalidPosition) {
		t.Errorf("replies after beyond the tail: err = %v", err)
	}
	if n, _ := f.ReplyTail(ctx, nil); n != 2 {
		t.Errorf("reply tail = %d, want 2", n)
	}
}

func TestFakeStalls(t *testing.T) {
	ctx := context.Background()
	f := &flowtest.Fake{}
	f.BindRun(runA, sessionID)
	f.BindRun(runB, sessionID)

	for range 2 {
		if err := f.ProposeStall(ctx, runA, flow.SituationNoOutput); err != nil {
			t.Fatal(err)
		}
	}
	seq := f.ChangeSeq()
	if err := f.ProposeStall(ctx, runA, flow.SituationNoOutput); err != nil || f.ChangeSeq() != seq {
		t.Errorf("a repeated proposal changed something: err = %v, seq %d -> %d", err, seq, f.ChangeSeq())
	}
	for _, run := range []ids.RunID{runA, runB} {
		if err := f.ProposeStall(ctx, run, flow.SituationAssistantInvalid); err != nil {
			t.Fatal(err)
		}
	}
	want := []flowtest.ActiveStall{
		{Situation: flow.SituationNoOutput, Object: string(runA)},
		{Situation: flow.SituationAssistantInvalid, Object: string(sessionID)},
	}
	if got := f.ActiveStalls(); !slices.Equal(got, want) {
		t.Fatalf("stalls = %+v, want %+v", got, want)
	}

	if err := f.ClearStall(ctx, runB, flow.SituationAssistantInvalid); err != nil {
		t.Fatal(err)
	}
	if err := f.ClearStall(ctx, runB, flow.SituationAssistantInvalid); err != nil {
		t.Fatal(err)
	}
	if err := f.ClearStall(ctx, runB, flow.SituationNoOutput); err != nil {
		t.Fatal(err)
	}
	if got := f.ActiveStalls(); !slices.Equal(got, want[:1]) {
		t.Errorf("after clearing = %+v, want only the no-output stall", got)
	}

	if err := f.ProposeStall(ctx, "not-a-run", flow.SituationNoOutput); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("malformed run: err = %v", err)
	}
	if err := f.ClearStall(ctx, runA, flow.Situation("other")); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("unknown situation: err = %v", err)
	}
	if got := f.ActiveStalls(); len(got) != 1 {
		t.Errorf("a refused call changed the stalls: %+v", got)
	}
}

func TestFakeRecordsTx(t *testing.T) {
	ctx := context.Background()
	f := &flowtest.Fake{}
	f.SetAssistantPolicy(project, flow.AssistantPolicy{Limit: 3})
	tx := &gorm.DB{}

	_, _ = f.Items(ctx, nil, flow.ItemQuery{})
	_, _ = f.Items(ctx, tx, flow.ItemQuery{})
	_, _ = f.Actions(ctx, tx, flow.ActionQuery{Limit: 1})
	_, _ = f.Stalls(ctx, nil, flow.StallQuery{})
	_, _ = f.Projects(ctx, tx, "")
	_, _ = f.Positions(ctx, nil)
	_, _ = f.Queues(ctx, tx, "")
	_, _ = f.SessionWaits(ctx, nil, "")
	_, _ = f.AssistantPolicy(ctx, tx, project)
	_, _ = f.Control(ctx, nil, key("x"))
	_, _ = f.ControlRecords(ctx, tx, 0, 1)
	_, _ = f.ControlTail(ctx, nil)
	_, _ = f.Replies(ctx, tx, 0, 1)
	_, _ = f.ReplyTail(ctx, nil)
	_ = f.ProposeStall(ctx, runA, flow.SituationNoOutput)

	wantNil := map[string]bool{
		"Items": false, "Actions": false, "Stalls": true, "Projects": false, "Positions": true,
		"Queues": false, "SessionWaits": true, "AssistantPolicy": false, "Control": true,
		"ControlRecords": false, "ControlTail": true, "Replies": false, "ReplyTail": true,
		"ProposeStall": true,
	}
	seen := map[string]int{}
	for _, c := range f.Calls() {
		seen[c.Method]++
		if c.Method == "Items" {
			continue
		}
		if want, ok := wantNil[c.Method]; !ok || c.TxNil != want {
			t.Errorf("%s: TxNil = %v, want %v", c.Method, c.TxNil, want)
		}
	}
	calls := f.Calls()
	if calls[0].Method != "Items" || !calls[0].TxNil || calls[1].TxNil {
		t.Errorf("Items calls = %+v, %+v; want nil tx then a given tx", calls[0], calls[1])
	}
	for m := range wantNil {
		if seen[m] == 0 {
			t.Errorf("%s was not recorded", m)
		}
	}

	f.FailMethod("Positions", errors.New("down"))
	if _, err := f.Positions(ctx, nil); err == nil {
		t.Error("FailMethod had no effect")
	}
}

func TestFakeQueries(t *testing.T) {
	ctx := context.Background()
	f := &flowtest.Fake{}
	obj := func(p ids.ProjectID, id ids.ItemID) flow.ObjectRef {
		return flow.ObjectRef{Kind: flow.ObjectUnit, Project: p, ID: string(id)}
	}
	f.SetItems([]flow.ItemView{
		{Object: obj(project, unitA), UnitState: flow.UnitImplementing},
		{Object: obj(project, unitB), UnitState: flow.UnitEnded},
		{Object: obj(otherProj, unitA), UnitState: flow.UnitImplementing},
	})
	items, _ := f.Items(ctx, nil, flow.ItemQuery{Project: project, Open: true})
	if len(items) != 1 || items[0].Object.ID != string(unitA) {
		t.Errorf("open items of the project = %+v", items)
	}
	if items, _ = f.Items(ctx, nil, flow.ItemQuery{}); len(items) != 3 {
		t.Errorf("every item = %d, want 3", len(items))
	}
	if _, err := f.Items(ctx, nil, flow.ItemQuery{Project: "x"}); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("malformed project: err = %v", err)
	}

	var actions []flow.ActionRecord
	for i := range 3 {
		actions = append(actions, flow.ActionRecord{Key: key("a" + string(rune('0'+i))), Project: project})
	}
	f.SetActions(actions)
	pg, _ := f.Actions(ctx, nil, flow.ActionQuery{Limit: 2})
	if len(pg.Actions) != 2 || pg.Next == "" {
		t.Fatalf("first page = %+v", pg)
	}
	if pg, _ = f.Actions(ctx, nil, flow.ActionQuery{Limit: 2, Cursor: pg.Next}); len(pg.Actions) != 1 || pg.Next != "" {
		t.Errorf("last page = %+v", pg)
	}
	if _, err := f.Actions(ctx, nil, flow.ActionQuery{Limit: 2, Cursor: "junk"}); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("foreign cursor: err = %v", err)
	}

	f.SetStalls([]flow.StallRecord{{ID: "a", Project: project}, {ID: "b"}})
	if s, _ := f.Stalls(ctx, nil, flow.StallQuery{}); len(s) != 1 || s[0].ID != "a" {
		t.Errorf("stalls without the service level = %+v", s)
	}
	if s, _ := f.Stalls(ctx, nil, flow.StallQuery{ServiceLevel: true}); len(s) != 2 {
		t.Errorf("stalls with the service level = %+v", s)
	}

	f.SetQueues(project, flow.QueueView{Architect: []flow.QueueEntry{{Project: project}}})
	f.SetQueues(otherProj, flow.QueueView{Architect: []flow.QueueEntry{{Project: otherProj}}})
	if q, _ := f.Queues(ctx, nil, otherProj); len(q.Architect) != 1 || q.Architect[0].Project != otherProj {
		t.Errorf("queues of one project = %+v", q)
	}
	if q, _ := f.Queues(ctx, nil, ""); len(q.Architect) != 2 {
		t.Errorf("queues of every project = %+v", q)
	}

	f.SetAssistantPolicy(project, flow.AssistantPolicy{Limit: 3})
	if p, err := f.AssistantPolicy(ctx, nil, project); err != nil || p.Limit != 3 {
		t.Errorf("AssistantPolicy = %+v, %v", p, err)
	}
	if _, err := f.AssistantPolicy(ctx, nil, otherProj); !errors.Is(err, flow.ErrUnknownProject) {
		t.Errorf("unregistered project: err = %v", err)
	}
	if _, err := f.AssistantPolicy(ctx, nil, ""); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("empty project: err = %v", err)
	}
}

func TestFakeWaiter(t *testing.T) {
	f := &flowtest.Fake{}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if seq := f.ChangeSeq(); seq != 0 {
		t.Fatalf("initial sequence = %d", seq)
	}
	woke := make(chan uint64, 1)
	go func() {
		seq, err := f.WaitChange(ctx, 0)
		if err != nil {
			seq = 0
		}
		woke <- seq
	}()
	select {
	case seq := <-woke:
		t.Fatalf("WaitChange returned %d before any change", seq)
	case <-time.After(50 * time.Millisecond):
	}
	mustCall(t, f, hold("h1", unitA))
	select {
	case seq := <-woke:
		if seq == 0 {
			t.Fatal("WaitChange failed after a call")
		}
	case <-ctx.Done():
		t.Fatal("a call did not wake WaitChange")
	}

	seen := f.ChangeSeq()
	if got, err := f.WaitChange(ctx, seen-1); err != nil || got != seen {
		t.Errorf("WaitChange below the sequence = %d, %v; want %d at once", got, err, seen)
	}
	f.SetItems(nil)
	if f.ChangeSeq() <= seen {
		t.Error("a setter did not raise the sequence")
	}
	expired, stop := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer stop()
	if _, err := f.WaitChange(expired, f.ChangeSeq()); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("WaitChange at the sequence: err = %v, want the context's", err)
	}
}
