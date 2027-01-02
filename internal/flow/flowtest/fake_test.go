package flowtest_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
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
	_, _ = f.Requirements(ctx, nil, flow.RequirementQuery{Limit: 1})
	_, _ = f.Reports(ctx, tx, flow.ReportQuery{Limit: 1})
	_, _ = f.Grants(ctx, nil, flow.GrantQuery{Limit: 1})
	_, _ = f.Instructions(ctx, tx, "")
	_, _ = f.TrainBlockers(ctx, nil, "")
	_, _ = f.IneffectiveCancels(ctx, tx, "")

	wantNil := map[string]bool{
		"Items": false, "Actions": false, "Stalls": true, "Projects": false, "Positions": true,
		"Queues": false, "SessionWaits": true, "AssistantPolicy": false, "Control": true,
		"ControlRecords": false, "ControlTail": true, "Replies": false, "ReplyTail": true,
		"ProposeStall": true, "Requirements": true, "Reports": false, "Grants": true,
		"Instructions": false, "TrainBlockers": true, "IneffectiveCancels": false,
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

const thirdProj = ids.ProjectID("5f6a7b8c-9d0e-4f1a-8b2c-3d4e5f6a7b8c")

func uuid(n int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", n) }

// TestFakeRecordQueries checks the record queries of the Fake: the setters
// raise the sequence, each query selects by project, a report by either of
// its projects, the paged ones page with their own cursors, and results are
// copies.
func TestFakeRecordQueries(t *testing.T) {
	ctx := context.Background()
	f := &flowtest.Fake{}
	seq := f.ChangeSeq()
	var reqs []flow.RequirementView
	for i, p := range []ids.ProjectID{project, otherProj, project, project} {
		reqs = append(reqs, flow.RequirementView{ID: ids.RequirementID(uuid(i)), Project: p, Tasks: []ids.ItemID{unitA}})
	}
	f.SetRequirements(reqs)
	f.SetReports([]flow.ReportView{
		{ID: ids.ReportID(uuid(10)), Project: project, From: otherProj},
		{ID: ids.ReportID(uuid(11)), Project: otherProj, From: project},
		{ID: ids.ReportID(uuid(12)), Project: otherProj, From: thirdProj},
	})
	f.SetGrants([]flow.GrantView{
		{ID: flow.GrantID(uuid(20)), Project: project},
		{ID: flow.GrantID(uuid(21)), Project: project},
		{ID: flow.GrantID(uuid(22)), Project: otherProj},
	})
	f.SetInstructions([]flow.InstructionView{{Project: project, Words: "a"}, {Project: otherProj, Words: "b"}})
	f.SetTrainBlockers([]flow.TrainBlocker{{Unit: unitA, Project: project}, {Unit: unitB, Project: otherProj}})
	f.SetIneffectiveCancels([]flow.IneffectiveCancel{{Unit: unitB, Project: otherProj, Controls: []ids.IdempotencyKey{key("c")}}})
	if got := f.ChangeSeq(); got != seq+6 {
		t.Errorf("sequence after six setters = %d, want %d", got, seq+6)
	}

	pg, err := f.Requirements(ctx, nil, flow.RequirementQuery{Project: project, Limit: 2})
	if err != nil || len(pg.Requirements) != 2 || pg.Requirements[1].ID != reqs[2].ID || pg.Next == "" {
		t.Fatalf("first page of the project's requirements = %+v, %v", pg, err)
	}
	first := pg.Next
	if pg, err = f.Requirements(ctx, nil, flow.RequirementQuery{Project: project, Cursor: first, Limit: 2}); err != nil ||
		len(pg.Requirements) != 1 || pg.Requirements[0].ID != reqs[3].ID || pg.Next != "" {
		t.Errorf("last page = %+v, %v", pg, err)
	}
	if pg, _ = f.Requirements(ctx, nil, flow.RequirementQuery{Limit: 10}); len(pg.Requirements) != 4 || pg.Next != "" {
		t.Errorf("every project's requirements = %+v", pg)
	}
	pg.Requirements[0].Tasks[0] = unitB
	if again, _ := f.Requirements(ctx, nil, flow.RequirementQuery{Limit: 1}); again.Requirements[0].Tasks[0] != unitA {
		t.Error("changing a result changed the Fake")
	}

	reports, _ := f.Reports(ctx, nil, flow.ReportQuery{Project: project, Limit: 5})
	if len(reports.Reports) != 2 || reports.Reports[0].ID != ids.ReportID(uuid(10)) || reports.Reports[1].ID != ids.ReportID(uuid(11)) {
		t.Errorf("reports received or sent by the project = %+v", reports)
	}
	grants, _ := f.Grants(ctx, nil, flow.GrantQuery{Project: project, Limit: 1})
	if len(grants.Grants) != 1 || grants.Next == "" {
		t.Fatalf("first page of grants = %+v", grants)
	}
	if rest, _ := f.Grants(ctx, nil, flow.GrantQuery{Project: project, Cursor: grants.Next, Limit: 1}); len(rest.Grants) != 1 ||
		rest.Grants[0].ID != flow.GrantID(uuid(21)) || rest.Next != "" {
		t.Errorf("second page of grants = %+v", rest)
	}
	refused := map[string]error{}
	_, refused["unknown cursor"] = f.Grants(ctx, nil, flow.GrantQuery{Cursor: "junk", Limit: 1})
	_, refused["another list's cursor"] = f.Grants(ctx, nil, flow.GrantQuery{Project: project, Cursor: first, Limit: 1})
	more, _ := f.Reports(ctx, nil, flow.ReportQuery{Project: otherProj, Limit: 2})
	_, refused["offset past the selection"] = f.Reports(ctx, nil, flow.ReportQuery{Project: thirdProj, Cursor: more.Next, Limit: 1})
	_, refused["no limit"] = f.Requirements(ctx, nil, flow.RequirementQuery{})
	_, refused["malformed project"] = f.Instructions(ctx, nil, "p1")
	_, refused["malformed project of blockers"] = f.TrainBlockers(ctx, nil, "p1")
	_, refused["malformed project of cancels"] = f.IneffectiveCancels(ctx, nil, "p1")
	for name, err := range refused {
		if !errors.Is(err, flow.ErrInvalidRequest) {
			t.Errorf("%s: err = %v, want ErrInvalidRequest", name, err)
		}
	}

	if ins, _ := f.Instructions(ctx, nil, otherProj); len(ins) != 1 || ins[0].Words != "b" {
		t.Errorf("instructions of one project = %+v", ins)
	}
	if ins, _ := f.Instructions(ctx, nil, ""); len(ins) != 2 {
		t.Errorf("instructions of every project = %+v", ins)
	}
	if b, _ := f.TrainBlockers(ctx, nil, project); len(b) != 1 || b[0].Unit != unitA {
		t.Errorf("blockers of one project = %+v", b)
	}
	if c, _ := f.IneffectiveCancels(ctx, nil, project); len(c) != 0 {
		t.Errorf("cancels of a project without any = %+v", c)
	}
	if c, _ := f.IneffectiveCancels(ctx, nil, ""); len(c) != 1 || c[0].Controls[0] != key("c") {
		t.Errorf("cancels of every project = %+v", c)
	}

	down := errors.New("down")
	f.FailMethod("Grants", down)
	if _, err := f.Grants(ctx, nil, flow.GrantQuery{Limit: 1}); !errors.Is(err, down) {
		t.Errorf("failing Grants: err = %v", err)
	}
	calls := f.Calls()
	if last := calls[len(calls)-1]; last.Method != "Grants" || !last.TxNil || last.Limit != 1 {
		t.Errorf("failing call recorded as %+v", last)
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
	ended, end := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		_, err := f.WaitChange(ended, f.ChangeSeq())
		errc <- err
	}()
	end()
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Errorf("WaitChange at the sequence: err = %v, want the context's", err)
	}
}

// wreck changes everything reachable from v that a caller could write to: the
// elements of slices, the entries of maps and the targets of pointers.
func wreck(v reflect.Value) {
	switch v.Kind() {
	case reflect.Slice:
		for i := range v.Len() {
			wreck(v.Index(i))
		}
		for i := range v.Len() {
			v.Index(i).SetZero()
		}
	case reflect.Map:
		for _, k := range v.MapKeys() {
			inner := reflect.New(v.Type().Elem()).Elem()
			inner.Set(v.MapIndex(k))
			wreck(inner)
			v.SetMapIndex(k, reflect.Value{})
		}
	case reflect.Pointer:
		if !v.IsNil() {
			wreck(v.Elem())
			v.Elem().SetZero()
		}
	case reflect.Interface:
		if !v.IsNil() {
			inner := reflect.New(v.Elem().Type()).Elem()
			inner.Set(v.Elem())
			wreck(inner)
			v.Set(inner)
		}
	case reflect.Struct:
		for i := range v.NumField() {
			if v.Field(i).CanSet() {
				wreck(v.Field(i))
			}
		}
	}
}

var stamp = time.Date(2026, 5, 1, 9, 0, 0, 0, time.UTC)

func populated(t *testing.T) *flowtest.Fake {
	t.Helper()
	at := stamp
	f := &flowtest.Fake{Now: func() time.Time { return at }}
	obj := flow.ObjectRef{Kind: flow.ObjectUnit, Project: project, ID: string(unitA)}
	other := unitB
	dep := &flow.DependencyRef{Project: project, Waiting: unitA, Counterpart: unitB}
	wait := flow.WaitRecord{Counterpart: string(unitB), Since: at, Dependency: dep}
	f.SetItems([]flow.ItemView{{
		Object: obj, UnitState: flow.UnitImplementing,
		Holds:  []flow.HoldView{{At: at, Counterpart: &other}},
		Waits:  []flow.WaitRecord{wait},
		Behind: []ids.ItemID{unitB}, NextLook: &at, Advancing: &flow.ActionRef{},
	}})
	f.SetActions([]flow.ActionRecord{{Key: key("a0"), Project: project, Object: obj, FirstFailureAt: &at, DoneAt: &at}})
	f.SetStalls([]flow.StallRecord{{
		ID: "s", Project: project, Object: obj, Affected: []flow.ObjectRef{obj},
		Deferred: &flow.DeferredInput{Input: "x", RetryAt: at},
	}})
	f.SetProjects([]flow.ProjectView{{
		Project: project, Policy: flow.Policy{BuildCredentials: []string{"token"}},
		Pauses:        []flow.Period{{Start: at, End: &at}},
		DispatchStops: []flow.DispatchStopView{{Since: at, End: &at, RetryAt: &at}},
		Unmeetable:    []flow.UnmeetableView{{Ref: *dep, Since: at}},
	}})
	f.SetPositions(flow.Positions{
		Projects:  map[ids.ProjectID]map[flow.InputSource]uint64{project: {flow.InputSource("ledger"): 3}},
		Assistant: 1,
	})
	f.SetQueues(project, flow.QueueView{
		Architect:  []flow.QueueEntry{{Project: project, Units: []ids.ItemID{unitA}, HeldBack: &flow.HeldBack{}, Dependency: dep}},
		Mailbox:    []flow.MailboxEntry{{Project: project, Units: []ids.ItemID{unitA}}},
		Deliveries: []flow.PendingDelivery{{}},
		Dispatcher: []flow.DispatcherEntry{{Project: project, Batches: []string{"b"}}},
		Batches:    []flow.PlanBatch{{Project: project, Units: []flow.BatchUnit{{Unit: unitA}}, Failed: []ids.ItemID{unitB}}},
	})
	f.SetSessionWaits([]flow.SessionWait{{Session: sessionID, Owner: obj, Waits: []flow.WaitRecord{wait}}})
	f.SetRequirements([]flow.RequirementView{{Project: project, Tasks: []ids.ItemID{unitA}, WithdrawnAt: &at, EndedAt: &at}})
	f.SetReports([]flow.ReportView{{
		Project: project, Existing: []string{"x"}, Basis: []ids.DecisionID{"d"}, Conclusion: []byte(`{}`),
		UserAnswer: []byte(`""`), Tasks: []ids.ItemID{unitA}, Waits: []flow.WaitRecord{wait},
	}})
	f.SetGrants([]flow.GrantView{{
		Project: project, Terms: flow.GrantTerms{Until: &at, Credentials: []string{"token"}}, RevokedAt: &at,
	}})
	f.SetInstructions([]flow.InstructionView{{Project: project, Words: "w"}})
	f.SetTrainBlockers([]flow.TrainBlocker{{Unit: unitA, Project: project, Holds: []flow.HoldView{{At: at, Counterpart: &other}}}})
	f.SetIneffectiveCancels([]flow.IneffectiveCancel{{Unit: unitA, Project: project, Controls: []ids.IdempotencyKey{key("c")}}})
	grant := flow.GiveGrantDetail{Grant: "g", MissingCredentials: []string{"token"}}
	if err := f.SetReply(flow.ControlGiveGrant, flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: grant}); err != nil {
		t.Fatal(err)
	}
	mustCall(t, f, giveGrant("g1", at))
	f.ProposeStall(context.Background(), runA, flow.SituationAssistantInvalid)
	return f
}

func giveGrant(name string, until time.Time) flow.ControlRequest {
	terms := flow.GrantTerms{Scope: "publish", Until: &until, Credentials: []string{"token"}}
	return flow.ControlRequest{ID: key(name), Conversation: convID, Control: flow.GiveGrant{Project: project, Terms: terms}}
}

// A result of the Fake is a copy: a caller that changes it, at any depth,
// changes nothing the Fake holds.
func TestFakeResultsAreCopies(t *testing.T) {
	ctx := context.Background()
	reads := map[string]func(f *flowtest.Fake) any{
		"Calls":          func(f *flowtest.Fake) any { return f.Calls() },
		"ActiveStalls":   func(f *flowtest.Fake) any { return f.ActiveStalls() },
		"Call":           func(f *flowtest.Fake) any { r, _ := f.Call(ctx, giveGrant("g1", stamp)); return r },
		"Control":        func(f *flowtest.Fake) any { v, _ := f.Control(ctx, nil, key("g1")); return v },
		"ControlRecords": func(f *flowtest.Fake) any { v, _ := f.ControlRecords(ctx, nil, 0, 10); return v },
		"Items":          func(f *flowtest.Fake) any { v, _ := f.Items(ctx, nil, flow.ItemQuery{}); return v },
		"Actions":        func(f *flowtest.Fake) any { v, _ := f.Actions(ctx, nil, flow.ActionQuery{Limit: 5}); return v },
		"Stalls":         func(f *flowtest.Fake) any { v, _ := f.Stalls(ctx, nil, flow.StallQuery{}); return v },
		"Projects":       func(f *flowtest.Fake) any { v, _ := f.Projects(ctx, nil, ""); return v },
		"Positions":      func(f *flowtest.Fake) any { v, _ := f.Positions(ctx, nil); return v },
		"Queues":         func(f *flowtest.Fake) any { v, _ := f.Queues(ctx, nil, ""); return v },
		"QueuesOne":      func(f *flowtest.Fake) any { v, _ := f.Queues(ctx, nil, project); return v },
		"SessionWaits":   func(f *flowtest.Fake) any { v, _ := f.SessionWaits(ctx, nil, ""); return v },
		"Requirements": func(f *flowtest.Fake) any {
			v, _ := f.Requirements(ctx, nil, flow.RequirementQuery{Limit: 5})
			return v
		},
		"Reports":      func(f *flowtest.Fake) any { v, _ := f.Reports(ctx, nil, flow.ReportQuery{Limit: 5}); return v },
		"Grants":       func(f *flowtest.Fake) any { v, _ := f.Grants(ctx, nil, flow.GrantQuery{Limit: 5}); return v },
		"Instructions": func(f *flowtest.Fake) any { v, _ := f.Instructions(ctx, nil, ""); return v },
		"TrainBlockers": func(f *flowtest.Fake) any {
			v, _ := f.TrainBlockers(ctx, nil, "")
			return v
		},
		"IneffectiveCancels": func(f *flowtest.Fake) any {
			v, _ := f.IneffectiveCancels(ctx, nil, "")
			return v
		},
	}
	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			f, pristine := populated(t), populated(t)
			got := reflect.New(reflect.TypeOf(read(f))).Elem()
			got.Set(reflect.ValueOf(read(f)))
			read(pristine)
			read(pristine)
			wreck(got)
			if after, want := read(f), read(pristine); !reflect.DeepEqual(after, want) {
				t.Errorf("after the caller changed a result, a read gives\n%+v\nwant\n%+v", after, want)
			}
		})
	}
}

// The record Result returns is a copy as well.
func TestFakeResultIsACopy(t *testing.T) {
	ctx := context.Background()
	f, pristine := populated(t), populated(t)
	reply := func() flow.ControlReply {
		return flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.GiveGrantDetail{Grant: "g", MissingCredentials: []string{"a"}}}
	}
	got, err := f.Result(key("g1"), reply())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pristine.Result(key("g1"), reply()); err != nil {
		t.Fatal(err)
	}
	r := reflect.ValueOf(&got).Elem()
	wreck(r)
	after, _ := f.ControlRecords(ctx, nil, 0, 10)
	want, _ := pristine.ControlRecords(ctx, nil, 0, 10)
	if !reflect.DeepEqual(after, want) {
		t.Errorf("after the caller changed the record Result returned, the stream reads\n%+v\nwant\n%+v", after, want)
	}
}
