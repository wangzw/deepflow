package assembly

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/log"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/agenttest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/flowtest"
	"github.com/wangzw/deepflow/internal/intake"
)

// errFlow is a failure of flow whose text must not reach intake's errors.
var errFlow = errors.New("flow: database is locked: open /home/u/secret/flow.db")

var flowNow = time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)

// replying answers every Call flow accepts with reply, valid or not.
type replying struct {
	*flowtest.Fake
	reply flow.ControlReply
}

func (r replying) Call(ctx context.Context, req flow.ControlRequest) (flow.ControlReply, error) {
	if _, err := r.Fake.Call(ctx, req); err != nil {
		return flow.ControlReply{}, err
	}
	return r.reply, nil
}

type failingRuns struct {
	agent.RecordReads
	err error
}

func (f failingRuns) Runs(context.Context, *gorm.DB, agent.RunQuery) ([]agent.RunRecord, error) {
	return nil, f.err
}

// lastFlowCall returns the last call f received.
func lastFlowCall(t *testing.T, f *flowtest.Fake) flowtest.Call {
	t.Helper()
	calls := f.Calls()
	if len(calls) == 0 {
		t.Fatal("flow received no call")
	}
	return calls[len(calls)-1]
}

func wantStall(t *testing.T, f *flowtest.Fake, method string, run ids.RunID) {
	t.Helper()
	if c := lastFlowCall(t, f); c.Method != method || c.Run != run || c.Situation != flow.SituationAssistantInvalid {
		t.Errorf("last call %s %s %s; want %s %s %s", c.Method, c.Run, c.Situation, method, run, flow.SituationAssistantInvalid)
	}
}

// TestAssistantFlowAdapter checks the policy, the stall calls for a run and
// the discard: the request flow receives, nil for every reply flow may give,
// the not-applied one logged with its reason, and failures hiding flow's
// text.
func TestAssistantFlowAdapter(t *testing.T) {
	var logs bytes.Buffer
	ctx := log.WithLogger(context.Background(), slog.New(slog.NewJSONHandler(&logs, nil)))
	f := &flowtest.Fake{}
	a := newAssistantFlow(f, agenttest.New())
	project := ids.New[ids.ProjectID]()

	f.SetAssistantPolicy(project, flow.AssistantPolicy{Limit: 3, Image: "img"})
	if p, err := a.AssistantPolicy(ctx, &gorm.DB{}, project); err != nil || p != (intake.AssistantPolicy{Limit: 3, Image: "img"}) {
		t.Errorf("AssistantPolicy = %+v, %v; want limit 3, image img", p, err)
	}
	if c := lastFlowCall(t, f); c.Method != "AssistantPolicy" || c.TxNil || c.Project != project {
		t.Errorf("last call %+v; want AssistantPolicy of %s in the caller's transaction", c, project)
	}
	_, err := a.AssistantPolicy(ctx, nil, ids.New[ids.ProjectID]())
	wantFailure(t, "AssistantPolicy(unknown project)", err, flow.ErrUnknownProject, "intake: flow: read assistant policy")

	run, session, conv := ids.New[ids.RunID](), ids.New[ids.SessionID](), ids.New[ids.ConversationID]()
	stuck := intake.StuckAssistant{Run: run, Session: session, Conversation: conv}
	got, err := a.ProposeStuck(ctx, stuck)
	if err != nil || got != run {
		t.Errorf("ProposeStuck = %q, %v; want %s", got, err, run)
	}
	wantStall(t, f, "ProposeStall", run)
	if got := f.ActiveStalls(); len(got) != 1 || got[0].Object != string(run) {
		t.Errorf("stalls = %+v; want the one of %s", got, run)
	}
	must(t, a.ClearStuck(ctx, stuck))
	wantStall(t, f, "ClearStall", run)
	f.FailMethod("ProposeStall", errFlow)
	got, err = a.ProposeStuck(ctx, stuck)
	wantFailure(t, "ProposeStuck(failure)", err, errFlow, "intake: flow: propose stall")
	if got != "" {
		t.Errorf("ProposeStuck(failure) run = %q; want none", got)
	}
	f.FailMethod("ClearStall", errFlow)
	wantFailure(t, "ClearStuck(failure)", a.ClearStuck(ctx, stuck), errFlow, "intake: flow: clear stall")

	d := newDiscardFlow(f)
	for _, tc := range []struct {
		key   ids.IdempotencyKey
		reply flow.ControlReply
	}{
		{"discard-applied", flow.ControlReply{Outcome: flow.OutcomeApplied}},
		{"discard-pending", flow.ControlReply{Outcome: flow.OutcomePending}},
		{"discard-refused", flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "the session belongs to no conversation"}},
	} {
		must(t, f.SetReply(flow.ControlDiscardConversation, tc.reply))
		if err = d.DiscardConversation(ctx, conv, session, tc.key); err != nil {
			t.Errorf("DiscardConversation(%s) = %v; want nil", tc.reply.Outcome, err)
		}
		want := flow.ControlRequest{ID: tc.key, Control: flow.DiscardConversation{Conversation: conv, Session: session}}
		if c := lastFlowCall(t, f); c.Method != "Call" || !reflect.DeepEqual(c.Request, want) {
			t.Errorf("last call %s %+v; want Call %+v", c.Method, c.Request, want)
		}
	}
	var rec map[string]any
	if lines := strings.Split(strings.TrimSpace(logs.String()), "\n"); len(lines) != 1 || json.Unmarshal([]byte(lines[0]), &rec) != nil ||
		rec["level"] != "INFO" || rec["conversation"] != string(conv) || rec["reason"] != "the session belongs to no conversation" {
		t.Errorf("log = %q; want one INFO record with the conversation and flow's reason", logs.String())
	}

	invalid := replying{Fake: f, reply: flow.ControlReply{Outcome: flow.OutcomeNotApplied}}
	err = newDiscardFlow(invalid).DiscardConversation(ctx, conv, session, "discard-invalid")
	wantFailure(t, "DiscardConversation(invalid reply)", err, flow.ErrInvalidRequest, "intake: flow: check control reply")
	f.SetError(flow.ControlDiscardConversation, errFlow)
	err = d.DiscardConversation(ctx, conv, session, "discard-failed")
	wantFailure(t, "DiscardConversation(failure)", err, errFlow, "intake: flow: call control")
}

// TestStuckWithoutRunUsesAgentsLatestRun checks that a stuck report naming
// no run is made and withdrawn with the session's latest run in agent, and
// that a session agent has no run of fails naming it without calling flow.
func TestStuckWithoutRunUsesAgentsLatestRun(t *testing.T) {
	ctx := context.Background()
	ag, f := agenttest.New(), &flowtest.Fake{}
	a := newAssistantFlow(f, ag)
	view, conv := ag.AssistantView(), ids.New[ids.ConversationID]()
	first, err := view.Start(ctx, agent.StartRequest{
		Key: "start-1", Kind: agent.KindAssistant, Owner: agent.Owner{Conversation: conv}, Message: "hello", AllowedKinds: assistantKinds(),
	})
	must(t, err)
	must(t, ag.FinishRun(first.Run, agent.Outcome{Kind: agent.OutcomeNoResult}, nil))
	second, err := view.Resume(ctx, agent.ResumeRequest{Key: "resume-1", Session: first.Session, Message: "again", AllowedKinds: assistantKinds()})
	must(t, err)
	must(t, ag.FinishRun(second.Run, agent.Outcome{Kind: agent.OutcomeNoResult}, nil))
	_, err = view.Start(ctx, agent.StartRequest{
		Key: "start-2", Kind: agent.KindAssistant, Owner: agent.Owner{Conversation: ids.New[ids.ConversationID]()}, Message: "hi", AllowedKinds: assistantKinds(),
	})
	must(t, err)

	stuck := intake.StuckAssistant{Session: first.Session, Conversation: conv}
	got, err := a.ProposeStuck(ctx, stuck)
	if err != nil || got != second.Run {
		t.Errorf("ProposeStuck = %q, %v; want %s", got, err, second.Run)
	}
	wantStall(t, f, "ProposeStall", second.Run)
	lastCall(t, ag, "Runs", agent.RunQuery{Sessions: []ids.SessionID{first.Session}, Running: true, Ended: true})
	must(t, a.ClearStuck(ctx, stuck))
	wantStall(t, f, "ClearStall", second.Run)

	flowCalls, agentCalls := len(f.Calls()), len(ag.Calls())
	unknown := ids.New[ids.SessionID]()
	propose := func(ctx context.Context, s intake.StuckAssistant) error {
		run, proposeErr := a.ProposeStuck(ctx, s)
		if run != "" {
			t.Errorf("ProposeStuck(session %q without runs) run = %q; want none", s.Session, run)
		}
		return proposeErr
	}
	for _, s := range []intake.StuckAssistant{{Session: unknown, Conversation: conv}, {Conversation: conv}} {
		for name, op := range map[string]func(context.Context, intake.StuckAssistant) error{"ProposeStuck": propose, "ClearStuck": a.ClearStuck} {
			if err = op(ctx, s); err == nil || !strings.Contains(err.Error(), `"`+string(s.Session)+`"`) {
				t.Errorf("%s(session %q without runs) = %v; want an error naming the session", name, s.Session, err)
			}
		}
	}
	if len(f.Calls()) != flowCalls {
		t.Errorf("flow calls = %+v; want none after %d", f.Calls(), flowCalls)
	}
	if n := len(ag.Calls()); n != agentCalls+2 {
		t.Errorf("agent calls = %d; want %d: none for a report naming no session", n, agentCalls+2)
	}
	_, err = newAssistantFlow(f, failingRuns{RecordReads: ag, err: errAgent}).ProposeStuck(ctx, stuck)
	wantFailure(t, "ProposeStuck(agent failure)", err, errAgent, "intake: agent: read runs")
}

// TestTellFlowAdapter checks the request flow receives for a tell, the three
// outcomes, a refusal as an unknown session, an invalid reply and a failure,
// the replies mapped with their positions as text, and flow's Waiter.
func TestTellFlowAdapter(t *testing.T) {
	ctx := context.Background()
	f := &flowtest.Fake{Now: func() time.Time { return flowNow }}
	a := newTellFlow(f)
	conv, session := ids.New[ids.ConversationID](), ids.New[ids.SessionID]()
	tell := func(key string) intake.TellFlowRequest {
		return intake.TellFlowRequest{Key: ids.IdempotencyKey(string(conv) + ":" + key), Conversation: conv, Session: session, Text: "status?", Words: "ask it"}
	}
	for _, tc := range []struct {
		reply flow.ControlReply
		want  intake.TellFlowResult
	}{
		{flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.TellDetail{Outcome: flow.TellDelivered}}, intake.TellFlowResult{Outcome: intake.TellDelivered}},
		{flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.TellDetail{Outcome: flow.TellHandedToEngine}}, intake.TellFlowResult{Outcome: intake.TellHandedToEngine}},
		{
			flow.ControlReply{Outcome: flow.OutcomeApplied, Reason: "the unit landed", Detail: flow.TellDetail{Outcome: flow.TellEnded}},
			intake.TellFlowResult{Outcome: intake.TellEnded, Reason: "the unit landed"},
		},
	} {
		must(t, f.SetReply(flow.ControlTellSession, tc.reply))
		req := tell(string(tc.want.Outcome))
		if got, err := a.Tell(ctx, req); err != nil || got != tc.want {
			t.Errorf("Tell(%s) = %+v, %v; want %+v", tc.want.Outcome, got, err, tc.want)
		}
		want := flow.ControlRequest{ID: req.Key, Conversation: conv, Words: "ask it", Control: flow.TellSession{Session: session, Text: "status?"}}
		if c := lastFlowCall(t, f); c.Method != "Call" || !reflect.DeepEqual(c.Request, want) {
			t.Errorf("last call %s %+v; want Call %+v", c.Method, c.Request, want)
		}
	}
	must(t, f.SetReply(flow.ControlTellSession, flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "no such session"}))
	if _, err := a.Tell(ctx, tell("refused")); !errors.Is(err, intake.ErrTellUnknownSession) {
		t.Errorf("Tell(not applied) = %v; want intake.ErrTellUnknownSession", err)
	}
	_, err := newTellFlow(replying{Fake: f, reply: flow.ControlReply{Outcome: flow.OutcomeApplied}}).Tell(ctx, tell("invalid"))
	wantFailure(t, "Tell(invalid reply)", err, flow.ErrInvalidRequest, "intake: flow: check control reply")
	f.SetError(flow.ControlTellSession, errFlow)
	_, err = a.Tell(ctx, tell("failed"))
	wantFailure(t, "Tell(failure)", err, errFlow, "intake: flow: call control")

	unit := ids.New[ids.ItemID]()
	r1, err := f.AddReply(flow.Reply{
		Control: tell("delivered").Key, Session: session, Text: "on it", Words: "status?",
		Owner: flow.ObjectRef{Kind: flow.ObjectUnit, Project: ids.New[ids.ProjectID](), ID: string(unit)},
	})
	must(t, err)
	r2, err := f.AddReply(flow.Reply{Control: tell("ended").Key, Session: session, Text: "the unit landed", Words: "status?", ByEngine: true})
	must(t, err)
	want := []intake.TellReply{
		{ID: r1.ID, Key: tell("delivered").Key, Session: session, Item: unit, Text: "on it", Words: "status?", At: flowNow},
		{ID: r2.ID, Key: tell("ended").Key, Session: session, Text: "the unit landed", Words: "status?", At: flowNow},
	}
	for _, tc := range []struct {
		after string
		limit int
		want  intake.TellReplyPage
	}{
		{"", 10, intake.TellReplyPage{Replies: want, Next: "2"}},
		{"1", 1, intake.TellReplyPage{Replies: want[1:], Next: "2"}},
		{"2", 1, intake.TellReplyPage{Next: "2"}},
	} {
		got, readErr := a.Replies(ctx, &gorm.DB{}, tc.after, tc.limit)
		if readErr != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("Replies(%q, %d) = %+v, %v; want %+v", tc.after, tc.limit, got, readErr, tc.want)
		}
	}
	if c := lastFlowCall(t, f); c.Method != "Replies" || c.TxNil || c.After != 2 || c.Limit != 1 {
		t.Errorf("last call %+v; want Replies after 2 in the caller's transaction", c)
	}
	if _, err = a.Replies(ctx, nil, "x", 1); err == nil {
		t.Error("Replies(\"x\") returned no error")
	}
	_, err = a.Replies(ctx, nil, "9", 1)
	wantFailure(t, "Replies(beyond the tail)", err, flow.ErrInvalidPosition, "intake: flow: read replies")
	if a.ChangeSeq() != f.ChangeSeq() || f.ChangeSeq() == 0 {
		t.Errorf("ChangeSeq = %d; want flow's %d", a.ChangeSeq(), f.ChangeSeq())
	}
}

// controlStream fills f's control-record stream with, at positions 1 to 12:
// a tell recorded; three holds and a discard recorded; the tell's result;
// the first hold's result; the discard's result; the tell's second result;
// a pause recorded; the second hold's result; a second tell recorded. It
// returns the keys of the tell, the two holds with results and the pause.
func controlStream(t *testing.T, f *flowtest.Fake, conv ids.ConversationID, project ids.ProjectID) (tell, hold1, hold2, pause ids.IdempotencyKey) {
	t.Helper()
	ctx := context.Background()
	key := func(k string) ids.IdempotencyKey { return ids.IdempotencyKey(string(conv) + ":" + k) }
	call := func(k ids.IdempotencyKey, c flow.Control) {
		t.Helper()
		req := flow.ControlRequest{ID: k, Conversation: conv, Control: c}
		if c.Kind() == flow.ControlDiscardConversation {
			req.Conversation = ""
		}
		_, err := f.Call(ctx, req)
		must(t, err)
	}
	result := func(k ids.IdempotencyKey, r flow.ControlReply) {
		t.Helper()
		_, err := f.Result(k, r)
		must(t, err)
	}
	tell, hold1, hold2, pause = key("tell"), key("hold-1"), key("hold-2"), key("pause")
	must(t, f.SetReply(flow.ControlHoldItem, flow.ControlReply{Outcome: flow.OutcomePending}))
	must(t, f.SetReply(flow.ControlPauseProject, flow.ControlReply{Outcome: flow.OutcomePending}))
	call(tell, flow.TellSession{Session: ids.New[ids.SessionID](), Text: "status?"})
	call(hold1, flow.HoldItem{Item: ids.New[ids.ItemID]()})
	call(hold2, flow.HoldItem{Item: ids.New[ids.ItemID]()})
	call(key("hold-3"), flow.HoldItem{Item: ids.New[ids.ItemID]()})
	discard := ids.IdempotencyKey("discard-key")
	call(discard, flow.DiscardConversation{Conversation: conv, Session: ids.New[ids.SessionID]()})
	result(tell, flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.TellDetail{Outcome: flow.TellHandedToEngine}})
	result(hold1, flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "the item has ended"})
	result(discard, flow.ControlReply{Outcome: flow.OutcomeApplied})
	result(tell, flow.ControlReply{Outcome: flow.OutcomeApplied, Reason: "the session has ended", Detail: flow.TellDetail{Outcome: flow.TellEnded}})
	call(pause, flow.PauseProject{Project: project})
	result(hold2, flow.ControlReply{Outcome: flow.OutcomeApplied})
	call(key("tell-2"), flow.TellSession{Session: ids.New[ids.SessionID](), Text: "and now?"})
	return tell, hold1, hold2, pause
}

// TestTellResultsScanToLimitOrTail checks that a page of tell results reads
// past records it does not keep until it has limit results or reaches the
// tail, and that Next is the last record scanned.
func TestTellResultsScanToLimitOrTail(t *testing.T) {
	ctx := context.Background()
	f := &flowtest.Fake{Now: func() time.Time { return flowNow }}
	tell, _, _, _ := controlStream(t, f, ids.New[ids.ConversationID](), ids.New[ids.ProjectID]())
	a := newTellFlow(f)
	handed := intake.TellResultChange{Key: tell, Outcome: intake.TellHandedToEngine, At: flowNow}
	ended := intake.TellResultChange{Key: tell, Outcome: intake.TellEnded, Reason: "the session has ended", At: flowNow}
	for _, tc := range []struct {
		after string
		limit int
		want  intake.TellResultPage
	}{
		{"", 1, intake.TellResultPage{Changes: []intake.TellResultChange{handed}, Next: "6"}},
		{"6", 1, intake.TellResultPage{Changes: []intake.TellResultChange{ended}, Next: "9"}},
		{"9", 1, intake.TellResultPage{Next: "12"}},
		{"12", 1, intake.TellResultPage{Next: "12"}},
		{"", 5, intake.TellResultPage{Changes: []intake.TellResultChange{handed, ended}, Next: "12"}},
	} {
		if got, err := a.TellResults(ctx, &gorm.DB{}, tc.after, tc.limit); err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("TellResults(%q, %d) = %+v, %v; want %+v", tc.after, tc.limit, got, err, tc.want)
		}
	}
	for _, c := range f.Calls() {
		if c.Method == "ControlRecords" && c.TxNil {
			t.Errorf("call %+v; want the caller's transaction", c)
		}
	}
	if _, err := a.TellResults(ctx, nil, "-1", 1); err == nil {
		t.Error("TellResults(\"-1\") returned no error")
	}
	f.FailMethod("ControlRecords", errFlow)
	_, err := a.TellResults(ctx, nil, "", 1)
	wantFailure(t, "TellResults(failure)", err, errFlow, "intake: flow: read control records")
}

// TestControlResultFeedScan checks that the feed keeps the later results of
// controls other than tells and discards, scanning past the others until it
// has limit results or reaches the tail.
func TestControlResultFeedScan(t *testing.T) {
	ctx := context.Background()
	f := &flowtest.Fake{}
	_, hold1, hold2, _ := controlStream(t, f, ids.New[ids.ConversationID](), ids.New[ids.ProjectID]())
	a := newControlResultFeed(f)
	refused := intake.ControlFeedResult{Key: hold1, Outcome: intake.ControlNotApplied, Reason: "the item has ended"}
	applied := intake.ControlFeedResult{Key: hold2, Outcome: intake.ControlApplied}
	for _, tc := range []struct {
		after string
		limit int
		want  intake.ControlFeedPage
	}{
		{"", 1, intake.ControlFeedPage{Results: []intake.ControlFeedResult{refused}, Next: "7"}},
		{"7", 1, intake.ControlFeedPage{Results: []intake.ControlFeedResult{applied}, Next: "11"}},
		{"11", 1, intake.ControlFeedPage{Next: "12"}},
		{"12", 1, intake.ControlFeedPage{Next: "12"}},
		{"", 5, intake.ControlFeedPage{Results: []intake.ControlFeedResult{refused, applied}, Next: "12"}},
	} {
		if got, err := a.ControlResultsAfter(ctx, nil, tc.after, tc.limit); err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("ControlResultsAfter(%q, %d) = %+v, %v; want %+v", tc.after, tc.limit, got, err, tc.want)
		}
	}
	if _, err := a.ControlResultsAfter(ctx, nil, "seven", 1); err == nil {
		t.Error("ControlResultsAfter(\"seven\") returned no error")
	}
	_, err := a.ControlResultsAfter(ctx, nil, "13", 1)
	wantFailure(t, "ControlResultsAfter(beyond the tail)", err, flow.ErrInvalidPosition, "intake: flow: read control records")
	f.Bump()
	if a.ChangeSeq() != f.ChangeSeq() {
		t.Errorf("ChangeSeq = %d; want flow's %d", a.ChangeSeq(), f.ChangeSeq())
	}
}

// TestDigestControlsAdapter checks the tail, the range (after, upTo], the
// limit, tells and discards left out, and a change mapped field by field.
func TestDigestControlsAdapter(t *testing.T) {
	ctx := context.Background()
	f := &flowtest.Fake{}
	conv, project := ids.New[ids.ConversationID](), ids.New[ids.ProjectID]()
	_, _, _, pause := controlStream(t, f, conv, project)
	a := newDigestControls(f)
	if n, err := a.ControlTail(ctx, nil); err != nil || n != 12 {
		t.Errorf("ControlTail = %d, %v; want 12", n, err)
	}
	type at struct {
		pos  uint64
		kind intake.ControlChangeKind
	}
	for _, tc := range []struct {
		after, upTo uint64
		limit       int
		want        []at
	}{
		{0, 12, 10, []at{{2, intake.ControlRecorded}, {3, intake.ControlRecorded}, {4, intake.ControlRecorded}, {7, intake.ControlResulted}, {10, intake.ControlRecorded}, {11, intake.ControlResulted}}},
		{0, 12, 2, []at{{2, intake.ControlRecorded}, {3, intake.ControlRecorded}}},
		{4, 9, 10, []at{{7, intake.ControlResulted}}},
		{7, 9, 1, nil},
		{11, 11, 5, nil},
	} {
		got, err := a.ControlChanges(ctx, nil, tc.after, tc.upTo, tc.limit)
		var pos []at
		for _, c := range got {
			pos = append(pos, at{c.Pos, c.Kind})
		}
		if err != nil || !reflect.DeepEqual(pos, tc.want) {
			t.Errorf("ControlChanges(%d, %d, %d) = %+v, %v; want %+v", tc.after, tc.upTo, tc.limit, pos, err, tc.want)
		}
	}
	page, err := f.ControlRecords(ctx, nil, 9, 1)
	must(t, err)
	want := []intake.ControlChange{{
		Pos: 10, Kind: intake.ControlRecorded, Key: string(pause), Conversation: conv, Project: project,
		Control: string(flow.ControlPauseProject), Target: page.Records[0].Target, Outcome: intake.ControlPending,
	}}
	got, err := a.ControlChanges(ctx, &gorm.DB{}, 9, 10, 5)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("ControlChanges(9, 10) = %+v, %v; want %+v", got, err, want)
	}
	f.FailMethod("ControlTail", errFlow)
	_, err = a.ControlTail(ctx, nil)
	wantFailure(t, "ControlTail(failure)", err, errFlow, "intake: flow: read control tail")
	f.FailMethod("ControlRecords", errFlow)
	_, err = a.ControlChanges(ctx, nil, 0, 12, 5)
	wantFailure(t, "ControlChanges(failure)", err, errFlow, "intake: flow: read control records")
}

// TestFlowOverviewDispatch checks one entry per project, stopped with the
// open stops' reasons and earliest start, and ended stops left out.
func TestFlowOverviewDispatch(t *testing.T) {
	ctx := context.Background()
	t1 := flowNow
	t0, ended := t1.Add(-time.Hour), t1.Add(-time.Minute)
	p1, p2 := ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
	f := &flowtest.Fake{}
	f.SetProjects([]flow.ProjectView{
		{Project: p1, DispatchStops: []flow.DispatchStopView{
			{Reason: flow.DispatchStopUsageLimit, Since: t1.Add(time.Hour)},
			{Reason: flow.DispatchStopLoginExpired, Since: t0, End: &ended},
			{Reason: flow.DispatchStopSandboxBackend, Since: t1},
		}},
		{Project: p2, DispatchStops: []flow.DispatchStopView{{Reason: flow.DispatchStopPlatformToken, Since: t0, End: &ended}}},
	})
	a := newQueryFlowOverview(f)
	want := []intake.QueryDispatch{
		{Project: p1, Stopped: true, Reasons: []string{string(flow.DispatchStopUsageLimit), string(flow.DispatchStopSandboxBackend)}, Since: t1},
		{Project: p2},
	}
	if got, err := a.Dispatch(ctx, &gorm.DB{}, ""); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("Dispatch(every project) = %+v, %v; want %+v", got, err, want)
	}
	if c := lastFlowCall(t, f); c.Method != "Projects" || c.TxNil || c.Project != "" {
		t.Errorf("last call %+v; want Projects of every project in the caller's transaction", c)
	}
	if got, err := a.Dispatch(ctx, nil, p2); err != nil || !reflect.DeepEqual(got, want[1:]) {
		t.Errorf("Dispatch(%s) = %+v, %v; want %+v", p2, got, err, want[1:])
	}
	f.FailMethod("Projects", errFlow)
	_, err := a.Dispatch(ctx, nil, "")
	wantFailure(t, "Dispatch(failure)", err, errFlow, "intake: flow: read projects")
}
