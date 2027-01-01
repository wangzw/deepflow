package assembly

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/agenttest"
	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

// errAgent is a failure of agent whose text must not reach intake's errors.
var errAgent = errors.New("agent: database is locked: open /home/u/secret/agent.db")

// wantMapped checks that err is intake's sentinel, with its text, and still
// reaches cause.
func wantMapped(t *testing.T, what string, err, sentinel, cause error) {
	t.Helper()
	wantFailure(t, what, err, cause, sentinel.Error())
	if !errors.Is(err, sentinel) {
		t.Errorf("%s: %v does not match %v", what, err, sentinel)
	}
}

// lastCall checks the last call f received through agent's interfaces.
func lastCall(t *testing.T, f *agenttest.Fake, method string, args ...any) {
	t.Helper()
	calls := f.Calls()
	if len(calls) == 0 {
		t.Fatalf("no call; want %s", method)
	}
	if c := calls[len(calls)-1]; c.Method != method || !reflect.DeepEqual(c.Args, args) {
		t.Errorf("last call %s %+v; want %s %+v", c.Method, c.Args, method, args)
	}
}

// engineerRun starts an engineer session, which assistant views refuse.
func engineerRun(t *testing.T, f *agenttest.Fake) agent.Started {
	t.Helper()
	s, err := f.Start(context.Background(), agent.StartRequest{
		Key: "engineer", Kind: agent.KindEngineer, Message: "work", AllowedKinds: []string{"engineer.result"},
		Owner: agent.Owner{Project: ids.New[ids.ProjectID](), Item: ids.New[ids.ItemID]()},
	})
	must(t, err)
	return s
}

func assistantStart(key string) intake.AssistantStart {
	return intake.AssistantStart{Key: ids.IdempotencyKey(key), Conversation: ids.New[ids.ConversationID](), Message: "hello"}
}

type failingCallers struct {
	agent.Callers
	err error
}

func (c failingCallers) CallerOf(context.Context) (agent.Caller, error) { return agent.Caller{}, c.err }

// TestCallerSourceAdapter checks the caller copied from agent's, the
// conversation of assistants only, a run that ended and no caller as
// intake's ErrNoCaller, and a failure that hides agent's text.
func TestCallerSourceAdapter(t *testing.T) {
	ctx := context.Background()
	a := newCallerSource(agenttest.New())
	project, conv := ids.New[ids.ProjectID](), ids.New[ids.ConversationID]()
	caller := func(kind agent.SessionKind, p ids.ProjectID, live bool) agent.Caller {
		return agent.Caller{
			Tenant: "t1", Run: ids.New[ids.RunID](), Session: ids.New[ids.SessionID](), Kind: kind,
			Owner: agent.Owner{Project: p, Item: "item", Conversation: conv}, Live: live,
		}
	}
	for _, c := range []agent.Caller{
		caller(agent.KindAssistant, project, true), caller(agent.KindAssistant, "", true), caller(agent.KindEngineer, project, true),
	} {
		want := intake.Caller{Run: c.Run, Session: c.Session, Kind: intake.SessionKind(c.Kind), Project: c.Owner.Project, Tenant: "t1"}
		if c.Kind == agent.KindAssistant {
			want.Kind, want.Conversation = intake.SessionKindAssistant, conv
		}
		if got, err := a.CallerOf(agenttest.WithCaller(ctx, c)); err != nil || got != want {
			t.Errorf("CallerOf(%s) = %+v, %v; want %+v", c.Kind, got, err, want)
		}
	}
	if _, err := a.CallerOf(agenttest.WithCaller(ctx, caller(agent.KindAssistant, project, false))); !errors.Is(err, intake.ErrNoCaller) {
		t.Errorf("CallerOf(ended run) = %v; want intake.ErrNoCaller", err)
	}
	_, err := a.CallerOf(ctx)
	wantMapped(t, "CallerOf(no caller)", err, intake.ErrNoCaller, agent.ErrNoCaller)
	_, err = newCallerSource(failingCallers{err: errAgent}).CallerOf(ctx)
	wantFailure(t, "CallerOf(failure)", err, errAgent, "intake: agent: identify caller")
	if errors.Is(err, intake.ErrNoCaller) {
		t.Error("a failure reads as no caller")
	}
}

// TestAssistantRunsStartResume checks the requests agent receives through
// its assistant view, the answers mapped back, and the mapping of agent's
// refusals of a resume.
func TestAssistantRunsStartResume(t *testing.T) {
	ctx := context.Background()
	f := agenttest.New()
	a := newAssistantRuns(f.AssistantView(), f)
	project, conv := ids.New[ids.ProjectID](), ids.New[ids.ConversationID]()
	allowed := []string{string(kinds.KindAssistantReply)}

	f.ScriptUnknownStart("no answer from exec")
	started, err := a.Start(ctx, intake.AssistantStart{Key: "start-1", Conversation: conv, Project: project, Image: "img", Message: "hello"})
	must(t, err)
	lastCall(t, f, "Assistant.Start", agent.StartRequest{
		Key: "start-1", Kind: agent.KindAssistant, Owner: agent.Owner{Project: project, Conversation: conv},
		Image: "img", Message: "hello", AllowedKinds: allowed,
	})
	rec, err := f.Run(ctx, nil, started.Run)
	must(t, err)
	if want := (intake.AssistantStarted{Session: rec.Session, Run: rec.ID, Unknown: true, UnknownReason: "no answer from exec"}); started != want {
		t.Errorf("Start = %+v; want %+v", started, want)
	}

	must(t, f.FinishRun(started.Run, agent.Outcome{Kind: agent.OutcomeNoResult}, nil))
	resumed, err := a.Resume(ctx, intake.AssistantResume{Key: "resume-1", Session: started.Session, Message: "again"})
	must(t, err)
	lastCall(t, f, "Assistant.Resume", agent.ResumeRequest{Key: "resume-1", Session: started.Session, Message: "again", AllowedKinds: allowed})
	if resumed.Session != started.Session || resumed.Run == "" || resumed.Run == started.Run || resumed.Unknown {
		t.Errorf("Resume = %+v; want a new run of session %s", resumed, started.Session)
	}

	resume := func(key string, session ids.SessionID) error {
		_, resumeErr := a.Resume(ctx, intake.AssistantResume{Key: ids.IdempotencyKey(key), Session: session, Message: "more"})
		return resumeErr
	}
	wantMapped(t, "resume a running session", resume("resume-2", started.Session), intake.ErrAgentSessionRunning, agent.ErrSessionRunning)
	must(t, f.FinishRun(resumed.Run, agent.Outcome{Kind: agent.OutcomeNoResult}, nil))
	must(t, f.EndAssistantSession(started.Session))
	wantMapped(t, "resume an ended session", resume("resume-3", started.Session), intake.ErrAgentSessionEnded, agent.ErrSessionEnded)
	wantMapped(t, "resume an unknown session", resume("resume-4", ids.New[ids.SessionID]()), intake.ErrAgentSessionEnded, agent.ErrUnknownSession)
	eng := engineerRun(t, f)
	must(t, f.FinishRun(eng.Run, agent.Outcome{Kind: agent.OutcomeNoResult}, nil))
	wantFailure(t, "resume another kind", resume("resume-5", eng.Session), agent.ErrKindNotAllowed, "intake: agent: resume session")
	_, err = a.Start(ctx, intake.AssistantStart{Key: "start-2", Conversation: conv, Message: " "})
	wantFailure(t, "start with a blank message", err, agent.ErrInvalidRequest, "intake: agent: start session")
}

// TestAssistantRunsKeyConflict checks that a key agent holds for another
// request is intake's typed conflict, naming the session and run agent
// reports as holding the key.
func TestAssistantRunsKeyConflict(t *testing.T) {
	ctx := context.Background()
	f := agenttest.New()
	a := newAssistantRuns(f.AssistantView(), f)
	start := assistantStart("key-1")
	first, err := a.Start(ctx, start)
	must(t, err)
	again, err := a.Start(ctx, start)
	if err != nil || again != first {
		t.Errorf("repeated Start = %+v, %v; want %+v", again, err, first)
	}
	_, err = a.Resume(ctx, intake.AssistantResume{Key: "key-1", Session: first.Session, Message: "again"})
	var conflict *intake.AgentKeyConflictError
	if !errors.Is(err, intake.ErrAgentKeyConflict) || !errors.As(err, &conflict) {
		t.Fatalf("Resume with a start's key = %v; want an *intake.AgentKeyConflictError", err)
	}
	if want := (intake.AgentKeyConflictError{Session: first.Session, Run: first.Run}); *conflict != want {
		t.Errorf("conflict = %+v; want %+v", *conflict, want)
	}
	wantFailure(t, "key conflict", err, agent.ErrKeyConflict, conflict.Error())
	if !strings.Contains(err.Error(), string(first.Run)) {
		t.Errorf("conflict text %q does not name run %s", err, first.Run)
	}
}

// TestAssistantRunsNotStarted checks every reason agent gives for a run that
// did not start, on start and on resume.
func TestAssistantRunsNotStarted(t *testing.T) {
	ctx := context.Background()
	f := agenttest.New()
	a := newAssistantRuns(f.AssistantView(), f)
	check := func(what string, err error, want intake.NotStartedReason) {
		t.Helper()
		var got *intake.AgentNotStartedError
		var cause *agent.NotStartedError
		if !errors.As(err, &got) || !errors.As(err, &cause) || !errors.Is(err, intake.ErrAgentNotStarted) {
			t.Errorf("%s: %v; want an *intake.AgentNotStartedError", what, err)
			return
		}
		if w := (intake.AgentNotStartedError{Session: cause.Session, Run: cause.Run, Reason: want}); *got != w || got.Run == "" {
			t.Errorf("%s: %+v; want %+v", what, *got, w)
		}
		wantFailure(t, what, err, cause, got.Error())
	}
	for i, tc := range []struct {
		reason agent.NotStartedReason
		want   intake.NotStartedReason
	}{
		{agent.NotStartedNoCapacity, intake.NotStartedNoCapacity},
		{agent.NotStartedBackendUnreachable, intake.NotStartedBackendUnreachable},
		{agent.NotStartedImageUnusable, intake.NotStartedImageUnusable},
		{agent.NotStartedSandboxUnavailable, intake.NotStartedSandboxUnavailable},
		{agent.NotStartedCredentialsMissing, intake.NotStartedOther},
		{"disk_full", intake.NotStartedOther},
	} {
		f.ScriptNotStarted(tc.reason, []string{"gh-login"}, "detail at /home/u/secret")
		_, err := a.Start(ctx, assistantStart(fmt.Sprintf("start-%d", i)))
		check(string(tc.reason), err, tc.want)
	}
	s, err := a.Start(ctx, assistantStart("start"))
	must(t, err)
	must(t, f.FinishRun(s.Run, agent.Outcome{Kind: agent.OutcomeNoResult}, nil))
	f.ScriptNotStarted(agent.NotStartedNoCapacity, nil, "")
	_, err = a.Resume(ctx, intake.AssistantResume{Key: "resume", Session: s.Session, Message: "again"})
	check("resume", err, intake.NotStartedNoCapacity)
}

// TestAssistantRunsSend checks the four deliveries and the mapping of agent's
// refusals of a message.
func TestAssistantRunsSend(t *testing.T) {
	ctx := context.Background()
	f := agenttest.New()
	a := newAssistantRuns(f.AssistantView(), f)
	s, err := a.Start(ctx, assistantStart("start"))
	must(t, err)
	send := func(msg string, want intake.MessageDelivery) {
		t.Helper()
		if got, sendErr := a.Send(ctx, s.Run, msg, "words"); sendErr != nil || got != want {
			t.Errorf("Send(%s) = %q, %v; want %q", msg, got, sendErr, want)
		}
	}
	send("m-1", intake.MessageWritten)
	lastCall(t, f, "Assistant.Send", s.Run, agent.MessageID("m-1"), "words")
	must(t, f.SetSendResult(agent.DeliveryUnknown))
	send("m-2", intake.MessageUnknown)
	must(t, f.SetSendResult(agent.DeliveryNotDelivered))
	send("m-3", intake.MessageNotDelivered)
	must(t, f.ConfirmMessage(s.Run, "m-1"))
	send("m-1", intake.MessageConfirmed)

	_, err = a.Send(ctx, ids.New[ids.RunID](), "m-4", "words")
	wantMapped(t, "Send to an unknown run", err, intake.ErrAgentUnknownRun, agent.ErrUnknownRun)
	_, err = a.Send(ctx, s.Run, "m-5", " ")
	wantFailure(t, "Send blank text", err, agent.ErrInvalidRequest, "intake: agent: send message")
	_, err = a.Send(ctx, engineerRun(t, f).Run, "m-6", "words")
	wantFailure(t, "Send to another kind", err, agent.ErrKindNotAllowed, "intake: agent: send message")
}

// listedChanges answers RunChanges with changes or err and records what it
// was asked.
type listedChanges struct {
	agent.RecordReads
	changes []agent.RunChange
	err     error
	tx      *gorm.DB
	args    []any
}

func (l *listedChanges) RunChanges(_ context.Context, tx *gorm.DB, stream agent.ChangeStream, after uint64, limit int) ([]agent.RunChange, error) {
	l.tx, l.args = tx, []any{stream, after, limit}
	return l.changes, l.err
}

// TestAssistantRunsChanges checks every change kind and outcome kind, Replies
// nil without a result and non-nil but empty with a result of no reply, and
// agent's change sequence as the Waiter.
func TestAssistantRunsChanges(t *testing.T) {
	ctx := context.Background()
	at := time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)
	run, session := ids.New[ids.RunID](), ids.New[ids.SessionID]()
	var changes []agent.RunChange
	var want []intake.AssistantChange
	add := func(c agent.RunChange, w intake.AssistantChange) {
		c.Stream, c.Seq, c.At = agent.AssistantStream, uint64(len(changes)+1), at
		w.Seq, w.At = c.Seq, at
		changes, want = append(changes, c), append(want, w)
	}
	outcome := func(o agent.Outcome, w intake.AssistantOutcome) {
		add(agent.RunChange{Kind: agent.ChangeOutcome, Run: run, Session: session, Outcome: &o},
			intake.AssistantChange{Kind: intake.ChangeRunOutcome, Run: run, Session: session, Outcome: &w})
	}
	add(agent.RunChange{Kind: agent.ChangeMessageConfirmed, Run: run, Session: session, Message: "first", Purpose: agent.PurposeFirstInput},
		intake.AssistantChange{Kind: intake.ChangeMessageConfirmed, Run: run, Session: session, Message: "first", FirstInput: true})
	add(agent.RunChange{Kind: agent.ChangeMessageConfirmed, Run: run, Session: session, Message: "m-1", Purpose: agent.PurposeUser},
		intake.AssistantChange{Kind: intake.ChangeMessageConfirmed, Run: run, Session: session, Message: "m-1"})
	add(agent.RunChange{Kind: agent.ChangeQuestionAsked, Run: run, Session: session, Question: "q-1"},
		intake.AssistantChange{Kind: intake.ChangeOther})
	add(agent.RunChange{Kind: agent.ChangeSessionEnded, Session: session},
		intake.AssistantChange{Kind: intake.ChangeSessionEnded, Session: session})
	for k, w := range map[agent.OutcomeKind]intake.RunOutcome{
		agent.OutcomeValidResult: intake.OutcomeValidResult, agent.OutcomeStopped: intake.OutcomeStopped,
		agent.OutcomeLost: intake.OutcomeLost, agent.OutcomeLoginExpired: intake.OutcomeLoginExpired,
		agent.OutcomeRateLimited: intake.OutcomeRateLimited, agent.OutcomeServerError: intake.OutcomeServerError,
		agent.OutcomeNoResult: intake.OutcomeNoResult, agent.OutcomeInvalidResult: intake.OutcomeInvalidResult,
		"exploded": "exploded",
	} {
		outcome(agent.Outcome{Kind: k}, intake.AssistantOutcome{Kind: w})
	}
	outcome(agent.Outcome{Kind: agent.OutcomeValidResult, Result: &agent.Result{Kind: string(kinds.KindAssistantReply)}},
		intake.AssistantOutcome{Kind: intake.OutcomeValidResult, Replies: []intake.AssistantReply{}})
	outcome(agent.Outcome{Kind: agent.OutcomeStopped, Result: &agent.Result{Replies: []agent.Reply{{To: "m-1", Text: "done"}, {Text: "also"}}}},
		intake.AssistantOutcome{Kind: intake.OutcomeStopped, Replies: []intake.AssistantReply{{To: "m-1", Text: "done"}, {Text: "also"}}})
	outcome(agent.Outcome{
		Kind: agent.OutcomeLost, Problems: []string{"no transcript"}, NeverConfirmedStarted: true, SessionNotBegun: true,
		UnconfirmedMessages: []agent.MessageID{"m-2", "m-3"},
	}, intake.AssistantOutcome{
		Kind: intake.OutcomeLost, Problems: []string{"no transcript"}, NeverConfirmedStarted: true, SessionNotBegun: true,
		Unconfirmed: []string{"m-2", "m-3"},
	})

	l := &listedChanges{RecordReads: agenttest.New(), changes: changes}
	a := newAssistantRuns(agenttest.New().AssistantView(), l)
	tx := &gorm.DB{}
	got, err := a.Changes(ctx, tx, 7, 50)
	must(t, err)
	// DeepEqual tells a nil Replies from an empty one.
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Changes =\n%+v\nwant\n%+v", got, want)
	}
	if l.tx != tx || !reflect.DeepEqual(l.args, []any{agent.AssistantStream, uint64(7), 50}) {
		t.Errorf("RunChanges got tx %p and %v; want tx %p and [assistant 7 50]", l.tx, l.args, tx)
	}
	l.err = errAgent
	_, err = a.Changes(ctx, tx, 7, 50)
	wantFailure(t, "Changes", err, errAgent, "intake: agent: read run changes")

	f := agenttest.New()
	a = newAssistantRuns(f.AssistantView(), f)
	s, err := a.Start(ctx, assistantStart("start"))
	must(t, err)
	must(t, f.ConfirmMessage(s.Run, agenttest.FirstInput))
	got, err = a.Changes(ctx, nil, 0, 10)
	if err != nil || len(got) != 1 || got[0].Kind != intake.ChangeMessageConfirmed || !got[0].FirstInput || got[0].Run != s.Run {
		t.Errorf("Changes over agent's stream = %+v, %v; want the first input of run %s confirmed", got, err, s.Run)
	}
	if seq, err := a.WaitChange(ctx, 0); err != nil || seq != f.ChangeSeq() || a.ChangeSeq() != seq {
		t.Errorf("WaitChange = %d, %v; want agent's sequence %d", seq, err, f.ChangeSeq())
	}
}

// TestLiveOutputsAdapter checks the live items mapped field by field, a run
// with no live output as ErrLiveOutputGone, a cancelled wait as ctx's error
// and a failure that hides agent's text.
func TestLiveOutputsAdapter(t *testing.T) {
	ctx := context.Background()
	f := agenttest.New()
	a := newLiveOutputs(f)
	runs := newAssistantRuns(f.AssistantView(), f)
	s, err := runs.Start(ctx, assistantStart("live-1"))
	must(t, err)
	input := json.RawMessage(`{"run":"r"}`)
	must(t, f.AppendLiveItems(s.Run,
		agent.LiveItem{Kind: agent.LiveText, Text: "Hel"},
		agent.LiveItem{Kind: agent.LiveToolCall, Server: "deepflow", Tool: "query_output", Input: input}))
	text := intake.LiveItem{Kind: intake.LiveItemText, Text: "Hel"}
	call := intake.LiveItem{Kind: intake.LiveItemToolCall, Server: "deepflow", Tool: "query_output", Input: input}
	check := func(from int64, wait bool, want intake.LiveBatch) {
		t.Helper()
		if got, liveErr := a.LiveOutput(ctx, s.Run, from, wait); liveErr != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("LiveOutput(%d) = %+v, %v; want %+v", from, got, liveErr, want)
		}
	}
	check(0, false, intake.LiveBatch{Items: []intake.LiveItem{text, call}, Next: 2})
	check(1, false, intake.LiveBatch{Items: []intake.LiveItem{call}, Next: 2})
	must(t, f.FinishRun(s.Run, agent.Outcome{Kind: agent.OutcomeNoResult}, nil))
	check(2, true, intake.LiveBatch{Next: 2, Ended: true})

	_, err = a.LiveOutput(ctx, ids.New[ids.RunID](), 0, false)
	wantMapped(t, "unknown run", err, intake.ErrLiveOutputGone, agent.ErrUnknownRun)
	_, err = a.LiveOutput(ctx, engineerRun(t, f).Run, 0, false)
	wantMapped(t, "another kind", err, intake.ErrLiveOutputGone, agent.ErrKindNotAllowed)
	waiting, err := runs.Start(ctx, assistantStart("live-2"))
	must(t, err)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = a.LiveOutput(cancelled, waiting.Run, 0, true)
	wantFailure(t, "cancelled wait", err, context.Canceled, context.Canceled.Error())
	_, err = a.LiveOutput(ctx, waiting.Run, -1, false)
	wantFailure(t, "negative position", err, agent.ErrInvalidRequest, "intake: agent: read live output")
}

type failingOutput struct {
	agent.Reads
	out agent.Output
	err error
}

func (o failingOutput) RunOutput(context.Context, ids.RunID, agent.OutputStream, int64, int) (agent.Output, error) {
	return o.out, o.err
}

// TestRunOutputsAdapter checks both streams, gaps, the end, and the mapping
// of agent's errors.
func TestRunOutputsAdapter(t *testing.T) {
	ctx := context.Background()
	f := agenttest.New()
	a := newQueryRunOutputs(f)
	s := engineerRun(t, f)
	must(t, f.SetRawOutput(s.Run, agent.OutputStdout, []byte("hello world")))
	must(t, f.SetRawOutput(s.Run, agent.OutputStderr, []byte("oops")))
	check := func(r intake.QueryRunOutputs, stream intake.QueryStream, from int64, limit int, want intake.QueryOutputChunk) {
		t.Helper()
		if got, err := r.ReadRun(ctx, s.Run, stream, from, limit); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("ReadRun(%s, %d, %d) = %+v, %v; want %+v", stream, from, limit, got, err, want)
		}
	}
	check(a, intake.QueryStdout, 0, 5, chunkOf(5, false, data(0, "hello")))
	check(a, intake.QueryStderr, 0, 100, chunkOf(4, false, data(0, "oops")))
	lastCall(t, f, "RunOutput", s.Run, agent.OutputStderr, int64(0), 100)
	must(t, f.FinishRun(s.Run, agent.Outcome{Kind: agent.OutcomeNoResult}, nil))
	check(a, intake.QueryStdout, 5, 100, chunkOf(11, true, data(5, " world")))
	check(a, intake.QueryStdout, 11, 100, chunkOf(11, true))
	gapped := failingOutput{out: agent.Output{Next: 9, Items: []agent.OutputItem{
		{Offset: 0, Data: []byte("ab")}, {Offset: 2, Gap: &agent.Gap{From: 2, To: 7}}, {Offset: 7, Data: []byte("cd")},
	}}}
	check(newQueryRunOutputs(gapped), intake.QueryStdout, 0, 100,
		chunkOf(9, false, data(0, "ab"), intake.QueryOutputItem{Offset: 2, Gap: &intake.QueryGap{From: 2, To: 7}}, data(7, "cd")))

	_, err := a.ReadRun(ctx, ids.New[ids.RunID](), intake.QueryStdout, 0, 100)
	wantMapped(t, "unknown run", err, intake.ErrQueryNoSuchTarget, agent.ErrUnknownRun)
	_, err = a.ReadRun(ctx, s.Run, intake.QueryStdout, -1, 100)
	wantMapped(t, "negative offset", err, intake.ErrQueryBadOffset, agent.ErrInvalidRequest)
	_, err = newQueryRunOutputs(failingOutput{err: errAgent}).ReadRun(ctx, s.Run, intake.QueryStdout, 0, 100)
	wantFailure(t, "failure", err, errAgent, "intake: agent: read run output")
}
