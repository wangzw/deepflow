package agenttest

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

func engineerStart(key ids.IdempotencyKey, project ids.ProjectID) agent.StartRequest {
	return agent.StartRequest{
		Key:          key,
		Kind:         agent.KindEngineer,
		Owner:        agent.Owner{Project: project, Item: ids.New[ids.ItemID]()},
		Message:      "# Work",
		AllowedKinds: []string{"work_item_done"},
	}
}

func assistantStart(key ids.IdempotencyKey, project ids.ProjectID) agent.StartRequest {
	return agent.StartRequest{
		Key:          key,
		Kind:         agent.KindAssistant,
		Owner:        agent.Owner{Project: project, Conversation: ids.New[ids.ConversationID]()},
		Message:      "hello",
		AllowedKinds: []string{"reply"},
	}
}

func mustStart(t *testing.T, s agent.Sessions, req agent.StartRequest) agent.Started {
	t.Helper()
	st, err := s.Start(context.Background(), req)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	return st
}

func changes(t *testing.T, f *Fake, stream agent.ChangeStream) []agent.RunChange {
	t.Helper()
	cs, err := f.RunChanges(context.Background(), nil, stream, 0, 100)
	if err != nil {
		t.Fatalf("RunChanges(%s): %v", stream, err)
	}
	return cs
}

func kinds(cs []agent.RunChange) []agent.ChangeKind {
	var out []agent.ChangeKind
	for _, c := range cs {
		out = append(out, c.Kind)
	}
	return out
}

func TestFakeScriptedOutcome(t *testing.T) {
	ctx := context.Background()
	f := New()
	project := ids.New[ids.ProjectID]()

	bad := engineerStart("bad", project)
	bad.Message = " "
	if _, err := f.Start(ctx, bad); !errors.Is(err, agent.ErrInvalidRequest) {
		t.Fatalf("blank message: %v", err)
	}

	st := mustStart(t, f, engineerStart("k1", project))
	sess, err := f.Session(ctx, nil, st.Session)
	if err != nil || sess.State != agent.SessionRunning || len(sess.Runs) != 1 {
		t.Fatalf("session after start: %+v, %v", sess, err)
	}
	if _, err = f.Resume(ctx, agent.ResumeRequest{
		Key: "r1", Session: st.Session, Message: "again", AllowedKinds: []string{"x"},
	}); !errors.Is(err, agent.ErrSessionRunning) {
		t.Fatalf("resume of a running session: %v", err)
	}
	if err = f.End(ctx, st.Session); !errors.Is(err, agent.ErrSessionRunning) {
		t.Fatalf("end of a running session: %v", err)
	}

	usage := agent.Usage{Models: []agent.ModelUsage{{Model: "m", Tokens: agent.Tokens{Input: 3}}}}
	outcome := agent.Outcome{Kind: agent.OutcomeValidResult, Result: &agent.Result{Kind: "work_item_done"}}
	if err = f.FinishRun(st.Run, outcome, &usage); err != nil {
		t.Fatal(err)
	}
	if err = f.FinishRun(st.Run, outcome, nil); err == nil {
		t.Fatal("finishing a finished run succeeded")
	}
	run, err := f.Run(ctx, nil, st.Run)
	if err != nil || run.Outcome == nil || run.Outcome.Kind != agent.OutcomeValidResult ||
		run.Usage == nil || run.Usage.Source != agent.UsageSourceTotal || run.EndedAt.IsZero() {
		t.Fatalf("run after finish: %+v, %v", run, err)
	}
	sess, _ = f.Session(ctx, nil, st.Session)
	if sess.State != agent.SessionIdle {
		t.Fatalf("session state after finish: %s", sess.State)
	}
	if got := kinds(changes(t, f, agent.ProjectStream(project))); !slices.Equal(got, []agent.ChangeKind{agent.ChangeOutcome}) {
		t.Fatalf("changes: %v", got)
	}

	runs, err := f.Runs(ctx, nil, agent.RunQuery{Ended: true, Projects: []ids.ProjectID{project}})
	if err != nil || len(runs) != 1 {
		t.Fatalf("Runs: %v, %v", runs, err)
	}
	if _, err = f.Runs(ctx, nil, agent.RunQuery{}); !errors.Is(err, agent.ErrInvalidRequest) {
		t.Fatalf("empty query: %v", err)
	}
	if _, err = f.Run(ctx, nil, ids.New[ids.RunID]()); !errors.Is(err, agent.ErrUnknownRun) {
		t.Fatalf("unknown run: %v", err)
	}

	// A reply-only architect run ends its session again.
	arch := agent.StartRequest{
		Key: "arch", Kind: agent.KindArchitect, Message: "m", AllowedKinds: []string{"reply"},
		Owner: agent.Owner{Project: project, Item: ids.New[ids.ItemID]()},
	}
	as := mustStart(t, f, arch)
	done := agent.Outcome{Kind: agent.OutcomeValidResult}
	if err = f.FinishRun(as.Run, done, nil); err != nil {
		t.Fatal(err)
	}
	if err = f.End(ctx, as.Session); err != nil {
		t.Fatal(err)
	}
	resume := agent.ResumeRequest{Key: "arch-r", Session: as.Session, Message: "m", AllowedKinds: []string{"reply"}}
	if _, err = f.Resume(ctx, resume); !errors.Is(err, agent.ErrInvalidRequest) {
		t.Fatalf("ended architect without mode: %v", err)
	}
	resume.EndedArchitect = agent.EndedReplyOnly
	rs, err := f.Resume(ctx, resume)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.FinishRun(rs.Run, done, nil); err != nil {
		t.Fatal(err)
	}
	if sess, _ := f.Session(ctx, nil, as.Session); sess.State != agent.SessionEnded {
		t.Fatalf("reply-only run left the session %s", sess.State)
	}
}

func TestFakeRunChangesOrder(t *testing.T) {
	ctx := context.Background()
	f := New()
	projA, projB := ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
	asker := mustStart(t, f, engineerStart("asker", projA))
	answerer := mustStart(t, f, engineerStart("answerer", projB))

	if err := f.AskQuestion(asker.Run, Question{ID: "q1", TargetProject: projB, Text: "why"}); err != nil {
		t.Fatal(err)
	}
	if err := f.AskQuestion(asker.Run, Question{ID: "q2", Text: "own"}); err != nil {
		t.Fatal(err)
	}
	// The question changes go to the asked project's stream, positions from 1.
	b := changes(t, f, agent.ProjectStream(projB))
	if len(b) != 1 || b[0].Kind != agent.ChangeQuestionAsked || b[0].Seq != 1 || b[0].Question != "q1" || b[0].Run != asker.Run {
		t.Fatalf("stream B: %+v", b)
	}
	if a := changes(t, f, agent.ProjectStream(projA)); len(a) != 1 || a[0].Question != "q2" || a[0].Seq != 1 {
		t.Fatalf("stream A: %+v", a)
	}

	reply := agent.Outcome{Kind: agent.OutcomeValidResult, Result: &agent.Result{
		Kind: "answer", Replies: []agent.Reply{{To: "q1", Text: "because"}, {To: "unknown", Text: "-"}},
	}}
	if err := f.FinishRun(answerer.Run, reply, nil); err != nil {
		t.Fatal(err)
	}
	b = changes(t, f, agent.ProjectStream(projB))
	// The outcome of the answering run (project B) comes before question_answered, in the same stream.
	if got := kinds(b); !slices.Equal(got, []agent.ChangeKind{
		agent.ChangeQuestionAsked, agent.ChangeOutcome, agent.ChangeQuestionAnswered,
	}) {
		t.Fatalf("stream B kinds: %v", got)
	}
	for i, c := range b {
		if c.Seq != uint64(i+1) {
			t.Fatalf("change %d has Seq %d", i, c.Seq)
		}
	}
	if b[2].Question != "q1" || b[2].Run != answerer.Run || b[2].Session != "" {
		t.Fatalf("question_answered: %+v", b[2])
	}
	q, err := f.Question(ctx, nil, "q1")
	if err != nil || q.Answer == nil || q.Answer.Source != agent.AnswerFromRun || q.Answer.Run != answerer.Run {
		t.Fatalf("question: %+v, %v", q, err)
	}

	// An answer from the engine leaves Run empty; an existing answer is kept.
	ans, err := f.AnswerQuestion(ctx, "q2", "go ahead", agent.AnswerFromEngine)
	if err != nil || ans.Source != agent.AnswerFromEngine {
		t.Fatalf("AnswerQuestion: %+v, %v", ans, err)
	}
	again, _ := f.AnswerQuestion(ctx, "q2", "other", agent.AnswerFromUser)
	if again.Text != "go ahead" {
		t.Fatalf("second answer replaced the first: %+v", again)
	}
	a := changes(t, f, agent.ProjectStream(projA))
	if len(a) != 2 || a[1].Kind != agent.ChangeQuestionAnswered || a[1].Run != "" || a[1].Session != "" || a[1].Seq != 2 {
		t.Fatalf("stream A after answer: %+v", a)
	}
	if _, err = f.AnswerQuestion(ctx, "nope", "x", agent.AnswerFromUser); !errors.Is(err, agent.ErrUnknownQuestion) {
		t.Fatalf("unknown question: %v", err)
	}
	if _, err = f.AnswerQuestion(ctx, "q2", "x", agent.AnswerFromRun); !errors.Is(err, agent.ErrInvalidRequest) {
		t.Fatalf("answer from run: %v", err)
	}

	after, err := f.RunChanges(ctx, nil, agent.ProjectStream(projB), 1, 1)
	if err != nil || len(after) != 1 || after[0].Seq != 2 {
		t.Fatalf("after and limit: %+v, %v", after, err)
	}
	if _, err := f.RunChanges(ctx, nil, agent.ProjectStream(projB), 0, 0); !errors.Is(err, agent.ErrInvalidRequest) {
		t.Fatalf("zero limit: %v", err)
	}
	if none := changes(t, f, agent.ProjectStream(ids.New[ids.ProjectID]())); len(none) != 0 {
		t.Fatalf("unknown project stream: %+v", none)
	}
}

func TestFakeStartIdempotentAndNotStarted(t *testing.T) {
	ctx := context.Background()
	f := New()
	project := ids.New[ids.ProjectID]()
	req := engineerStart("k", project)

	first := mustStart(t, f, req)
	if second := mustStart(t, f, req); second != first {
		t.Fatalf("same key gave %+v then %+v", first, second)
	}
	runs, _ := f.Runs(ctx, nil, agent.RunQuery{Running: true})
	if len(runs) != 1 {
		t.Fatalf("a repeated key started %d runs", len(runs))
	}
	if _, err := f.Resume(ctx, agent.ResumeRequest{
		Key: "k", Session: first.Session, Message: "m", AllowedKinds: []string{"x"},
	}); !errors.Is(err, agent.ErrKeyConflict) {
		t.Fatalf("key used by another operation: %v", err)
	}

	f.ScriptNotStarted(agent.NotStartedCredentialsMissing, []string{"GH_TOKEN"}, "no token")
	req2 := engineerStart("k2", project)
	_, err := f.Start(ctx, req2)
	var ns *agent.NotStartedError
	if !errors.As(err, &ns) || !errors.Is(err, agent.ErrNotStarted) ||
		ns.Reason != agent.NotStartedCredentialsMissing || ns.Session == "" || ns.Run == "" {
		t.Fatalf("scripted not started: %v", err)
	}
	failed, _ := f.Run(ctx, nil, ns.Run)
	if failed.Outcome == nil || failed.Outcome.Kind != agent.OutcomeNotStarted ||
		!slices.Equal(failed.Outcome.MissingCredentials, []string{"GH_TOKEN"}) {
		t.Fatalf("not-started run: %+v", failed)
	}
	if got := changes(t, f, agent.ProjectStream(project)); len(got) != 0 {
		t.Fatalf("not started left changes: %+v", got)
	}

	// The key was released: the same key registers a new run on the same session.
	retry := mustStart(t, f, req2)
	if retry.Session != ns.Session || retry.Run == ns.Run {
		t.Fatalf("retry after not started: %+v, first %+v", retry, ns)
	}
	sess, _ := f.Session(ctx, nil, ns.Session)
	if len(sess.Runs) != 2 || sess.State != agent.SessionRunning {
		t.Fatalf("session after retry: %+v", sess)
	}

	f.ScriptUnknownStart("backend unreachable")
	unk := mustStart(t, f, engineerStart("k3", project))
	if !unk.Unknown || unk.UnknownReason != "backend unreachable" {
		t.Fatalf("scripted unknown: %+v", unk)
	}
	if again := mustStart(t, f, engineerStart("k3", project)); again != unk {
		t.Fatalf("unknown start repeated: %+v", again)
	}
}

func TestFakeKeyConflictNamesHolder(t *testing.T) {
	ctx := context.Background()
	f := New()
	project := ids.New[ids.ProjectID]()
	st := mustStart(t, f, engineerStart("s", project))
	if err := f.FinishRun(st.Run, agent.Outcome{Kind: agent.OutcomeValidResult}, nil); err != nil {
		t.Fatal(err)
	}
	rs, err := f.Resume(ctx, agent.ResumeRequest{Key: "r", Session: st.Session, Message: "m", AllowedKinds: []string{"x"}})
	if err != nil {
		t.Fatal(err)
	}

	checkHolder := func(name string, err error, want agent.KeyConflictError) {
		t.Helper()
		var kce *agent.KeyConflictError
		if !errors.As(err, &kce) || *kce != want || !errors.Is(err, agent.ErrKeyConflict) {
			t.Errorf("%s: err = %v, want %+v", name, err, want)
		}
	}
	_, err = f.Resume(ctx, agent.ResumeRequest{Key: "s", Session: st.Session, Message: "m", AllowedKinds: []string{"x"}})
	checkHolder("resume with the start's key", err, agent.KeyConflictError{Key: "s", Session: st.Session, Run: st.Run})
	_, err = f.Start(ctx, engineerStart("r", project))
	checkHolder("start with the resume's key", err, agent.KeyConflictError{Key: "r", Session: st.Session, Run: rs.Run})
}

func TestFakeAssistantView(t *testing.T) {
	ctx := context.Background()
	f := New()
	view := f.AssistantView()
	project := ids.New[ids.ProjectID]()

	if _, err := view.Start(ctx, engineerStart("e", project)); !errors.Is(err, agent.ErrKindNotAllowed) {
		t.Fatalf("engineer start: %v", err)
	}
	eng := mustStart(t, f, engineerStart("e", project))
	if _, err := view.Send(ctx, eng.Run, "m1", "hi"); !errors.Is(err, agent.ErrKindNotAllowed) {
		t.Fatalf("send to an engineer run: %v", err)
	}
	if _, err := view.Resume(ctx, agent.ResumeRequest{
		Key: "x", Session: eng.Session, Message: "m", AllowedKinds: []string{"x"},
	}); !errors.Is(err, agent.ErrKindNotAllowed) {
		t.Fatalf("resume of an engineer session: %v", err)
	}
	if _, err := f.LiveOutput(ctx, eng.Run, 0, false); !errors.Is(err, agent.ErrKindNotAllowed) {
		t.Fatalf("live output of an engineer run: %v", err)
	}

	st, err := view.Start(ctx, assistantStart("a", project))
	if err != nil {
		t.Fatal(err)
	}
	if d, derr := view.Send(ctx, st.Run, "m1", "hi"); derr != nil || d != agent.DeliveryWritten {
		t.Fatalf("send: %v, %v", d, derr)
	}
	if d, _ := view.Send(ctx, st.Run, "m1", "hi"); d != agent.DeliveryWritten {
		t.Fatalf("repeated send: %v", d)
	}
	if err = f.ConfirmMessage(st.Run, FirstInput); err != nil {
		t.Fatal(err)
	}
	if err = f.ConfirmMessage(st.Run, "m1"); err != nil {
		t.Fatal(err)
	}
	if d, _ := view.Send(ctx, st.Run, "m1", "hi"); d != agent.DeliveryConfirmed {
		t.Fatalf("send after confirmation: %v", d)
	}
	if err = f.ConfirmMessage(st.Run, "nope"); err == nil {
		t.Fatal("confirmed an unknown message")
	}

	// Assistant changes go to the assistant stream, not to the project's.
	if err = f.FinishRun(st.Run, agent.Outcome{Kind: agent.OutcomeValidResult}, nil); err != nil {
		t.Fatal(err)
	}
	if err = f.EndAssistantSession(st.Session); err != nil {
		t.Fatal(err)
	}
	cs := changes(t, f, agent.AssistantStream)
	want := []agent.ChangeKind{
		agent.ChangeMessageConfirmed, agent.ChangeMessageConfirmed, agent.ChangeOutcome, agent.ChangeSessionEnded,
	}
	if !slices.Equal(kinds(cs), want) {
		t.Fatalf("assistant stream: %v", kinds(cs))
	}
	if cs[0].Purpose != agent.PurposeFirstInput || cs[1].Purpose != agent.PurposeUser || cs[1].Message != "m1" {
		t.Fatalf("confirmations: %+v", cs[:2])
	}
	if got := changes(t, f, agent.ProjectStream(project)); len(got) != 0 {
		t.Fatalf("project stream got assistant changes: %+v", got)
	}
	if _, err = view.Resume(ctx, agent.ResumeRequest{
		Key: "ra", Session: st.Session, Message: "m", AllowedKinds: []string{"x"},
	}); !errors.Is(err, agent.ErrSessionEnded) {
		t.Fatalf("resume of an ended assistant: %v", err)
	}
	if d, _ := view.Send(ctx, st.Run, "late", "x"); d != agent.DeliveryNotDelivered {
		t.Fatalf("send to an ended run: %v", d)
	}

	// Live items are read by position, and the same positions after a restart of the reader.
	live, _ := view.Start(ctx, assistantStart("a2", project))
	if err = f.AppendLiveItems(live.Run, agent.LiveItem{Kind: agent.LiveText, Text: "a"}, agent.LiveItem{Kind: agent.LiveText, Text: "b"}); err != nil {
		t.Fatal(err)
	}
	chunk, err := f.LiveOutput(ctx, live.Run, 1, false)
	if err != nil || len(chunk.Items) != 1 || chunk.Items[0].Text != "b" || chunk.Next != 2 || chunk.Ended {
		t.Fatalf("live chunk: %+v, %v", chunk, err)
	}
	wctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, err = f.LiveOutput(wctx, live.Run, 2, true); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting live output: %v", err)
	}
	appended := make(chan error)
	go func() { appended <- f.AppendLiveItems(live.Run, agent.LiveItem{Kind: agent.LiveText, Text: "c"}) }()
	chunk, err = f.LiveOutput(ctx, live.Run, 2, true)
	if aerr := <-appended; aerr != nil {
		t.Fatal(aerr)
	}
	if err != nil || len(chunk.Items) != 1 || chunk.Items[0].Text != "c" {
		t.Fatalf("live chunk after wait: %+v, %v", chunk, err)
	}
}

func TestFakeWaitChange(t *testing.T) {
	ctx := context.Background()
	f := New()
	project := ids.New[ids.ProjectID]()
	mustStart(t, f, engineerStart("k", project))

	seq := f.ChangeSeq()
	if seq == 0 {
		t.Fatal("a start did not raise the sequence")
	}
	if got, err := f.WaitChange(ctx, seq-1); err != nil || got != seq {
		t.Fatalf("smaller seen: %d, %v", got, err)
	}

	wctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, err := f.WaitChange(wctx, seq); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("no change: %v", err)
	}

	type result struct {
		seq uint64
		err error
	}
	done := make(chan result)
	go func() {
		got, err := f.WaitChange(ctx, seq)
		done <- result{got, err}
	}()
	time.Sleep(10 * time.Millisecond)
	runs, _ := f.Runs(ctx, nil, agent.RunQuery{Running: true})
	if err := f.FinishRun(runs[0].ID, agent.Outcome{Kind: agent.OutcomeServerError}, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-done:
		if r.err != nil || r.seq <= seq {
			t.Fatalf("after a script change: %+v", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("WaitChange did not return after a change")
	}
}

func TestFakeCallers(t *testing.T) {
	ctx := context.Background()
	f := New()
	project := ids.New[ids.ProjectID]()
	st := mustStart(t, f, engineerStart("k", project))

	if _, err := f.CallerOf(ctx); !errors.Is(err, agent.ErrNoCaller) {
		t.Fatalf("CallerOf without caller: %v", err)
	}
	want := agent.Caller{Tenant: tenant.ID("t1"), Run: st.Run, Live: true}
	got, err := f.CallerOf(WithCaller(ctx, want))
	if err != nil || got != want {
		t.Fatalf("CallerOf: %+v, %v", got, err)
	}

	names := []string{}
	for _, call := range f.Calls() {
		names = append(names, call.Method)
	}
	wantCalls := []string{"Start", "CallerOf", "CallerOf"}
	if !slices.Equal(names, wantCalls) {
		t.Fatalf("Calls: %v", names)
	}
}

func TestFakeBackfill(t *testing.T) {
	ctx := context.Background()
	f := New()
	project := ids.New[ids.ProjectID]()
	st := mustStart(t, f, engineerStart("k", project))
	tx := &gorm.DB{}
	u := agent.UsageBackfill{
		Usage:       agent.Usage{Models: []agent.ModelUsage{{Model: "m", Tokens: agent.Tokens{Output: 7}}}},
		PossiblyLow: true,
	}

	if err := f.BackfillUsage(ctx, nil, st.Run, u); !errors.Is(err, dbtx.ErrNotTransaction) || !errors.Is(err, agent.ErrInvalidRequest) {
		t.Fatalf("nil tx: %v, want ErrNotTransaction and ErrInvalidRequest", err)
	}
	if err := f.BackfillUsage(ctx, tx, ids.New[ids.RunID](), u); !errors.Is(err, agent.ErrUnknownRun) {
		t.Fatalf("unknown run: %v", err)
	}
	if err := f.BackfillUsage(ctx, tx, st.Run, u); !errors.Is(err, agent.ErrNotBackfillable) {
		t.Fatalf("run without an outcome: %v", err)
	}
	if err := f.FinishRun(st.Run, agent.Outcome{Kind: agent.OutcomeLost}, nil); err != nil {
		t.Fatal(err)
	}
	before := f.ChangeSeq()
	if err := f.BackfillUsage(ctx, tx, st.Run, u); err != nil {
		t.Fatal(err)
	}
	if f.ChangeSeq() <= before {
		t.Fatal("a backfill did not raise the sequence")
	}
	run, _ := f.Run(ctx, nil, st.Run)
	if run.Usage == nil || run.Usage.Source != agent.UsageSourceBackfill || !run.Usage.PossiblyLow ||
		run.Usage.Total().Output != 7 {
		t.Fatalf("usage after backfill: %+v", run.Usage)
	}
	u.Usage.Models[0].Tokens.Output = 9
	if err := f.BackfillUsage(ctx, tx, st.Run, u); err != nil {
		t.Fatalf("second backfill: %v", err)
	}
	if run, _ := f.Run(ctx, nil, st.Run); run.Usage.Total().Output != 9 {
		t.Fatalf("second backfill did not replace the first: %+v", run.Usage)
	}

	withTotal := mustStart(t, f, engineerStart("k2", project))
	usage := agent.Usage{Models: []agent.ModelUsage{{Model: "m", Tokens: agent.Tokens{Input: 1}}}}
	if err := f.FinishRun(withTotal.Run, agent.Outcome{Kind: agent.OutcomeNoResult}, &usage); err != nil {
		t.Fatal(err)
	}
	if err := f.BackfillUsage(ctx, tx, withTotal.Run, u); !errors.Is(err, agent.ErrNotBackfillable) {
		t.Fatalf("run with a total: %v", err)
	}
}

func TestFakeUnansweredQuestions(t *testing.T) {
	ctx := context.Background()
	f := New()
	proj := ids.New[ids.ProjectID]()
	a := mustStart(t, f, engineerStart("a", proj))
	b := mustStart(t, f, engineerStart("b", proj))
	sa, _ := f.Session(ctx, nil, a.Session)
	for _, q := range []struct {
		run ids.RunID
		id  agent.QuestionID
	}{{a.Run, "q2"}, {a.Run, "q1"}, {a.Run, "q3"}, {b.Run, "q4"}} {
		if err := f.AskQuestion(q.run, Question{ID: q.id}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.AnswerQuestion(ctx, "q3", "yes", agent.AnswerFromUser); err != nil {
		t.Fatal(err)
	}
	got, err := f.UnansweredQuestions(ctx, nil, []ids.ItemID{sa.Owner.Item})
	if err != nil || len(got) != 2 || got[0].ID != "q2" || got[1].ID != "q1" ||
		got[0].Run != a.Run || got[0].Session != a.Session || got[0].Item != sa.Owner.Item || got[0].Kind != agent.KindEngineer {
		t.Fatalf("UnansweredQuestions = %+v, %v; want q2, q1 of the item", got, err)
	}
	if _, err := f.UnansweredQuestions(ctx, nil, nil); !errors.Is(err, agent.ErrInvalidRequest) {
		t.Errorf("no item: %v", err)
	}
}
