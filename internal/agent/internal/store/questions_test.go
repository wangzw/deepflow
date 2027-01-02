package store

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// askFixture is a write fixture with an engineer run of project own in tenant
// A.
type askFixture struct {
	*writeFixture
	own ids.ProjectID
	run port.BeginRun
}

func newAskFixture(t *testing.T) *askFixture {
	t.Helper()
	f := &askFixture{writeFixture: newWriteFixture(t), own: ids.New[ids.ProjectID]()}
	f.run = startInput(newKey(), agent.KindEngineer, agent.Owner{Project: f.own, Item: ids.New[ids.ItemID]()})
	f.begin(t, f.ctxA, f.run)
	return f
}

// ask records a question of run to a task of project target.
func (f *askFixture) ask(t *testing.T, run ids.RunID, target ids.ProjectID) port.QuestionInput {
	t.Helper()
	q := port.QuestionInput{
		ID: agent.QuestionID("q-" + ids.New[ids.RunID]()), Run: run,
		Target: ids.New[ids.ItemID](), TargetProject: target, Text: "why?",
	}
	if _, repeat, err := f.store.RecordQuestion(f.ctxA, q); err != nil || repeat {
		t.Fatalf("RecordQuestion = %v, %v", repeat, err)
	}
	return q
}

// TestQuestionAskedRouting checks that question_asked lands in the stream of
// the target's project whatever the asker, and that a repeat returns the stored
// question without appending.
func TestQuestionAskedRouting(t *testing.T) {
	f := newAskFixture(t)
	other := ids.New[ids.ProjectID]()
	f.clock.Advance(time.Minute)
	asked := f.clock.Now()
	q := port.QuestionInput{ID: "q-1", Run: f.run.Run, Target: ids.New[ids.ItemID](), TargetProject: other, Text: "which API?"}
	got, repeat, err := f.store.RecordQuestion(f.ctxA, q)
	want := agent.QuestionRecord{
		ID: q.ID, Run: q.Run, Session: f.run.Session, Target: q.Target, TargetProject: other, Text: q.Text, AskedAt: asked,
	}
	if err != nil || repeat || !got.AskedAt.Equal(asked) {
		t.Fatalf("RecordQuestion = %+v, %v, %v; want asked at %v, false", got, repeat, err, asked)
	}
	got.AskedAt = asked
	if !reflect.DeepEqual(got, want) {
		t.Errorf("RecordQuestion = %+v, want %+v", got, want)
	}
	changes := f.streamChanges(t, f.ctxA, agent.ProjectStream(other))
	if len(changes) != 1 {
		t.Fatalf("target project's stream %+v, want one change", changes)
	}
	c := changes[0]
	if c.Seq != 1 || c.Kind != agent.ChangeQuestionAsked || !c.At.Equal(asked) || c.Run != q.Run ||
		c.Session != f.run.Session || c.Question != q.ID || c.Message != "" || c.Outcome != nil {
		t.Errorf("question_asked %+v", c)
	}
	if got := f.streamChanges(t, f.ctxA, agent.ProjectStream(f.own)); len(got) != 0 {
		t.Errorf("the asker's project stream %+v, want empty", got)
	}

	f.clock.Advance(time.Minute)
	changed := q
	changed.Text, changed.TargetProject = "other text", f.own
	got, repeat, err = f.store.RecordQuestion(f.ctxA, changed)
	if err != nil || !repeat || got.Text != q.Text || got.TargetProject != other || !got.AskedAt.Equal(asked) {
		t.Errorf("repeat = %+v, %v, %v; want the stored question, true", got, repeat, err)
	}
	if n := len(f.streamChanges(t, f.ctxA, agent.ProjectStream(other))) + len(f.streamChanges(t, f.ctxA, agent.ProjectStream(f.own))); n != 1 {
		t.Errorf("a repeat appended: %d changes, want 1", n)
	}

	f.ask(t, f.run.Run, f.own)
	if got := f.streamChanges(t, f.ctxA, agent.ProjectStream(f.own)); len(got) != 1 || got[0].Kind != agent.ChangeQuestionAsked {
		t.Errorf("a question to the asker's own project: %+v", got)
	}
	assistant := startInput(newKey(), agent.KindAssistant, agent.Owner{Conversation: ids.New[ids.ConversationID]()})
	f.begin(t, f.ctxA, assistant)
	f.ask(t, assistant.Run, other)
	if got := f.streamChanges(t, f.ctxA, agent.ProjectStream(other)); len(got) != 2 || got[1].Seq != 2 || got[1].Session != assistant.Session {
		t.Errorf("an assistant's question: target stream %+v", got)
	}
	if got := f.streamChanges(t, f.ctxA, agent.AssistantStream); len(got) != 0 {
		t.Errorf("an assistant's question reached the assistant stream: %+v", got)
	}
	if got := f.streamChanges(t, f.ctxB, agent.ProjectStream(other)); len(got) != 0 {
		t.Errorf("tenant B sees %+v", got)
	}

	for _, c := range []struct {
		name string
		in   port.QuestionInput
		want error
	}{
		{"unknown run", port.QuestionInput{ID: "q-x", Run: ids.New[ids.RunID](), TargetProject: other}, agent.ErrUnknownRun},
		{"no target project", port.QuestionInput{ID: "q-y", Run: f.run.Run}, agent.ErrInvalidRequest},
		{"bad target project", port.QuestionInput{ID: "q-z", Run: f.run.Run, TargetProject: "not-a-project"}, agent.ErrInvalidRequest},
	} {
		if _, _, err := f.store.RecordQuestion(f.ctxA, c.in); !errors.Is(err, c.want) {
			t.Errorf("%s: err = %v, want %v", c.name, err, c.want)
		}
	}
	if _, _, err := f.store.RecordQuestion(f.ctxB, q); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("the other tenant's run: err = %v, want ErrUnknownRun", err)
	}
}

// TestAnswerQuestionIdempotent checks that the first answer is stored and
// appends question_answered, that a later answer keeps and returns it, and the
// refused answers.
func TestAnswerQuestionIdempotent(t *testing.T) {
	f := newAskFixture(t)
	target := ids.New[ids.ProjectID]()
	q := f.ask(t, f.run.Run, target)

	at := t0.Add(time.Hour).In(time.FixedZone("east", 3600))
	first := agent.Answer{Text: "use v2", Source: agent.AnswerFromEngine, At: at}
	got, kept, err := f.store.AnswerQuestion(f.ctxA, q.ID, first)
	if err != nil || kept || got.Text != first.Text || got.Source != first.Source || got.Run != "" || !got.At.Equal(at) {
		t.Fatalf("AnswerQuestion = %+v, %v, %v; want the answer, false", got, kept, err)
	}
	if _, offset := got.At.Zone(); offset != 0 {
		t.Errorf("returned answer time %v, want UTC", got.At)
	}
	later := agent.Answer{Text: "use v3", Source: agent.AnswerFromUser, At: at.Add(time.Hour)}
	again, kept, err := f.store.AnswerQuestion(f.ctxA, q.ID, later)
	if err != nil || !kept || again.Text != first.Text || again.Source != first.Source || !again.At.Equal(at) {
		t.Errorf("second answer = %+v, %v, %v; want the first answer, true", again, kept, err)
	}
	rec, err := f.store.Question(f.ctxA, nil, q.ID)
	if err != nil || rec.Answer == nil || rec.Answer.Text != first.Text || !rec.Answer.At.Equal(at) {
		t.Errorf("Question = %+v, %v; want the first answer", rec, err)
	}

	changes := f.streamChanges(t, f.ctxA, agent.ProjectStream(target))
	if len(changes) != 2 || changes[0].Kind != agent.ChangeQuestionAsked {
		t.Fatalf("target stream %+v, want question_asked then question_answered", changes)
	}
	c := changes[1]
	if c.Seq != 2 || c.Kind != agent.ChangeQuestionAnswered || c.Question != q.ID || c.Run != "" || c.Session != "" || !c.At.Equal(at) {
		t.Errorf("question_answered %+v", c)
	}

	answerer := ids.New[ids.RunID]()
	q2 := f.ask(t, f.run.Run, target)
	fromRun := agent.Answer{Text: "done", Source: agent.AnswerFromRun, Run: answerer, At: at}
	if got, kept, err = f.store.AnswerQuestion(f.ctxA, q2.ID, fromRun); err != nil || kept || got.Run != answerer {
		t.Errorf("answer from a run = %+v, %v, %v", got, kept, err)
	}
	changes = f.streamChanges(t, f.ctxA, agent.ProjectStream(target))
	if last := changes[len(changes)-1]; last.Kind != agent.ChangeQuestionAnswered || last.Question != q2.ID || last.Run != answerer {
		t.Errorf("question_answered from a run %+v", last)
	}

	q3 := f.ask(t, f.run.Run, target)
	for _, c := range []struct {
		name string
		ctx  context.Context
		q    agent.QuestionID
		a    agent.Answer
		want error
	}{
		{"unknown question", f.ctxA, "q-missing", first, agent.ErrUnknownQuestion},
		{"other tenant's question", f.ctxB, q3.ID, first, agent.ErrUnknownQuestion},
		{"invalid source", f.ctxA, q3.ID, agent.Answer{Text: "x", Source: "bot", At: at}, agent.ErrInvalidRequest},
		{"run source without a run", f.ctxA, q3.ID, agent.Answer{Text: "x", Source: agent.AnswerFromRun, At: at}, agent.ErrInvalidRequest},
		{"engine source with a run", f.ctxA, q3.ID, agent.Answer{Text: "x", Source: agent.AnswerFromEngine, Run: answerer, At: at}, agent.ErrInvalidRequest},
	} {
		if _, _, err := f.store.AnswerQuestion(c.ctx, c.q, c.a); !errors.Is(err, c.want) {
			t.Errorf("%s: err = %v, want %v", c.name, err, c.want)
		}
	}
	if rec, err := f.store.Question(f.ctxA, nil, q3.ID); err != nil || rec.Answer != nil {
		t.Errorf("a refused answer was stored: %+v, %v", rec, err)
	}
}

// TestUnansweredQuestions checks that the read lists the open questions of the
// sessions of the given items, ordered by time raised, and no answered one, no
// question of another item and none of another tenant.
func TestUnansweredQuestions(t *testing.T) {
	f := newAskFixture(t)
	item := f.run.New.Owner.Item
	other := startInput(newKey(), agent.KindEngineer, agent.Owner{Project: f.own, Item: ids.New[ids.ItemID]()})
	f.begin(t, f.ctxA, other)
	foreign := startInput(newKey(), agent.KindEngineer, agent.Owner{Project: f.own, Item: item})
	f.begin(t, f.ctxB, foreign)
	target := ids.New[ids.ProjectID]()

	ask := func(ctx context.Context, run ids.RunID, id agent.QuestionID) time.Time {
		t.Helper()
		f.clock.Advance(time.Minute)
		q := port.QuestionInput{ID: id, Run: run, Target: ids.New[ids.ItemID](), TargetProject: target, Text: "why?"}
		if _, _, err := f.store.RecordQuestion(ctx, q); err != nil {
			t.Fatalf("RecordQuestion %s: %v", id, err)
		}
		return f.clock.Now()
	}
	tFirst := ask(f.ctxA, f.run.Run, "q-b")
	tSecond := ask(f.ctxA, f.run.Run, "q-a")
	ask(f.ctxA, f.run.Run, "q-answered")
	ask(f.ctxA, other.Run, "q-other-item")
	ask(f.ctxB, foreign.Run, "q-other-tenant")
	if _, _, err := f.store.AnswerQuestion(f.ctxA, "q-answered", agent.Answer{Source: agent.AnswerFromEngine, At: f.clock.Now()}); err != nil {
		t.Fatal(err)
	}

	got, err := f.store.UnansweredQuestions(f.ctxA, nil, []ids.ItemID{item})
	if err != nil {
		t.Fatal(err)
	}
	mk := func(id agent.QuestionID, at time.Time) agent.UnansweredQuestion {
		return agent.UnansweredQuestion{ID: id, Run: f.run.Run, Session: f.run.Session, Item: item, Kind: agent.KindEngineer, AskedAt: at}
	}
	if len(got) != 2 {
		t.Fatalf("UnansweredQuestions = %+v, want q-b then q-a", got)
	}
	// q-b was raised first, so it leads although its identifier sorts last.
	want := []agent.UnansweredQuestion{mk("q-b", tFirst), mk("q-a", tSecond)}
	for i := range want {
		if got[i].ID != want[i].ID || got[i].Run != want[i].Run || got[i].Session != want[i].Session ||
			got[i].Item != want[i].Item || got[i].Kind != want[i].Kind || !got[i].AskedAt.Equal(want[i].AskedAt) {
			t.Errorf("UnansweredQuestions[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}

	both, err := f.store.UnansweredQuestions(f.ctxA, nil, []ids.ItemID{item, other.New.Owner.Item})
	if err != nil || len(both) != 3 {
		t.Errorf("two items: %+v, %v, want 3 questions", both, err)
	}
	if _, err := f.store.UnansweredQuestions(f.ctxA, nil, nil); !errors.Is(err, agent.ErrInvalidRequest) {
		t.Errorf("no item: %v, want ErrInvalidRequest", err)
	}
}
