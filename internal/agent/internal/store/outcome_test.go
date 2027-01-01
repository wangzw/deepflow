package store

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
)

// mu is model's usage with in input and out output tokens and cache counts
// proportional to them, so that differences of mu values are mu values.
func mu(model string, in, out int64) agent.ModelUsage {
	return agent.ModelUsage{Model: model, Tokens: agent.Tokens{Input: in, Output: out, CacheRead: 10 * in, CacheWrite: 2 * out}}
}

func use(cost money.MicroUSD, models ...agent.ModelUsage) *agent.Usage {
	return &agent.Usage{Models: models, Cost: cost}
}

// scaled returns u with every count and the cost multiplied by k.
func scaled(u *agent.Usage, k int64) *agent.Usage {
	if u == nil {
		return nil
	}
	out := &agent.Usage{Cost: u.Cost * money.MicroUSD(k), NoCost: u.NoCost}
	for _, m := range u.Models {
		tk := m.Tokens
		out.Models = append(out.Models, agent.ModelUsage{Model: m.Model, Tokens: agent.Tokens{
			Input: k * tk.Input, Output: k * tk.Output, CacheRead: k * tk.CacheRead, CacheWrite: k * tk.CacheWrite,
		}})
	}
	return out
}

// beginIn begins run on session in ctx: the start of an engineer session when
// first is set, a resume otherwise.
func (f *writeFixture) beginIn(t *testing.T, ctx context.Context, session ids.SessionID, run ids.RunID, first, fresh bool) {
	t.Helper()
	in := resumeInput(newKey(), session)
	if first {
		in = startInput(newKey(), agent.KindEngineer, engineerOwner())
		in.Session = session
	}
	in.Run, in.FreshTranscript = run, fresh
	f.begin(t, ctx, in)
}

// recordEnd records an outcome of kind for run at the clock's time with the
// end value cum, or missing as the reason it has none, leaving the session
// idle.
func (f *writeFixture) recordEnd(t *testing.T, ctx context.Context, run ids.RunID, kind agent.OutcomeKind, cum *agent.Usage, missing port.EndValueMissing) {
	t.Helper()
	in := port.OutcomeInput{
		Run: run, Outcome: agent.Outcome{Kind: kind}, EndedAt: f.clock.Now(), Model: "opus",
		Cumulative: cum, EndValueMissing: missing, SessionAfter: agent.SessionIdle,
	}
	if err := f.store.RecordOutcome(ctx, in); err != nil {
		t.Fatalf("RecordOutcome of run %s: %v", run, err)
	}
}

func (f *writeFixture) usageOf(t *testing.T, ctx context.Context, run ids.RunID) *agent.RunUsage {
	t.Helper()
	rec, err := f.store.Run(ctx, nil, run)
	if err != nil {
		t.Fatal(err)
	}
	return rec.Usage
}

// usageRows returns the rows of run in agent_run_model_usage, by role and model.
func (f *writeFixture) usageRows(t *testing.T, ctx context.Context, run ids.RunID) []RunModelUsageRow {
	t.Helper()
	var rows []RunModelUsageRow
	if err := f.handle.WithContext(ctx).Where("run_id = ?", string(run)).Order("role, model").Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	return rows
}

var errInjected = errors.New("injected failure")

// TestRecordOutcomeAtomic checks that the outcome, end value, usage, answer,
// session state and both change records commit together or not at all, with
// outcome before question_answered; that a refused or repeated outcome changes
// nothing; and that an assistant's outcome goes to the assistant stream.
func TestRecordOutcomeAtomic(t *testing.T) {
	f := newAskFixture(t)
	asker := startInput(newKey(), agent.KindEngineer, agent.Owner{Project: f.own, Item: ids.New[ids.ItemID]()})
	f.begin(t, f.ctxA, asker)
	q := f.ask(t, asker.Run, f.own)
	var fail atomic.Bool
	failAnswered := func(tx *gorm.DB) {
		if c, ok := tx.Statement.Dest.(*RunChangeRow); ok && fail.Load() && c.Kind == agent.ChangeQuestionAnswered {
			_ = tx.AddError(errInjected)
		}
	}
	if err := f.handle.Callback().Create().Before("gorm:create").Register("test:fail-question-answered", failAnswered); err != nil {
		t.Fatal(err)
	}

	f.clock.Advance(time.Minute)
	end := f.clock.Now()
	in := port.OutcomeInput{
		Run: f.run.Run, EndedAt: end, Model: "opus", SessionAfter: agent.SessionIdle,
		Outcome: agent.Outcome{Kind: agent.OutcomeValidResult, Result: &agent.Result{
			Kind: "submit", Replies: []agent.Reply{{To: string(q.ID), Text: "yes"}}, Raw: json.RawMessage(`{"kind":"submit"}`),
		}},
		Cumulative: &agent.Usage{Models: []agent.ModelUsage{mu("opus", 10, 2)}, Cost: 120, NoCost: true},
	}
	stream := agent.ProjectStream(f.own)
	asked := f.streamChanges(t, f.ctxA, stream)
	seq := f.changes.ChangeSeq()
	unchanged := func(what string) {
		t.Helper()
		r := f.runRow(t, f.ctxA, f.run.Run)
		if r.OutcomeKind != nil || r.Outcome != nil || r.EndedAt != nil || r.EndValueCost != nil || r.UsageSource != "" || r.ModelName != "" {
			t.Errorf("%s: run %+v", what, r)
		}
		if rows := f.usageRows(t, f.ctxA, f.run.Run); len(rows) != 0 {
			t.Errorf("%s: usage rows %+v", what, rows)
		}
		if s := f.sessionRow(t, f.ctxA, f.run.Session); s.State != agent.SessionRunning {
			t.Errorf("%s: session state %q", what, s.State)
		}
		if rec, qerr := f.store.Question(f.ctxA, nil, q.ID); qerr != nil || rec.Answer != nil {
			t.Errorf("%s: question %+v, %v", what, rec, qerr)
		}
		if got := f.streamChanges(t, f.ctxA, stream); !reflect.DeepEqual(got, asked) {
			t.Errorf("%s: stream %+v, want %+v", what, got, asked)
		}
		if got := f.changes.ChangeSeq(); got != seq {
			t.Errorf("%s: sequence %d, want %d", what, got, seq)
		}
	}

	fail.Store(true)
	if err := f.store.RecordOutcome(f.ctxA, in); !errors.Is(err, errInjected) {
		t.Fatalf("RecordOutcome with a failing question_answered: %v", err)
	}
	unchanged("failure after the outcome row")
	fail.Store(false)

	refused := map[string]func(*port.OutcomeInput){
		"session running":         func(o *port.OutcomeInput) { o.SessionAfter = agent.SessionRunning },
		"no session state":        func(o *port.OutcomeInput) { o.SessionAfter = "" },
		"not started":             func(o *port.OutcomeInput) { o.Outcome = agent.Outcome{Kind: agent.OutcomeNotStarted} },
		"no outcome kind":         func(o *port.OutcomeInput) { o.Outcome.Kind = "" },
		"no end value, no reason": func(o *port.OutcomeInput) { o.Cumulative = nil },
		"invalid reason":          func(o *port.OutcomeInput) { o.Cumulative, o.EndValueMissing = nil, "lost" },
		"end value and reason":    func(o *port.OutcomeInput) { o.EndValueMissing = port.EndValueNotLeft },
	}
	for name, change := range refused {
		bad := in
		change(&bad)
		if err := f.store.RecordOutcome(f.ctxA, bad); !errors.Is(err, agent.ErrInvalidRequest) {
			t.Errorf("%s: err = %v, want ErrInvalidRequest", name, err)
		}
		unchanged(name)
	}
	unknown := in
	unknown.Run = ids.New[ids.RunID]()
	if err := f.store.RecordOutcome(f.ctxA, unknown); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("unknown run: err = %v", err)
	}
	if err := f.store.RecordOutcome(f.ctxB, in); !errors.Is(err, agent.ErrUnknownRun) {
		t.Errorf("run of the other tenant: err = %v", err)
	}
	unchanged("refusals")

	if err := f.store.RecordOutcome(f.ctxA, in); err != nil {
		t.Fatal(err)
	}
	if got := f.changes.ChangeSeq(); got != seq+1 {
		t.Errorf("sequence after the commit %d, want %d", got, seq+1)
	}
	rec, err := f.store.Run(f.ctxA, nil, f.run.Run)
	if err != nil {
		t.Fatal(err)
	}
	wantUsage := &agent.RunUsage{Usage: *in.Cumulative, Source: agent.UsageSourceTotal}
	if !reflect.DeepEqual(rec.Outcome, &in.Outcome) || !rec.EndedAt.Equal(end) || rec.Model != "opus" || !reflect.DeepEqual(rec.Usage, wantUsage) {
		t.Errorf("run %+v, want outcome %+v, end %v, usage %+v", rec, in.Outcome, end, wantUsage)
	}
	row := f.runRow(t, f.ctxA, f.run.Run)
	if row.EndValueCost == nil || *row.EndValueCost != 120 || !row.EndValueNoCost || row.EndValueMissing != "" {
		t.Errorf("end value: cost %v, no cost %v, missing %q", row.EndValueCost, row.EndValueNoCost, row.EndValueMissing)
	}
	if s := f.sessionRow(t, f.ctxA, f.run.Session); s.State != agent.SessionIdle || s.EndedAt != nil {
		t.Errorf("session %+v, want idle", s)
	}
	answer := agent.Answer{Text: "yes", Source: agent.AnswerFromRun, Run: f.run.Run, At: end}
	if got, err := f.store.Question(f.ctxA, nil, q.ID); err != nil || got.Answer == nil || !got.Answer.At.Equal(end) {
		t.Errorf("question %+v, %v", got, err)
	} else if got.Answer.At = end; *got.Answer != answer {
		t.Errorf("answer %+v, want %+v", *got.Answer, answer)
	}
	changes := f.streamChanges(t, f.ctxA, stream)
	if len(changes) != len(asked)+2 {
		t.Fatalf("stream %+v, want two changes after %d", changes, len(asked))
	}
	oc, qa := changes[len(asked)], changes[len(asked)+1]
	if oc.Kind != agent.ChangeOutcome || oc.Run != f.run.Run || oc.Session != f.run.Session || !oc.At.Equal(end) ||
		!reflect.DeepEqual(oc.Outcome, &in.Outcome) {
		t.Errorf("outcome change %+v", oc)
	}
	if qa.Kind != agent.ChangeQuestionAnswered || qa.Run != f.run.Run || qa.Question != q.ID || qa.Session != "" ||
		!qa.At.Equal(end) || qa.Seq != oc.Seq+1 {
		t.Errorf("question_answered %+v after outcome %d", qa, oc.Seq)
	}

	rowBefore, usageBefore := f.runRow(t, f.ctxA, f.run.Run), f.usageRows(t, f.ctxA, f.run.Run)
	again := in
	again.Outcome = agent.Outcome{Kind: agent.OutcomeNoResult}
	again.Model, again.Cumulative, again.SessionAfter = "other", use(999, mu("haiku", 1, 1)), agent.SessionEnded
	again.EndedAt = end.Add(time.Hour)
	if err := f.store.RecordOutcome(f.ctxA, again); err != nil {
		t.Fatalf("repeated outcome: %v", err)
	}
	if got := f.runRow(t, f.ctxA, f.run.Run); !reflect.DeepEqual(got, rowBefore) {
		t.Errorf("repeated outcome changed the run: %+v, want %+v", got, rowBefore)
	}
	if got := f.usageRows(t, f.ctxA, f.run.Run); !reflect.DeepEqual(got, usageBefore) {
		t.Errorf("repeated outcome changed the usage rows: %+v", got)
	}
	if s := f.sessionRow(t, f.ctxA, f.run.Session); s.State != agent.SessionIdle {
		t.Errorf("repeated outcome changed the session: %+v", s)
	}
	if got := f.streamChanges(t, f.ctxA, stream); len(got) != len(changes) {
		t.Errorf("repeated outcome appended %+v", got[len(changes):])
	}

	assistant := startInput(newKey(), agent.KindAssistant, agent.Owner{Project: f.own, Conversation: ids.New[ids.ConversationID]()})
	f.begin(t, f.ctxA, assistant)
	f.recordEnd(t, f.ctxA, assistant.Run, agent.OutcomeNoResult, nil, port.EndValueNotLeft)
	got := f.streamChanges(t, f.ctxA, agent.AssistantStream)
	if len(got) != 1 || got[0].Kind != agent.ChangeOutcome || got[0].Run != assistant.Run {
		t.Errorf("assistant stream %+v, want the assistant's outcome", got)
	}
	if n := len(f.streamChanges(t, f.ctxA, stream)); n != len(changes) {
		t.Errorf("the assistant's outcome went to the project stream too")
	}
}

// TestRecordOutcomeAnswersQuestions checks that a result's replies answer the
// tenant's unanswered questions once, from the run at its end time, keep an
// existing answer, pass over replies to anything else, and that a session
// that ends takes the end time.
func TestRecordOutcomeAnswersQuestions(t *testing.T) {
	f := newAskFixture(t)
	target := ids.New[ids.ProjectID]()
	q1, q2 := f.ask(t, f.run.Run, target), f.ask(t, f.run.Run, target)
	engine := agent.Answer{Text: "engine says", Source: agent.AnswerFromEngine, At: t0}
	if _, _, err := f.store.AnswerQuestion(f.ctxA, q2.ID, engine); err != nil {
		t.Fatal(err)
	}
	other := startInput(newKey(), agent.KindEngineer, engineerOwner())
	f.begin(t, f.ctxB, other)
	qB := port.QuestionInput{ID: "q-b", Run: other.Run, Target: ids.New[ids.ItemID](), TargetProject: target, Text: "b?"}
	if _, _, err := f.store.RecordQuestion(f.ctxB, qB); err != nil {
		t.Fatal(err)
	}
	arch := startInput(newKey(), agent.KindArchitect, agent.Owner{Project: target, Item: ids.New[ids.ItemID]()})
	f.begin(t, f.ctxA, arch)
	stream := agent.ProjectStream(target)
	before := f.streamChanges(t, f.ctxA, stream)

	f.clock.Advance(time.Hour)
	end := f.clock.Now().In(time.FixedZone("UTC+1", 3600))
	in := port.OutcomeInput{
		Run: arch.Run, EndedAt: end, Model: "opus", EndValueMissing: port.EndValueNotLeft, SessionAfter: agent.SessionEnded,
		Outcome: agent.Outcome{Kind: agent.OutcomeValidResult, Result: &agent.Result{Kind: "answer", Raw: json.RawMessage(`{}`), Replies: []agent.Reply{
			{To: string(q1.ID), Text: "first"},
			{To: string(q2.ID), Text: "late"},
			{To: string(arch.FirstInput), Text: "to a message"},
			{To: string(q1.ID), Text: "again"},
			{To: string(qB.ID), Text: "other tenant"},
		}}},
	}
	if err := f.store.RecordOutcome(f.ctxA, in); err != nil {
		t.Fatal(err)
	}

	got, err := f.store.Question(f.ctxA, nil, q1.ID)
	want := agent.Answer{Text: "first", Source: agent.AnswerFromRun, Run: arch.Run, At: end}
	if err != nil || got.Answer == nil || !got.Answer.At.Equal(end) || got.Answer.At.Location() != time.UTC {
		t.Fatalf("q1 = %+v, %v; want answered at %v in UTC", got, err, end)
	}
	if got.Answer.At = end; *got.Answer != want {
		t.Errorf("q1 answer %+v, want %+v", *got.Answer, want)
	}
	if got, err := f.store.Question(f.ctxA, nil, q2.ID); err != nil || got.Answer == nil || got.Answer.Text != engine.Text ||
		got.Answer.Source != agent.AnswerFromEngine {
		t.Errorf("q2 = %+v, %v; want the engine's answer kept", got, err)
	}
	if got, err := f.store.Question(f.ctxB, nil, qB.ID); err != nil || got.Answer != nil {
		t.Errorf("tenant B's question = %+v, %v; want unanswered", got, err)
	}
	if _, err := f.store.Question(f.ctxA, nil, qB.ID); !errors.Is(err, agent.ErrUnknownQuestion) {
		t.Errorf("tenant B's question in tenant A: err = %v", err)
	}

	changes := f.streamChanges(t, f.ctxA, stream)
	if len(changes) != len(before)+2 {
		t.Fatalf("stream %+v, want an outcome and one question_answered after %d changes", changes, len(before))
	}
	oc, qa := changes[len(before)], changes[len(before)+1]
	if oc.Kind != agent.ChangeOutcome || oc.Run != arch.Run {
		t.Errorf("first new change %+v, want the outcome", oc)
	}
	if qa.Kind != agent.ChangeQuestionAnswered || qa.Question != q1.ID || qa.Run != arch.Run || !qa.At.Equal(end) {
		t.Errorf("second new change %+v, want q1 answered", qa)
	}
	if n := len(f.streamChanges(t, f.ctxB, stream)); n != 1 {
		t.Errorf("tenant B's stream has %d changes, want its question_asked only", n)
	}

	s := f.sessionRow(t, f.ctxA, arch.Session)
	if s.State != agent.SessionEnded || s.EndedAt == nil || !s.EndedAt.Equal(end) {
		t.Errorf("session %+v, want ended at %v", s, end)
	}
	if r := f.runRow(t, f.ctxA, arch.Run); r.EndValueCost != nil || r.EndValueMissing != string(port.EndValueNotLeft) || r.UsageSource != "" {
		t.Errorf("run end value %v missing %q usage source %q", r.EndValueCost, r.EndValueMissing, r.UsageSource)
	}
}

// TestRecordOutcomeNegativeEndValue checks that an outcome whose end value has
// a negative count or cost is recorded with the end value missing as
// unreadable: the run and the run after it have no total, and the next one is
// exact again.
func TestRecordOutcomeNegativeEndValue(t *testing.T) {
	for name, bad := range map[string]*agent.Usage{
		"negative count": use(150, mu("opus", -1, 0)),
		"negative cost":  use(-1, mu("opus", 15, 2)),
	} {
		t.Run(name, func(t *testing.T) {
			f := newWriteFixture(t)
			session := ids.New[ids.SessionID]()
			runs := []ids.RunID{ids.New[ids.RunID](), ids.New[ids.RunID](), ids.New[ids.RunID](), ids.New[ids.RunID]()}
			ends := []*agent.Usage{use(100, mu("opus", 10, 1)), bad, use(200, mu("opus", 20, 3)), use(260, mu("opus", 26, 4))}
			for i, run := range runs {
				f.clock.Advance(time.Minute)
				f.beginIn(t, f.ctxA, session, run, i == 0, i == 0)
				f.recordEnd(t, f.ctxA, run, agent.OutcomeNoResult, ends[i], "")
			}
			row := f.runRow(t, f.ctxA, runs[1])
			if row.OutcomeKind == nil || *row.OutcomeKind != agent.OutcomeNoResult || row.EndedAt == nil {
				t.Errorf("run with the negative end value: outcome %v, ended %v; want no_result recorded", row.OutcomeKind, row.EndedAt)
			}
			if row.EndValueCost != nil || row.EndValueMissing != string(port.EndValueUnreadable) || len(f.usageRows(t, f.ctxA, runs[1])) != 0 {
				t.Errorf("negative end value stored as cost %v, missing %q, rows %+v; want none, unreadable",
					row.EndValueCost, row.EndValueMissing, f.usageRows(t, f.ctxA, runs[1]))
			}
			wants := []*agent.Usage{ends[0], nil, nil, use(60, mu("opus", 6, 1))}
			for i, want := range wants {
				got := f.usageOf(t, f.ctxA, runs[i])
				switch {
				case want == nil && got != nil:
					t.Errorf("run %d: usage %+v, want no total", i, got)
				case want != nil && !reflect.DeepEqual(got, &agent.RunUsage{Usage: *want, Source: agent.UsageSourceTotal}):
					t.Errorf("run %d: usage %+v, want %+v", i, got, *want)
				}
			}
		})
	}
}

// TestUsageRuleP checks each run's end value and usage against Claude Code's
// cumulative values in sessions with normal, SIGTERM-ended, SIGKILLed,
// unreadable, fresh, decreasing and not-started runs, in two tenants holding
// the same identifiers, and that the totals since the last fresh run add up to
// the last end value where no run without a total is counted in a later end
// value.
func TestUsageRuleP(t *testing.T) {
	type step struct {
		fresh      bool
		notStarted bool
		// kind is the outcome kind, no_result when empty.
		kind    agent.OutcomeKind
		end     *agent.Usage
		missing port.EndValueMissing
		// want is the run's usage, nil for no total.
		want *agent.Usage
	}
	first := step{fresh: true, end: use(100, mu("opus", 10, 1)), want: use(100, mu("opus", 10, 1))}
	cases := []struct {
		name  string
		steps []step
		sums  bool
	}{
		{"normal resumes", []step{
			first,
			{end: use(250, mu("haiku", 4, 1), mu("opus", 25, 3)), want: use(150, mu("haiku", 4, 1), mu("opus", 15, 2))},
			{end: use(300, mu("haiku", 4, 1), mu("opus", 30, 4)), want: use(50, mu("haiku", 0, 0), mu("opus", 5, 1))},
		}, true},
		{"SIGTERM-ended run with a transcript record", []step{
			first,
			{kind: agent.OutcomeStopped, end: use(160, mu("opus", 16, 2)), want: use(60, mu("opus", 6, 1))},
			{end: use(200, mu("opus", 20, 3)), want: use(40, mu("opus", 4, 1))},
		}, true},
		{"SIGKILLed run between two normal runs", []step{
			first,
			{kind: agent.OutcomeStopped, missing: port.EndValueNotLeft},
			{end: use(130, mu("opus", 13, 2)), want: use(30, mu("opus", 3, 1))},
		}, true},
		{"SIGKILLed first run", []step{
			{fresh: true, kind: agent.OutcomeLost, missing: port.EndValueNotLeft},
			{end: use(50, mu("opus", 5, 1)), want: use(50, mu("opus", 5, 1))},
		}, true},
		{"unreadable, then no base, then exact", []step{
			first,
			{kind: agent.OutcomeLost, missing: port.EndValueUnreadable},
			{end: use(200, mu("opus", 20, 3))},
			{end: use(260, mu("opus", 26, 4)), want: use(60, mu("opus", 6, 1))},
		}, false},
		{"fresh transcript after earlier runs", []step{
			first,
			{end: use(180, mu("opus", 18, 2)), want: use(80, mu("opus", 8, 1))},
			{fresh: true, end: use(40, mu("opus", 4, 1)), want: use(40, mu("opus", 4, 1))},
			{end: use(70, mu("opus", 7, 2)), want: use(30, mu("opus", 3, 1))},
		}, true},
		{"SIGKILLed fresh run after a larger end value", []step{
			first,
			{fresh: true, kind: agent.OutcomeStopped, missing: port.EndValueNotLeft},
			{end: use(50, mu("opus", 5, 1)), want: use(50, mu("opus", 5, 1))},
		}, true},
		{"SIGKILLed fresh run after a smaller end value", []step{
			{fresh: true, end: use(20, mu("opus", 2, 0)), want: use(20, mu("opus", 2, 0))},
			{fresh: true, kind: agent.OutcomeLost, missing: port.EndValueNotLeft},
			{end: use(50, mu("opus", 5, 1)), want: use(50, mu("opus", 5, 1))},
		}, true},
		{"negative count difference", []step{
			first,
			{end: use(120, mu("opus", 8, 3))},
			{end: use(150, mu("opus", 12, 4)), want: use(30, mu("opus", 4, 1))},
		}, false},
		{"negative cost difference", []step{
			first,
			{end: use(90, mu("opus", 12, 2))},
			{end: use(130, mu("opus", 15, 3)), want: use(40, mu("opus", 3, 1))},
		}, false},
		{"not-started run in between", []step{
			first,
			{notStarted: true},
			{end: use(150, mu("opus", 15, 2)), want: use(50, mu("opus", 5, 1))},
		}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newWriteFixture(t)
			session := ids.New[ids.SessionID]()
			runs := make([]ids.RunID, len(c.steps))
			for i, st := range c.steps {
				runs[i] = ids.New[ids.RunID]()
				f.clock.Advance(time.Minute)
				for k, ctx := range []context.Context{f.ctxA, f.ctxB} {
					f.beginIn(t, ctx, session, runs[i], i == 0, st.fresh)
					if st.notStarted {
						if err := f.store.RecordNotStarted(ctx, runs[i], agent.NotStartedNoCapacity, nil, ""); err != nil {
							t.Fatal(err)
						}
						continue
					}
					kind := st.kind
					if kind == "" {
						kind = agent.OutcomeNoResult
					}
					f.recordEnd(t, ctx, runs[i], kind, scaled(st.end, int64(k+1)), st.missing)
				}
			}
			for k, ctx := range []context.Context{f.ctxA, f.ctxB} {
				var sum agent.Usage
				var last *agent.Usage
				for i, st := range c.steps {
					end, want := scaled(st.end, int64(k+1)), scaled(st.want, int64(k+1))
					got := f.usageOf(t, ctx, runs[i])
					switch {
					case want == nil && got != nil:
						t.Errorf("tenant %d run %d: usage %+v, want no total", k, i, got)
					case want != nil && !reflect.DeepEqual(got, &agent.RunUsage{Usage: *want, Source: agent.UsageSourceTotal}):
						t.Errorf("tenant %d run %d: usage %+v, want %+v", k, i, got, *want)
					}
					row := f.runRow(t, ctx, runs[i])
					if end == nil {
						if row.EndValueCost != nil || row.EndValueMissing != string(st.missing) {
							t.Errorf("tenant %d run %d: end value cost %v, missing %q; want none, %q", k, i, row.EndValueCost, row.EndValueMissing, st.missing)
						}
					} else if stored, err := endValue(f.handle.WithContext(ctx), row); err != nil || row.EndValueMissing != "" || !reflect.DeepEqual(stored, *end) {
						t.Errorf("tenant %d run %d: end value %+v (missing %q), %v; want %+v", k, i, stored, row.EndValueMissing, err, *end)
					}
					if st.fresh {
						sum = agent.Usage{}
					}
					if got != nil {
						var err error
						if sum, err = sum.Add(got.Usage); err != nil {
							t.Fatal(err)
						}
					}
					if end != nil {
						last = end
					}
				}
				if c.sums && !reflect.DeepEqual(sum, *last) {
					t.Errorf("tenant %d: totals add up to %+v, want the last end value %+v", k, sum, *last)
				}
			}
		})
	}
}
