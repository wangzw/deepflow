package review_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/review"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	rowLook       = "design-flow#实施中|到点再看"
	rowResume     = "design-flow#实施中|到点恢复"
	rowResumeLate = "design-flow#迟到或重复的输入|到点恢复"
	rowAnswer     = "design-flow#各状态通用的规定|engineer 的待定事项和用户的答复"
	rowLookImpos  = "design-flow#不会出现的输入|可以送审或报告、需要 worktree、到点再看"

	engRun2     = ids.RunID("0190a0b2-0000-7000-8000-000000000e15")
	limitPend   = ids.PendingID("0190a0b2-0000-7000-8000-000000000e16")
	pendHold    = port.HoldID("hold-limit")
	otherSubmit = ids.SubmissionID("0190a0b2-0000-7000-8000-000000000e17")
)

var (
	unitObject = core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}
	lookKey    = core.RevisitTimerKey(unit)
	dueAt      = now.Add(-time.Minute)
)

// implementing returns a unit in 实施中 whose engineer wrote the look rv in
// the run engRun, a run that ended long ago; limit is the policy's limit of
// scheduled resumes. The unit's timer entry is there when rv has a key.
func implementing(limit int, rv *core.Revisit, opts ...coretest.Option) *core.Snapshot {
	edit := func(u *core.UnitView) {
		u.Flow.Engine.Revisit = rv
		if rv != nil && rv.Key != "" {
			at := rv.At
			u.Flow.NextLook = &at
		}
	}
	all := []coretest.Option{
		coretest.WithProjectView(func(p *core.ProjectView) { p.Policy.Loops.ScheduledResumes = limit }),
		coretest.WithTask(task, flow.TaskAwaitingUnits),
		coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task), edit),
		coretest.WithSession(engSession, port.SessionKindEngineer, unitObject),
		coretest.WithSessionRun(engSession, engRun, func(r *core.RunView) {
			r.StartedAt = now.Add(-3 * time.Hour)
			r.Ended = true
		}),
	}
	return coretest.NewSnapshot(project, now, append(all, opts...)...)
}

// laterRun makes the engineer's latest run the one started at at.
func laterRun(at time.Time, ended bool) coretest.Option {
	return coretest.WithSessionRun(engSession, engRun2, func(r *core.RunView) {
		r.StartedAt = at
		r.Ended = ended
	})
}

// submitted gives the unit a submission that was registered at at and
// is no longer valid.
func submittedAt(id ids.SubmissionID, at time.Time) coretest.Option {
	return func(s *core.Snapshot) {
		l := &s.Units[unit].Ledger
		l.Submissions = append(l.Submissions, port.Submission{ID: id, PlanVersion: 1, RegisteredAt: at})
	}
}

func lookResult(at time.Time) core.Input {
	return coretest.Run(project, now, engRun, engSession, "", &kinds.EngineerRevisit{At: at, Observed: "build running"})
}

func fire(key string, due time.Time) core.Input {
	return coretest.Timer(core.InputTimerRevisit, project, due, key, unitObject)
}

// decideRow runs the rule of the input in the unit's state and checks the
// plan is valid and is the verdict of the row.
func decideRow(t *testing.T, s *core.Snapshot, input core.TableInput, in core.Input, row string, verdict core.Verdict) core.Plan {
	t.Helper()
	state, err := s.UnitState(unit)
	if err != nil {
		t.Fatalf("UnitState: %v", err)
	}
	e, ok := rules(t).Units.Lookup(input, state)
	if !ok || e.Rule == nil {
		t.Fatalf("no rule for %s in %s", input, state)
	}
	p := e.Rule(s, in, unitObject)
	if err := p.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if p.Row != row || p.Verdict != verdict {
		t.Fatalf("plan is %s of %q (%+v), want %s of %q", p.Verdict, p.Row, p.Stall, verdict, row)
	}
	return p
}

// revisitOf returns the look the plan writes to the unit's engine record.
func revisitOf(t *testing.T, flows []core.FlowWrite) core.Revisit {
	t.Helper()
	for _, w := range flows {
		if r, ok := w.(core.EngineRecordWrite); ok {
			if r.Record.Revisit == nil {
				t.Fatalf("the engine record is written without a look")
			}
			return *r.Record.Revisit
		}
	}
	t.Fatalf("no write of the engine record in %+v", flows)
	return core.Revisit{}
}

func timers(flows []core.FlowWrite) []core.TimerWrite {
	var out []core.TimerWrite
	for _, w := range flows {
		if x, ok := w.(core.TimerWrite); ok {
			out = append(out, x)
		}
	}
	return out
}

func noItems(t *testing.T, flows []core.FlowWrite) {
	t.Helper()
	for _, w := range flows {
		if i, ok := w.(core.EngineerItemWrite); ok {
			t.Errorf("the plan hands the engineer %s", i.Item.Kind)
		}
	}
}

func lookItems(flows []core.FlowWrite) int {
	n := 0
	for _, w := range flows {
		if i, ok := w.(core.EngineerItemWrite); ok && i.Item.Kind == flow.EngineerItemScheduledLook && !i.Removed {
			n++
		}
	}
	return n
}

func TestRevisitSchedules(t *testing.T) {
	first := now.Add(-time.Hour)
	at := now.Add(2 * time.Hour)
	s := implementing(3, &core.Revisit{Resumes: 1, First: first})
	p := decideRow(t, s, "到点再看", lookResult(at), rowLook, core.VerdictApply)
	ledger, flows := resolve(t, p)
	if len(ledger) != 0 {
		t.Errorf("ledger writes %+v, want none", ledger)
	}
	ts := timers(flows)
	if len(ts) != 1 {
		t.Fatalf("timer writes %+v, want one", ts)
	}
	w := ts[0]
	if w.Key != lookKey || w.Kind != core.InputTimerRevisit || w.Object != unitObject || !w.At.Equal(at) || w.Cancelled {
		t.Errorf("timer write %+v, want key %s of kind timer-revisit about the unit at %v", w, lookKey, at)
	}
	var payload struct{ Observed string }
	if err := json.Unmarshal(w.Payload, &payload); err != nil || payload.Observed != "build running" {
		t.Errorf("timer payload %s: %v, want what the engineer observed", w.Payload, err)
	}
	want := core.Revisit{Key: lookKey, At: at, Run: engRun, Resumes: 1, First: first}
	if got := revisitOf(t, flows); got != want {
		t.Errorf("look %+v, want %+v", got, want)
	}
	noItems(t, flows)
}

func TestRevisitPastTime(t *testing.T) {
	at := now.Add(-time.Minute)
	p := decideRow(t, implementing(3, nil), "到点再看", lookResult(at), rowLook, core.VerdictApply)
	_, flows := resolve(t, p)
	if n := lookItems(flows); n != 1 {
		t.Errorf("%d looks handed to the engineer, want one", n)
	}
	if ts := timers(flows); len(ts) != 0 {
		t.Errorf("timer writes %+v for a time that has passed", ts)
	}
	want := core.Revisit{At: at, Run: engRun, Resumes: 1, First: now}
	if got := revisitOf(t, flows); got != want {
		t.Errorf("look %+v, want %+v counted once", got, want)
	}
}

func TestRevisitLimitRaisesPending(t *testing.T) {
	first := now.Add(-2 * time.Hour)
	at := now.Add(time.Hour)
	s := implementing(3, &core.Revisit{Resumes: 3, First: first})
	p := decideRow(t, s, "到点再看", lookResult(at), rowLook, core.VerdictApply)
	ledger, flows := resolve(t, p)
	if len(ledger) != 2 {
		t.Fatalf("ledger writes %+v, want the pending item and the hold", ledger)
	}
	raise, ok := ledger[0].(port.RaisePending)
	if !ok || raise.Subject.Item != unit || raise.Subject.Project != project || raise.Stops != port.PendingStopsItem {
		t.Fatalf("first write %+v, want a pending item about the unit that stops it", ledger[0])
	}
	if len(raise.Options) != 2 || raise.Options[0] != review.ChoiceContinue || raise.Options[1] != review.ChoiceStop {
		t.Errorf("options %v, want the two choices", raise.Options)
	}
	for _, want := range []string{"3", "2h0m0s"} {
		if !strings.Contains(raise.Question+raise.Background, want) {
			t.Errorf("the pending item does not say %q: %q %q", want, raise.Question, raise.Background)
		}
	}
	hold, ok := ledger[1].(port.PlaceHold)
	if !ok || hold.Item != unit || hold.Reason != string(flow.HoldAwaitingPending) || hold.Awaiting.Pending != "pending-0" {
		t.Errorf("second write %+v, want a hold awaiting the pending item", ledger[1])
	}
	want := core.Revisit{At: at, Run: engRun, Resumes: 3, First: first, Pending: "pending-0"}
	if got := revisitOf(t, flows); got != want {
		t.Errorf("look %+v, want %+v", got, want)
	}
	if ts := timers(flows); len(ts) != 0 {
		t.Errorf("timer writes %+v at the limit", ts)
	}
	noItems(t, flows)
}

func TestRevisitCancelsStaleTimer(t *testing.T) {
	stale := &core.Revisit{Key: lookKey, At: now.Add(time.Hour), Run: engRun2, Resumes: 3, First: now.Add(-time.Hour)}
	for name, at := range map[string]time.Time{"limit": now.Add(time.Hour), "past": now.Add(-time.Minute)} {
		t.Run(name, func(t *testing.T) {
			limit := 3
			if name == "past" {
				limit = 9
			}
			s := implementing(limit, stale, laterRun(now.Add(-time.Hour), true))
			p := decideRow(t, s, "到点再看", lookResult(at), rowLook, core.VerdictApply)
			_, flows := resolve(t, p)
			ts := timers(flows)
			if len(ts) != 1 || ts[0].Key != lookKey || !ts[0].Cancelled {
				t.Errorf("timer writes %+v, want the old entry cancelled", ts)
			}
			if got := revisitOf(t, flows); got.Key != "" {
				t.Errorf("the look keeps the key %q of a cancelled entry", got.Key)
			}
		})
	}
}

func TestRevisitFireCounts(t *testing.T) {
	for name, tc := range map[string]struct {
		resumes int
		first   time.Time
		want    core.Revisit
	}{
		"first": {0, time.Time{}, core.Revisit{At: dueAt, Run: engRun, Resumes: 1, First: dueAt}},
		"later": {2, now.Add(-5 * time.Hour), core.Revisit{At: dueAt, Run: engRun, Resumes: 3, First: now.Add(-5 * time.Hour)}},
	} {
		t.Run(name, func(t *testing.T) {
			rv := &core.Revisit{Key: lookKey, At: dueAt, Run: engRun, Resumes: tc.resumes, First: tc.first}
			s := implementing(5, rv)
			p := decideRow(t, s, "到点恢复", fire(lookKey, dueAt), rowResume, core.VerdictApply)
			ledger, flows := resolve(t, p)
			if len(ledger) != 0 {
				t.Errorf("ledger writes %+v, want none", ledger)
			}
			if n := lookItems(flows); n != 1 {
				t.Errorf("%d looks handed to the engineer, want one", n)
			}
			if got := revisitOf(t, flows); got != tc.want {
				t.Errorf("look %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestRevisitFireVoid(t *testing.T) {
	valid := core.Revisit{Key: lookKey, At: dueAt, Run: engRun}
	for name, tc := range map[string]struct {
		rv   *core.Revisit
		in   core.Input
		opts []coretest.Option
	}{
		"key differs":      {&valid, fire("revisit/other", dueAt), nil},
		"time differs":     {&valid, fire(lookKey, dueAt.Add(time.Second)), nil},
		"look taken":       {&core.Revisit{At: dueAt, Run: engRun, Resumes: 1}, fire(lookKey, dueAt), nil},
		"no look":          {nil, fire(lookKey, dueAt), nil},
		"run resumed":      {&valid, fire(lookKey, dueAt), []coretest.Option{laterRun(now.Add(-time.Hour), false)}},
		"resumed and done": {&valid, fire(lookKey, dueAt), []coretest.Option{laterRun(now.Add(-time.Hour), true)}},
	} {
		t.Run(name, func(t *testing.T) {
			s := implementing(5, tc.rv, tc.opts...)
			p := decideRow(t, s, "到点恢复", tc.in, rowResume, core.VerdictDiscard)
			if len(p.Flow)+len(p.Ledger)+len(p.Actions) != 0 {
				t.Errorf("a void look writes %+v", p)
			}
		})
	}
	t.Run("an earlier run of another session does not void it", func(t *testing.T) {
		old := ids.SessionID("0190a0b2-0000-7000-8000-000000000e18")
		older := coretest.WithSessionRun(old, "0190a0b2-0000-7000-8000-000000000e19", func(r *core.RunView) {
			r.StartedAt = now.Add(-10 * time.Hour)
			r.Ended = true
		})
		s := implementing(5, &valid, coretest.WithSession(old, port.SessionKindEngineer, unitObject), older)
		decideRow(t, s, "到点恢复", fire(lookKey, dueAt), rowResume, core.VerdictApply)
	})
}

func TestRevisitCountRestartsAfterSubmission(t *testing.T) {
	counted := &core.Revisit{Run: engRun, Resumes: 3, First: now.Add(-5 * time.Hour), Submission: coretest.Submission}
	fresh := submittedAt(otherSubmit, now.Add(-4*time.Hour))
	t.Run("the look at the old count goes to the user", func(t *testing.T) {
		s := implementing(3, counted, submittedAt(coretest.Submission, now.Add(-6*time.Hour)))
		p := decideRow(t, s, "到点再看", lookResult(now.Add(time.Hour)), rowLook, core.VerdictApply)
		ledger, _ := resolve(t, p)
		if len(ledger) != 2 {
			t.Errorf("ledger writes %+v, want the pending item and the hold", ledger)
		}
	})
	t.Run("a look after a later submission schedules", func(t *testing.T) {
		s := implementing(3, counted, submittedAt(coretest.Submission, now.Add(-6*time.Hour)), fresh)
		p := decideRow(t, s, "到点再看", lookResult(now.Add(time.Hour)), rowLook, core.VerdictApply)
		ledger, flows := resolve(t, p)
		if len(ledger) != 0 || len(timers(flows)) != 1 {
			t.Errorf("writes %+v %+v, want a timer and no pending item", ledger, flows)
		}
		got := revisitOf(t, flows)
		if got.Resumes != 0 || !got.First.IsZero() || got.Submission != otherSubmit {
			t.Errorf("look %+v, want the count started over on the later submission", got)
		}
	})
	t.Run("a fire after a later submission counts one", func(t *testing.T) {
		rv := *counted
		rv.Key, rv.At = lookKey, dueAt
		s := implementing(3, &rv, submittedAt(coretest.Submission, now.Add(-6*time.Hour)), fresh)
		p := decideRow(t, s, "到点恢复", fire(lookKey, dueAt), rowResume, core.VerdictApply)
		_, flows := resolve(t, p)
		got := revisitOf(t, flows)
		if got.Resumes != 1 || !got.First.Equal(dueAt) || got.Submission != otherSubmit {
			t.Errorf("look %+v, want one resume counted on the later submission", got)
		}
	})
}

// atLimit is a unit whose look was held at the limit: the pending item and
// the hold that waits for it.
func atLimit(at time.Time, opts ...coretest.Option) *core.Snapshot {
	rv := &core.Revisit{At: at, Run: engRun, Resumes: 3, First: now.Add(-2 * time.Hour), Pending: limitPend}
	hold := func(s *core.Snapshot) {
		l := &s.Units[unit].Ledger
		l.Holds = append(l.Holds, port.Hold{
			ID: pendHold, Item: unit, Reason: string(flow.HoldAwaitingPending),
			Awaiting: port.HoldAwaiting{Pending: limitPend},
		})
	}
	return implementing(3, rv, append([]coretest.Option{hold}, opts...)...)
}

func answerInput() core.Input {
	return coretest.Control(project, now, "answer-1", flow.AnswerPending{Pending: limitPend, Choice: review.ChoiceContinue})
}

func TestRevisitAnswered(t *testing.T) {
	answer := func(t *testing.T, s *core.Snapshot, a flow.AnswerPending) (core.Plan, bool) {
		t.Helper()
		p, ok := review.RevisitAnswered(s, answerInput(), unit, a)
		if ok {
			if err := p.Validate(); err != nil {
				t.Fatalf("Validate: %v", err)
			}
			if p.Row != rowAnswer || p.Verdict != core.VerdictApply {
				t.Fatalf("plan is %s of %q, want an application of %q", p.Verdict, p.Row, rowAnswer)
			}
		}
		return p, ok
	}
	cont := flow.AnswerPending{Pending: limitPend, Choice: review.ChoiceContinue}
	released := func(t *testing.T, p core.Plan) {
		t.Helper()
		n := 0
		for _, w := range p.Ledger {
			if r, ok := w.(port.ReleaseHold); ok && r.Hold == pendHold {
				n++
			}
		}
		if n != 1 {
			t.Errorf("%d releases of the hold, want one: %+v", n, p.Ledger)
		}
	}
	t.Run("continue with the time ahead", func(t *testing.T) {
		at := now.Add(time.Hour)
		p, ok := answer(t, atLimit(at), cont)
		if !ok {
			t.Fatal("the answer is not taken")
		}
		released(t, p)
		_, flows := resolve(t, p)
		ts := timers(flows)
		if len(ts) != 1 || ts[0].Key != lookKey || !ts[0].At.Equal(at) || ts[0].Cancelled {
			t.Errorf("timer writes %+v, want the look scheduled again at %v", ts, at)
		}
		want := core.Revisit{Key: lookKey, At: at, Run: engRun}
		if got := revisitOf(t, flows); got != want {
			t.Errorf("look %+v, want %+v with the count started over", got, want)
		}
	})
	t.Run("continue with the time passed", func(t *testing.T) {
		at := now.Add(-time.Hour)
		p, ok := answer(t, atLimit(at), cont)
		if !ok {
			t.Fatal("the answer is not taken")
		}
		released(t, p)
		_, flows := resolve(t, p)
		if n := lookItems(flows); n != 1 || len(timers(flows)) != 0 {
			t.Errorf("writes %+v, want the look handed to the engineer at once", flows)
		}
		want := core.Revisit{At: at, Run: engRun, Resumes: 1, First: now}
		if got := revisitOf(t, flows); got != want {
			t.Errorf("look %+v, want %+v", got, want)
		}
	})
	t.Run("continue when the engineer ran since", func(t *testing.T) {
		p, ok := answer(t, atLimit(now.Add(time.Hour), laterRun(now.Add(-time.Minute), true)), cont)
		if !ok {
			t.Fatal("the answer is not taken")
		}
		released(t, p)
		_, flows := resolve(t, p)
		if len(timers(flows)) != 0 || lookItems(flows) != 0 {
			t.Errorf("writes %+v, want no look for a run that was voided", flows)
		}
		if got := revisitOf(t, flows); got.Resumes != 0 || got.Pending != "" || got.Key != "" {
			t.Errorf("look %+v, want the count started over", got)
		}
	})
	t.Run("another choice", func(t *testing.T) {
		if p, ok := review.RevisitAnswered(atLimit(now), answerInput(), unit, flow.AnswerPending{Pending: limitPend, Choice: review.ChoiceStop}); ok {
			t.Errorf("the answer to stop is taken: %+v", p)
		}
	})
	t.Run("another pending item", func(t *testing.T) {
		if p, ok := review.RevisitAnswered(atLimit(now), answerInput(), unit, flow.AnswerPending{Pending: "other", Choice: review.ChoiceContinue}); ok {
			t.Errorf("the answer to another item is taken: %+v", p)
		}
	})
	t.Run("a unit with no limit reached", func(t *testing.T) {
		if p, ok := review.RevisitAnswered(implementing(3, nil), answerInput(), unit, cont); ok {
			t.Errorf("the answer is taken: %+v", p)
		}
	})
}

func TestLook(t *testing.T) {
	at := now.Add(time.Hour)
	valid := &core.Revisit{Key: lookKey, At: at, Run: engRun}
	if got, ok := review.Look(implementing(3, valid), unit); !ok || !got.Equal(at) {
		t.Errorf("Look = %v, %v; want %v", got, ok, at)
	}
	for name, s := range map[string]*core.Snapshot{
		"no look":      implementing(3, nil),
		"taken":        implementing(3, &core.Revisit{At: at, Run: engRun}),
		"resumed":      implementing(3, valid, laterRun(now.Add(-time.Minute), false)),
		"not building": coretest.NewSnapshot(project, now, coretest.WithTask(task, flow.TaskAwaitingUnits), coretest.WithUnit(unit, flow.UnitInReview, coretest.OfTask(task), func(u *core.UnitView) { u.Flow.Engine.Revisit = valid })),
	} {
		if got, ok := review.Look(s, unit); ok {
			t.Errorf("%s: Look = %v, want none", name, got)
		}
	}
}

func TestRevisitFireLate(t *testing.T) {
	for _, state := range []flow.UnitState{
		flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport, flow.UnitEnded,
	} {
		t.Run(string(state), func(t *testing.T) {
			s := coretest.NewSnapshot(project, now, coretest.WithTask(task, flow.TaskAwaitingUnits),
				coretest.WithUnit(unit, state, coretest.OfTask(task), func(u *core.UnitView) {
					u.Flow.Engine.Revisit = &core.Revisit{Key: lookKey, At: dueAt, Run: engRun}
				}))
			p := decideRow(t, s, "到点恢复", fire(lookKey, dueAt), rowResumeLate, core.VerdictDiscard)
			if len(p.Flow)+len(p.Ledger)+len(p.Actions) != 0 {
				t.Errorf("a late look writes %+v", p)
			}
		})
	}
}

func TestSharedRowsRegistered(t *testing.T) {
	r := rules(t)
	cell := func(input core.TableInput, state flow.UnitState, where core.Where, row string) {
		t.Helper()
		e, ok := r.Units.Lookup(input, state)
		if !ok || e.Where != where || e.Row != row {
			t.Errorf("cell (%s, %s) is %+v, %v; want %s of %q", input, state, e, ok, where, row)
		}
	}
	for _, in := range []core.TableInput{"可以送审或报告", "需要 worktree", "到点再看"} {
		for _, s := range []flow.UnitState{flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport} {
			cell(in, s, core.WhereImpossible, rowLookImpos)
		}
	}
	cell("到点再看", flow.UnitImplementing, core.WhereOwn, rowLook)
	cell("到点恢复", flow.UnitImplementing, core.WhereOwn, rowResume)
	for _, s := range []flow.UnitState{flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport, flow.UnitEnded} {
		cell("到点恢复", s, core.WhereLate, rowResumeLate)
	}
	// The two rows over many inputs belong to the unit that handles the
	// end of sessions, and must not be registered twice.
	for _, s := range []flow.UnitState{flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart} {
		for _, in := range []core.TableInput{"到点再看", "到点恢复"} {
			if _, ok := r.Units.Lookup(in, s); ok {
				t.Errorf("cell (%s, %s) is registered here", in, s)
			}
		}
	}
	if _, ok := r.Units.Lookup("到点再看", flow.UnitEnded); ok {
		t.Errorf("cell (到点再看, %s) is registered here", flow.UnitEnded)
	}
}
