package sessions_test

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch"
	"github.com/wangzw/deepflow/internal/flow/decide/sessions"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	engineerSession  ids.SessionID = "0190a0b2-0000-7000-8000-000000000e11"
	reviewSession    ids.SessionID = "0190a0b2-0000-7000-8000-000000000e12"
	architectSession ids.SessionID = "0190a0b2-0000-7000-8000-000000000e13"
	endedRun         ids.RunID     = "0190a0b2-0000-7000-8000-000000000e14"
	invalidLimit                   = 3
)

const (
	inStopped core.TableInput = "已经停下"
	inInvalid core.TableInput = "没有合法的结果"
)

var (
	running = []flow.UnitState{
		flow.UnitImplementing, flow.UnitInReview, flow.UnitApproved,
		flow.UnitOnTrain, flow.UnitHandlingTrainReport,
	}
	notStarted = []flow.UnitState{flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart}
	lateInputs = []core.TableInput{
		"可以送审或报告", "需要 worktree", "到点再看", "工作分支不在了", "送审核对的结果",
		"做不下去", "等答复", "机械修正或实质问题", "修正导出", "机械修正核对的结论",
		"重审的结论", "已经停下", "没有合法的结果", "凭证取不到而没有启动",
	}
	impossibleInputs = []core.TableInput{
		"可以送审或报告", "需要 worktree", "到点再看", "到点恢复", "做不下去", "等答复",
		"已经停下", "没有合法的结果", "凭证取不到而没有启动", "engineer 的提问",
		"对 engineer 提问的答复", "engineer 的待定事项和用户的答复", "运行没有输出或不肯停下",
	}
)

var (
	rowStopped    = "design-flow#各状态通用的规定|已经停下"
	rowInvalid    = "design-flow#各状态通用的规定|没有合法的结果"
	rowLate       = "design-flow#迟到或重复的输入|" + join(lateInputs)
	rowImpossible = "design-flow#不会出现的输入|" + join(impossibleInputs)
)

func join(inputs []core.TableInput) string {
	texts := make([]string, len(inputs))
	for i, in := range inputs {
		texts[i] = string(in)
	}
	return strings.Join(texts, "、")
}

func registered(t *testing.T) *core.Rules {
	t.Helper()
	r := &core.Rules{}
	if err := sessions.Register(r); err != nil {
		t.Fatalf("Register: %v", err)
	}
	return r
}

func counted(n int) func(*core.SessionView) {
	return func(v *core.SessionView) { v.InvalidRuns = n }
}

func ended(v *core.SessionView) { v.Ended = true }

// unitIn returns a snapshot of the unit in state with its engineer and review
// sessions, both counting invalid runs in a row, and the limit invalidLimit.
func unitIn(state flow.UnitState, invalid int, opts ...coretest.Option) *core.Snapshot {
	base := []coretest.Option{
		coretest.WithUnit(unit, state),
		coretest.WithProjectView(func(p *core.ProjectView) { p.Policy.Loops.InvalidResults = invalidLimit }),
		coretest.WithSession(engineerSession, port.SessionKindEngineer, unitObj, counted(invalid)),
		coretest.WithSession(reviewSession, port.SessionKindReviewer, unitObj, counted(invalid)),
	}
	return coretest.NewSnapshot(project, now, append(base, opts...)...)
}

// workWaiting leaves an unfinished-work item for the unit's engineer.
func workWaiting(u *core.UnitView) {
	u.Flow.ForEngineer = append(u.Flow.ForEngineer, core.EngineerItem{
		Kind: flow.EngineerItemWorkUnfinished, Since: now.Add(-time.Hour),
	})
}

func runOutcome(session ids.SessionID, o port.Outcome) core.Input {
	p := core.RunInput{Run: endedRun, Session: session, Outcome: o}
	return core.Input{Kind: core.InputRunOutcome, Identity: p.Identity(), Project: project, At: now, Payload: p}
}

func registerUnit(t *testing.T, r *core.Rules, s *core.Snapshot, in core.Input, input core.TableInput) core.Plan {
	t.Helper()
	p, err := r.Register(s, in, core.Route{Table: core.TableUnits, Input: input, Object: unitObj})
	if err != nil {
		t.Fatalf("Register %s: %v", input, err)
	}
	return p
}

func workLeft() core.FlowWrite {
	return core.EngineerItemWrite{Unit: unit, Item: core.EngineerItem{Kind: flow.EngineerItemWorkUnfinished, Since: now}}
}

func atLimit(n int) core.FlowWrite {
	return core.StallWrite{
		Kind: flow.StallNoValidResult, Object: unitObj, Run: endedRun,
		Detail: strconv.Itoa(n) + " runs in a row without a valid result",
	}
}

func writes(ws ...[]core.FlowWrite) []core.FlowWrite {
	var out []core.FlowWrite
	for _, w := range ws {
		out = append(out, w...)
	}
	return out
}

func samePlan(t *testing.T, got, want core.Plan) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("plan\n got %+v\nwant %+v", got, want)
	}
}

// TestUnitRowsCells checks that Register registers exactly the cells of the four rows, with
// their designations and rows, and refuses to register them twice.
func TestUnitRowsCells(t *testing.T) {
	r := registered(t)
	want := map[core.UnitCell]core.RuleEntry{}
	for _, s := range running {
		want[core.UnitCell{Input: inStopped, State: s}] = core.RuleEntry{Where: core.WhereGeneral, Row: rowStopped}
		want[core.UnitCell{Input: inInvalid, State: s}] = core.RuleEntry{Where: core.WhereGeneral, Row: rowInvalid}
	}
	for _, in := range lateInputs {
		want[core.UnitCell{Input: in, State: flow.UnitEnded}] = core.RuleEntry{Where: core.WhereLate, Row: rowLate}
	}
	for _, in := range impossibleInputs {
		for _, s := range notStarted {
			want[core.UnitCell{Input: in, State: s}] = core.RuleEntry{Where: core.WhereImpossible, Row: rowImpossible}
		}
	}
	cells := r.Units.Cells()
	if len(cells) != len(want) {
		t.Errorf("%d unit cells registered, want %d", len(cells), len(want))
	}
	for _, c := range cells {
		e, _ := r.Units.Lookup(c.Input, c.State)
		w, ok := want[c]
		switch {
		case !ok:
			t.Errorf("cell %s/%s registered", c.Input, c.State)
		case e.Where != w.Where || e.Row != w.Row || (e.Rule == nil) != (w.Where == core.WhereImpossible):
			t.Errorf("cell %s/%s: %s %q rule %v, want %s %q", c.Input, c.State, e.Where, e.Row, e.Rule != nil, w.Where, w.Row)
		}
	}
	for _, rs := range []int{len(r.Tasks.Cells()), len(r.Reports.Cells()), len(r.Dispatcher.Cells()), len(r.Faults.Cells())} {
		if rs != 0 {
			t.Errorf("a rule outside the unit table is registered")
		}
	}
	if err := sessions.Register(r); !errors.Is(err, core.ErrDuplicate) {
		t.Errorf("second Register: %v, want ErrDuplicate", err)
	}
}

// TestUnitRowsStoppedEngineer checks that a stopped engineer run leaves the work for
// the next resume and clears the run's stalls, in every state of the row.
func TestUnitRowsStoppedEngineer(t *testing.T) {
	r := registered(t)
	stopped := runOutcome(engineerSession, port.Outcome{Kind: port.OutcomeStopped})
	for _, state := range running {
		t.Run(string(state), func(t *testing.T) {
			got := registerUnit(t, r, unitIn(state, 0), stopped, inStopped)
			samePlan(t, got, core.Plan{
				Row: rowStopped, Verdict: core.VerdictApply,
				Flow: writes([]core.FlowWrite{workLeft()}, core.RunStallsCleared(unitObj, endedRun)),
			})
		})
	}
}

// TestUnitRowsStoppedReview checks that a review run stopped without a conclusion ends
// its session and clears the run's stalls, in every state of the row.
func TestUnitRowsStoppedReview(t *testing.T) {
	r := registered(t)
	stopped := runOutcome(reviewSession, port.Outcome{Kind: port.OutcomeStopped})
	for _, state := range running {
		t.Run(string(state), func(t *testing.T) {
			got := registerUnit(t, r, unitIn(state, 0), stopped, inStopped)
			samePlan(t, got, core.Plan{
				Row: rowStopped, Verdict: core.VerdictApply,
				Flow:    core.RunStallsCleared(unitObj, endedRun),
				Actions: []core.Action{core.EndSessionAction(project, reviewSession)},
			})
			if a := got.Actions; len(a) == 1 && a[0].Object.ID != string(reviewSession) {
				t.Errorf("end action about %s, want the review session %s", a[0].Object.ID, reviewSession)
			}
		})
	}
}

// TestUnitRowsWorkNotLeftTwice checks that the work is not left a second time while
// an unfinished-work item waits.
func TestUnitRowsWorkNotLeftTwice(t *testing.T) {
	r := registered(t)
	for _, c := range []struct {
		input core.TableInput
		kind  port.OutcomeKind
	}{
		{inStopped, port.OutcomeStopped},
		{inInvalid, port.OutcomeNoResult},
		{inInvalid, port.OutcomeServerError},
	} {
		t.Run(string(c.kind), func(t *testing.T) {
			s := unitIn(flow.UnitImplementing, 1, coretest.WithUnit(unit, flow.UnitImplementing, workWaiting))
			got := registerUnit(t, r, s, runOutcome(engineerSession, port.Outcome{Kind: c.kind}), c.input)
			if slices.ContainsFunc(got.Flow, func(w core.FlowWrite) bool { _, ok := w.(core.EngineerItemWrite); return ok }) {
				t.Errorf("flow writes %+v add a second unfinished-work item", got.Flow)
			}
		})
	}
}

// TestUnitRowsStoppedReviewSessionEnded checks that a stopped run of a review session
// that has already ended records no second end.
func TestUnitRowsStoppedReviewSessionEnded(t *testing.T) {
	r := registered(t)
	s := unitIn(flow.UnitInReview, 0, coretest.WithSession(reviewSession, port.SessionKindReviewer, unitObj, ended))
	got := registerUnit(t, r, s, runOutcome(reviewSession, port.Outcome{Kind: port.OutcomeStopped}), inStopped)
	samePlan(t, got, core.Plan{Row: rowStopped, Verdict: core.VerdictApply, Flow: core.RunStallsCleared(unitObj, endedRun)})
}

// stoppedWith returns the input of a run of session that stopped carrying
// the valid result res.
func stoppedWith(t *testing.T, session ids.SessionID, res kinds.Result) core.Input {
	t.Helper()
	raw, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("result of kind %s: %v", res.ResultKind(), err)
	}
	in := runOutcome(session, port.Outcome{Kind: port.OutcomeStopped, Result: &port.Result{Kind: string(res.ResultKind()), Raw: raw}})
	p := in.Payload.(core.RunInput)
	p.Result = res
	in.Payload = p
	if err := in.Validate(); err != nil {
		t.Fatalf("input: %v", err)
	}
	return in
}

// TestUnitRowsStoppedWithResult checks that for an engineer or review run
// that stopped carrying a valid result, whose items their own rows handle,
// the row only clears the run's stalls: it leaves no work and ends no
// session, in every state of the row.
func TestUnitRowsStoppedWithResult(t *testing.T) {
	r := registered(t)
	for _, c := range []struct {
		session ids.SessionID
		result  kinds.Result
	}{
		{engineerSession, &kinds.EngineerSubmit{}},
		{reviewSession, &kinds.ReviewerApprove{}},
	} {
		in := stoppedWith(t, c.session, c.result)
		for _, state := range running {
			t.Run(string(c.result.ResultKind())+"/"+string(state), func(t *testing.T) {
				got := registerUnit(t, r, unitIn(state, 0), in, inStopped)
				samePlan(t, got, core.Plan{Row: rowStopped, Verdict: core.VerdictApply, Flow: core.RunStallsCleared(unitObj, endedRun)})
			})
		}
	}
}

// TestUnitRowsInvalid checks row 没有合法的结果 for each outcome, role and count against
// the limit, in every state of the row.
func TestUnitRowsInvalid(t *testing.T) {
	r := registered(t)
	cleared := core.RunStallsCleared(unitObj, endedRun)
	lostUnconfirmed := port.Outcome{Kind: port.OutcomeLost, NeverConfirmedStarted: true}
	for _, c := range []struct {
		name    string
		session ids.SessionID
		outcome port.Outcome
		invalid int
		want    []core.FlowWrite
	}{
		{"engineer no result under the limit", engineerSession, port.Outcome{Kind: port.OutcomeNoResult}, 1, writes([]core.FlowWrite{workLeft()}, cleared)},
		{"engineer invalid result under the limit", engineerSession, port.Outcome{Kind: port.OutcomeInvalidResult}, 2, writes([]core.FlowWrite{workLeft()}, cleared)},
		{"engineer lost under the limit", engineerSession, port.Outcome{Kind: port.OutcomeLost}, 2, writes([]core.FlowWrite{workLeft()}, cleared)},
		{"engineer no result at the limit", engineerSession, port.Outcome{Kind: port.OutcomeNoResult}, 3, writes([]core.FlowWrite{atLimit(3)}, cleared)},
		{"engineer invalid result past the limit", engineerSession, port.Outcome{Kind: port.OutcomeInvalidResult}, 4, writes([]core.FlowWrite{atLimit(4)}, cleared)},
		{"engineer lost at the limit", engineerSession, port.Outcome{Kind: port.OutcomeLost}, 3, writes([]core.FlowWrite{atLimit(3)}, cleared)},
		{"engineer lost never confirmed", engineerSession, lostUnconfirmed, 3, writes([]core.FlowWrite{workLeft()}, cleared)},
		{"engineer server error", engineerSession, port.Outcome{Kind: port.OutcomeServerError}, 3, writes([]core.FlowWrite{workLeft()}, cleared)},
		{"review no result under the limit", reviewSession, port.Outcome{Kind: port.OutcomeNoResult}, 2, cleared},
		{"review invalid result at the limit", reviewSession, port.Outcome{Kind: port.OutcomeInvalidResult}, 3, writes([]core.FlowWrite{atLimit(3)}, cleared)},
		{"review lost never confirmed", reviewSession, lostUnconfirmed, 3, cleared},
		{"review server error", reviewSession, port.Outcome{Kind: port.OutcomeServerError}, 3, cleared},
		{"engineer login expired", engineerSession, port.Outcome{Kind: port.OutcomeLoginExpired}, 3, []core.FlowWrite{workLeft()}},
		{"engineer rate limited", engineerSession, port.Outcome{Kind: port.OutcomeRateLimited}, 0, []core.FlowWrite{workLeft()}},
		{"review login expired", reviewSession, port.Outcome{Kind: port.OutcomeLoginExpired}, 3, nil},
	} {
		for _, state := range running {
			t.Run(c.name+"/"+string(state), func(t *testing.T) {
				got := registerUnit(t, r, unitIn(state, c.invalid), runOutcome(c.session, c.outcome), inInvalid)
				samePlan(t, got, core.Plan{Row: rowInvalid, Verdict: core.VerdictApply, Flow: c.want})
			})
		}
	}
}

// TestUnitRowsNotAnEngineerOrReviewRun checks that both rows stall on an input that
// is not a run of an engineer or review session the snapshot holds.
func TestUnitRowsNotAnEngineerOrReviewRun(t *testing.T) {
	r := registered(t)
	stranger := ids.SessionID("0190a0b2-0000-7000-8000-000000000e15")
	check := coretest.ActionResult(project, now, core.ActionRef{
		Kind: core.ActionCheckSubmission, Key: "check-submission/1", Object: unitObj,
	}, core.ActionOutcome{Status: core.StatusDone})
	for _, c := range []struct {
		name string
		s    *core.Snapshot
		in   core.Input
	}{
		{"session unknown", unitIn(flow.UnitImplementing, 0), runOutcome(stranger, port.Outcome{Kind: port.OutcomeNoResult})},
		{
			"architect session", unitIn(flow.UnitImplementing, 0,
				coretest.WithSession(architectSession, port.SessionKindArchitect, unitObj)),
			runOutcome(architectSession, port.Outcome{Kind: port.OutcomeNoResult}),
		},
		{"not a run outcome", unitIn(flow.UnitImplementing, 0), check},
	} {
		for _, row := range []struct {
			input core.TableInput
			text  string
		}{{inStopped, rowStopped}, {inInvalid, rowInvalid}} {
			t.Run(c.name+"/"+string(row.input), func(t *testing.T) {
				got := registerUnit(t, r, c.s, c.in, row.input)
				if got.Verdict != core.VerdictStall || got.Row != row.text || got.Stall == nil || got.Stall.Detail == "" {
					t.Errorf("plan %+v, want a stall of row %s with a detail", got, row.text)
				}
			})
		}
	}
}

// TestUnitRowsLate checks that the late row clears the stalls of a run that ends
// after its unit, ends a review session that has not ended, and discards every
// input that is not a run outcome.
func TestUnitRowsLate(t *testing.T) {
	r := registered(t)
	check := coretest.ActionResult(project, now, core.ActionRef{
		Kind: core.ActionCheckSubmission, Key: "check-submission/1", Object: unitObj,
	}, core.ActionOutcome{Status: core.StatusDone})
	discard := core.Plan{Row: rowLate, Verdict: core.VerdictDiscard}
	cleared := core.Plan{Row: rowLate, Verdict: core.VerdictApply, Flow: core.RunStallsCleared(unitObj, endedRun)}
	clearedAndEnded := cleared
	clearedAndEnded.Actions = []core.Action{core.EndSessionAction(project, reviewSession)}
	for _, c := range []struct {
		name string
		s    *core.Snapshot
		in   core.Input
		want core.Plan
	}{
		{"engineer run", unitIn(flow.UnitEnded, 0), runOutcome(engineerSession, port.Outcome{Kind: port.OutcomeNoResult}), cleared},
		{"review run", unitIn(flow.UnitEnded, 0), runOutcome(reviewSession, port.Outcome{Kind: port.OutcomeStopped}), clearedAndEnded},
		{
			"review session ended", unitIn(flow.UnitEnded, 0, coretest.WithSession(reviewSession, port.SessionKindReviewer, unitObj, ended)),
			runOutcome(reviewSession, port.Outcome{Kind: port.OutcomeStopped}), cleared,
		},
		{"session unknown", unitIn(flow.UnitEnded, 0), runOutcome("0190a0b2-0000-7000-8000-000000000e15", port.Outcome{Kind: port.OutcomeStopped}), cleared},
		{"action result", unitIn(flow.UnitEnded, 0), check, discard},
	} {
		for _, input := range lateInputs {
			t.Run(c.name+"/"+string(input), func(t *testing.T) {
				samePlan(t, registerUnit(t, r, c.s, c.in, input), c.want)
			})
		}
	}
}

// TestUnitRowsImpossible checks that the impossible row stalls in every state it
// holds.
func TestUnitRowsImpossible(t *testing.T) {
	r := registered(t)
	in := runOutcome(engineerSession, port.Outcome{Kind: port.OutcomeNoResult})
	for _, state := range notStarted {
		for _, input := range impossibleInputs {
			t.Run(string(input)+"/"+string(state), func(t *testing.T) {
				got := registerUnit(t, r, unitIn(state, 0), in, input)
				if got.Verdict != core.VerdictStall || got.Row != rowImpossible || got.Stall == nil {
					t.Errorf("plan %+v, want a stall of row %s", got, rowImpossible)
				}
			})
		}
	}
}

// TestUnitRowsLateRunClearsStalls checks that a run that ends after its unit has
// ended leaves neither the run-silent nor the run-not-stopping stall, and that
// an input that is not a run outcome is still discarded.
func TestUnitRowsLateRunClearsStalls(t *testing.T) {
	r := registered(t)
	for _, session := range []ids.SessionID{engineerSession, reviewSession} {
		for _, kind := range []flow.StallKind{flow.StallRunSilent, flow.StallRunNotStopping} {
			t.Run(string(session)+"/"+string(kind), func(t *testing.T) {
				s := unitIn(flow.UnitEnded, 0, coretest.WithStall(core.StallView{
					Kind: kind, Object: unitObj, Run: endedRun, Since: now.Add(-time.Hour),
				}))
				got := registerUnit(t, r, s, runOutcome(session, port.Outcome{Kind: port.OutcomeStopped}), "已经停下")
				if got.Verdict != core.VerdictApply {
					t.Fatalf("verdict %s, want apply: the run's %s stall stays", got.Verdict, kind)
				}
				if !slices.ContainsFunc(got.Flow, func(w core.FlowWrite) bool {
					sw, ok := w.(core.StallWrite)
					return ok && sw.Kind == kind && sw.Object == unitObj && sw.Run == endedRun && sw.Cleared
				}) {
					t.Errorf("flow writes %+v do not clear the %s stall", got.Flow, kind)
				}
			})
		}
	}
	check := coretest.ActionResult(project, now, core.ActionRef{
		Kind: core.ActionCheckSubmission, Key: "check-submission/1", Object: unitObj,
	}, core.ActionOutcome{Status: core.StatusDone})
	samePlan(t, registerUnit(t, r, unitIn(flow.UnitEnded, 0), check, "已经停下"), core.Plan{Row: rowLate, Verdict: core.VerdictDiscard})
}

// TestUnitRowsDispatchTrial checks that a run of the unit a retry dispatched
// that stopped, with or without a valid result, or ended without one lifts
// every stop whose trial it was (dispatch.Succeeded with started false),
// after what the row writes without stops, and that a login that expired or
// a rate limit lifts none.
func TestUnitRowsDispatchTrial(t *testing.T) {
	r := registered(t)
	s := unitIn(flow.UnitImplementing, 0, stopsTried(unitObj))
	both := []flow.DispatchStopReason{flow.DispatchStopSandboxBackend, flow.DispatchStopLoginExpired}
	for _, c := range []struct {
		name  string
		input core.TableInput
		in    core.Input
		want  []flow.DispatchStopReason
	}{
		{"stopped", inStopped, runOutcome(engineerSession, port.Outcome{Kind: port.OutcomeStopped}), both},
		{"stopped with a result", inStopped, stoppedWith(t, reviewSession, &kinds.ReviewerApprove{}), both},
		{"no result", inInvalid, runOutcome(engineerSession, port.Outcome{Kind: port.OutcomeNoResult}), both},
		{"server error", inInvalid, runOutcome(reviewSession, port.Outcome{Kind: port.OutcomeServerError}), both},
		{"login expired", inInvalid, runOutcome(engineerSession, port.Outcome{Kind: port.OutcomeLoginExpired}), nil},
		{"rate limited", inInvalid, runOutcome(engineerSession, port.Outcome{Kind: port.OutcomeRateLimited}), nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := registerUnit(t, r, s, c.in, c.input)
			if reasons := lifted(got.Flow); !reflect.DeepEqual(reasons, c.want) {
				t.Errorf("stops lifted %v, want %v", reasons, c.want)
			}
			want := registerUnit(t, r, unitIn(flow.UnitImplementing, 0), c.in, c.input)
			if c.want != nil {
				want.Flow = append(want.Flow, dispatch.Succeeded(s, unitObj, false)...)
			}
			samePlan(t, got, want)
		})
	}
}
