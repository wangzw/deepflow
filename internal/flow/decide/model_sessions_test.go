package decide_test

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/ledgermodel"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/decide"
	"github.com/wangzw/deepflow/internal/flow/decide/decidetest"
	"github.com/wangzw/deepflow/internal/flow/decide/sessions"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	sessionsProject ids.ProjectID = "0190a0b2-0000-7000-8000-000000000001"
	sessionsUnit    ids.ItemID    = "0190a0b2-0000-7000-8000-0000000000c1"
)

var (
	sessionsT0      = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)
	sessionsUnitRef = core.ObjectRef{Kind: core.ObjectUnit, ID: string(sessionsUnit)}
	waits           = &kinds.EngineerWait{Envelope: kinds.Envelope{Kind: kinds.KindEngineerWait}}
	approve         = &kinds.ReviewerApprove{Envelope: kinds.Envelope{Kind: kinds.KindReviewerApprove}, Submission: coretest.Submission}
)

// The rows of this package's rules the scenarios name.
const (
	sessionsRowStopped = "design-flow#各状态通用的规定|已经停下"
	rowInvalid         = "design-flow#各状态通用的规定|没有合法的结果"
	rowStart           = "design-flow#输入的清单|启动、恢复和结束会话"
)

// The rows of the stop rules that pause and resume the project, which the
// pause scenarios name.
var pauseRows = []string{
	"design-flow#各状态通用的规定|暂停和恢复项目",
	"design-flow#停下来的办法|暂停项目",
	"design-flow#停下来的办法|恢复项目",
	"design-flow#与合并列车交界的判定表|暂停、恢复一个项目",
}

// The rows and names other decision units register that the scenarios'
// inputs reach, which fixture rules stand in for.
const (
	inputReply     core.TableInput = "用户的话和对它的答复"
	inputWait      core.TableInput = "等答复"
	inputConcluded core.TableInput = "评审的结论"
	nameSend       core.TableInput = "停下的消息，中断和终止，投递"
)

// posReview is the position of 评审中|其余 in design-flow "单元的下一步".
const posReview = 21

func sessionsFixtureRow(name string) string { return "design-flow#model sessions fixture|" + name }

func sessionsMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// quietLedger is a ledger that takes no write: the ledger values stay those
// of the snapshot the world starts from.
type quietLedger struct{}

func (quietLedger) Seed(*core.Snapshot) error { return nil }

func (quietLedger) Apply(w port.LedgerWrite, _ time.Time) (port.WriteResult, []port.LedgerChange, error) {
	return port.WriteResult{}, nil, fmt.Errorf("the quiet ledger takes no write %s", w.Op())
}

func (quietLedger) Fill(*core.Snapshot) error { return nil }

func (l quietLedger) Clone() modelcheck.LedgerModel { return l }

func (quietLedger) AppendKey(buf []byte) []byte { return buf }

// sessionRules returns decide.Rules() with fixture rules on the rows of other
// decision units the scenarios reach, each added only where decide.Rules has
// no rule, a next step only at a position of "单元的下一步" that has no row:
// the next step of a unit implementing, at the first position, ahead of the
// rows registered for that state, starts its engineer when the unit never
// had one and resumes it with what there is to hand it, or when no run of it
// confirmed its start; the next step of a unit in review, at the position of
// 评审中|其余, starts a review of the valid submission when no review
// concluded and no open review session is to be resumed, and resumes the
// open one whose latest run ended without a result, with an invalid one or
// lost, or none of whose runs confirmed its start; a valid result of either
// session ends the session, the engineer's being 等答复; replies and the
// results of stop-run change nothing; an approved unit, in the row of
// "单元的下一步" that hands it to the train, and a task wait.
func sessionRules(t *testing.T) *core.Rules {
	t.Helper()
	r, err := decide.Rules()
	sessionsMust(t, err)
	end := func(row string) core.RegisterRule {
		return func(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
			p, _ := in.Payload.(core.RunInput)
			return core.Plan{Row: row, Verdict: core.VerdictApply, Actions: []core.Action{core.EndSessionAction(s.Project, p.Session)}}
		}
	}
	discard := func(row string) core.RegisterRule {
		return func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
			return core.Plan{Row: row, Verdict: core.VerdictDiscard}
		}
	}
	for _, c := range []struct {
		input core.TableInput
		state flow.UnitState
		row   string
		rule  func(row string) core.RegisterRule
	}{
		{inputReply, flow.UnitImplementing, "reply", discard},
		{inputReply, flow.UnitInReview, "reply", discard},
		{inputWait, flow.UnitImplementing, "wait", end},
		{inputConcluded, flow.UnitInReview, "concluded", end},
	} {
		if _, ok := r.Units.Lookup(c.input, c.state); ok {
			continue
		}
		row := sessionsFixtureRow(c.row)
		sessionsMust(t, r.Units.Add(c.input, c.state, core.WhereOwn, row, c.rule(row)))
	}
	if _, ok := r.Other.Lookup(nameSend); !ok {
		sessionsMust(t, r.Other.Add(nameSend, sessionsFixtureRow("stop results"), discard(sessionsFixtureRow("stop results"))))
	}
	for _, c := range []struct {
		state    flow.UnitState
		position int
		name     string
		rule     core.NextRule
	}{
		{flow.UnitImplementing, 1, "engineer", sessionsEngineerNext},
		{flow.UnitInReview, posReview, "review", reviewNext},
	} {
		if !slices.ContainsFunc(r.UnitNext.Rows(c.state), func(e core.NextRowEntry) bool { return e.Position == c.position }) {
			sessionsMust(t, r.UnitNext.Add(c.state, c.position, sessionsFixtureRow(c.name), c.rule))
		}
	}
	if err := r.UnitNext.Add(flow.UnitApproved, posApproved, sessionsFixtureRow("approved"), sessionsWait("approved")); !errors.Is(err, core.ErrDuplicate) {
		sessionsMust(t, err)
	}
	for _, st := range taskStates {
		if len(r.TaskNext.Rows(st)) == 0 {
			sessionsMust(t, r.TaskNext.Add(st, 1, sessionsFixtureRow("task"), sessionsWait("task")))
		}
	}
	return r
}

// sessionsWait is the fixture next step that waits, named name.
func sessionsWait(name string) core.NextRule {
	return func(_ *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		return core.Next{Object: o, Wait: core.WaitReason(name), Row: sessionsFixtureRow(name)}, true
	}
}

// start returns the next step that records a start of kind about o with b.
func start(s *core.Snapshot, o core.ObjectRef, kind core.ActionKind, b core.SessionBrief, row string) core.Next {
	payload, err := core.EncodeSessionBrief(b)
	if err != nil {
		panic(err)
	}
	a := core.Action{Kind: kind, Project: s.Project, Object: o, Key: s.NextAdvanceKey(kind, o), Payload: payload}
	return core.Next{Object: o, Action: &a, Row: row}
}

// sessionsEngineerNext is the fixture next step of a unit implementing.
func sessionsEngineerNext(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
	row := sessionsFixtureRow("engineer")
	u := s.Units[ids.ItemID(o.ID)]
	wait := core.Next{Object: o, Wait: "engineer", Row: row}
	if u.Flow.Advancing != nil || unitRunning(u) {
		return wait, true
	}
	b := core.SessionBrief{Purpose: core.PurposeEngineerImplement}
	id, v, open := s.SessionOf(o, port.SessionKindEngineer)
	switch {
	case open && (len(u.Flow.ForEngineer) > 0 || v.Latest == ""):
		b.Session = id
		for _, e := range u.Flow.ForEngineer {
			b.Carried = append(b.Carried, core.CarriedItem{Kind: core.CarriedEngineerItem, Engineer: e.Kind, Since: e.Since})
		}
	case open || had(s, o, port.SessionKindEngineer):
		return wait, true
	}
	return start(s, o, core.ActionStartEngineer, b, row), true
}

// reviewNext is the fixture next step of a unit in review. A review session
// whose latest run stopped is ending (已经停下), so a new review starts
// without waiting for its end.
func reviewNext(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
	row := sessionsFixtureRow("review")
	u := s.Units[ids.ItemID(o.ID)]
	wait := core.Next{Object: o, Wait: "review", Row: row}
	if u.Flow.Advancing != nil || unitRunning(u) || sessionsConcluded(s, o) {
		return wait, true
	}
	b := core.SessionBrief{Purpose: core.PurposeReview, Submission: u.Ledger.ValidSubmission}
	for _, id := range slices.Sorted(maps.Keys(s.Sessions)) {
		v := s.Sessions[id]
		if v.Role != port.SessionKindReviewer || v.Object != o || v.Ended {
			continue
		}
		switch r := s.Runs[v.Latest]; {
		case r != nil && r.Outcome == nil:
			return wait, true
		case r == nil || r.Outcome.Kind != port.OutcomeStopped:
			b.Session = id
		}
	}
	return start(s, o, core.ActionStartReview, b, row), true
}

// unitRunning reports whether u shows a run.
func unitRunning(u *core.UnitView) bool {
	return u.Flow.Run == flow.RunRunning || u.Flow.Run == flow.RunStopRequested
}

// had reports whether o ever had a session of role.
func had(s *core.Snapshot, o core.ObjectRef, role port.SessionKind) bool {
	return slices.ContainsFunc(slices.Collect(maps.Values(s.Sessions)), func(v *core.SessionView) bool {
		return v.Role == role && v.Object == o
	})
}

// sessionsConcluded reports whether a review session of o returned a
// conclusion.
func sessionsConcluded(s *core.Snapshot, o core.ObjectRef) bool {
	for _, v := range s.Sessions {
		if r := s.Runs[v.Latest]; v.Role == port.SessionKindReviewer && v.Object == o && r != nil && r.Outcome != nil && r.Outcome.Result != nil {
			return true
		}
	}
	return false
}

// sessionsResults are the valid results of the scenarios' sessions: an
// engineer waits for answers, a review approves.
func sessionsResults(_ *modelcheck.World, s modelcheck.Session) []kinds.Result {
	switch s.Role {
	case modelcheck.RoleEngineer:
		return []kinds.Result{waits}
	case modelcheck.RoleReview:
		return []kinds.Result{approve}
	}
	return nil
}

// settled is the end of the scenarios: every input processed, every action
// finished, and the unit's sessions of role ended or at their limit.
func settled(role port.SessionKind) func(*modelcheck.World) bool {
	return func(w *modelcheck.World) bool {
		if len(w.Pending) > 0 || slices.ContainsFunc(w.Actions, func(a modelcheck.ActionRecord) bool { return a.Phase != modelcheck.PhaseFinished }) {
			return false
		}
		_, _, open := w.Snapshot.SessionOf(sessionsUnitRef, role)
		return !open || core.SessionAtLimit(w.Snapshot, sessionsUnitRef, role)
	}
}

// userPause is the user pausing the project once, under the budget class
// "pause", on a world where pause holds, and resuming it, as a normal event,
// on a paused world where resume holds; a nil condition holds on any world.
func userPause(pause, resume func(*modelcheck.World) bool) func(*modelcheck.World) []modelcheck.Event {
	return func(w *modelcheck.World) []modelcheck.Event {
		c, id, class, may := flow.Control(flow.PauseProject{Project: sessionsProject}), ids.IdempotencyKey("pause"), "pause", pause
		if w.Snapshot.ProjectView.PausedSince != nil {
			c, id, class, may = flow.ResumeProject{Project: sessionsProject}, "resume", "", resume
		}
		if may != nil && !may(w) {
			return nil
		}
		in := coretest.Control(sessionsProject, w.Snapshot.Now, id, c)
		if slices.ContainsFunc(w.Pending, func(p core.Input) bool { return p.Identity == in.Identity }) {
			return nil
		}
		return []modelcheck.Event{{Label: string(c.Kind()), Class: class, Apply: func(*modelcheck.World) ([]core.Input, error) {
			return []core.Input{in}, nil
		}}}
	}
}

// startExecuting reports whether a session start is executing, begun with
// no outcome yet, and the run it began is in progress, while no input is
// pending and no other action is unfinished: one point of the start.
func startExecuting(w *modelcheck.World) bool {
	unfinished := slices.DeleteFunc(slices.Clone(w.Actions), func(r modelcheck.ActionRecord) bool { return r.Phase == modelcheck.PhaseFinished })
	return len(w.Pending) == 0 && len(w.Runs) > 0 && len(unfinished) > 0 && !slices.ContainsFunc(unfinished, func(r modelcheck.ActionRecord) bool {
		return r.Phase != modelcheck.PhaseBegun || !r.Action.Kind.Props().StartsSession
	})
}

// stillWorld reports whether w has nothing left to process, no unfinished
// action and no run in progress.
func stillWorld(w *modelcheck.World) bool { return decidetest.Settled(w) && len(w.Runs) == 0 }

// unlessPausing is sessionsResults while the user's pause is neither
// pending nor in force, and none otherwise: a run then ends only once asked
// to stop, stopped without a result.
func unlessPausing(w *modelcheck.World, s modelcheck.Session) []kinds.Result {
	pausing := slices.ContainsFunc(w.Pending, func(in core.Input) bool {
		c, ok := in.Payload.(core.ControlInput)
		return ok && c.Request.Control != nil && c.Request.Control.Kind() == flow.ControlPauseProject
	})
	if pausing || w.Snapshot.ProjectView.PausedSince != nil {
		return nil
	}
	return sessionsResults(w, s)
}

// checks are the properties the scenarios check besides the built-in ones,
// with counts of the cases each looked at, so a test can tell its scenario
// reached them.
type checks struct {
	allowed                          core.Precondition
	atLimit, stops, resends, refused int
}

// starts calls each with every session start of mv.To and its record in
// from, known false for one mv recorded, and returns the first error each
// returns.
func starts(from *modelcheck.World, mv modelcheck.Move, each func(r, was modelcheck.ActionRecord, known bool, of modelcheck.Session) error) error {
	before := map[ids.IdempotencyKey]modelcheck.ActionRecord{}
	for _, r := range from.Actions {
		before[r.Action.Key] = r
	}
	for _, r := range mv.To.Actions {
		if of, ok := modelcheck.SessionOf(r.Action); ok {
			was, known := before[r.Action.Key]
			if err := each(r, was, known, of); err != nil {
				return err
			}
		}
	}
	return nil
}

// noStartAtLimit is the property of design-flow "启动、恢复和结束会话" that a
// session at its limit of runs without a valid result is not started or
// resumed again: no move records a start of the session's role about its
// object, or begins one other than a resend, while core.SessionAtLimit holds.
func (c *checks) noStartAtLimit(from *modelcheck.World, mv modelcheck.Move) error {
	return starts(from, mv, func(r, was modelcheck.ActionRecord, known bool, of modelcheck.Session) error {
		role := of.Role.SessionKind()
		if core.SessionAtLimit(from.Snapshot, of.Object, role) {
			c.atLimit++
		}
		switch {
		case !known && core.SessionAtLimit(mv.To.Snapshot, of.Object, role):
			return fmt.Errorf("%s recorded %s about a %s session at its limit", mv.Label, r.Action.Key, role)
		case known && begins(was, r) && core.SessionAtLimit(from.Snapshot, of.Object, role):
			return fmt.Errorf("%s began %s about a %s session at its limit", mv.Label, r.Action.Key, role)
		}
		return nil
	})
}

// begins reports whether r, recorded as was before a move, began executing
// in it other than as a resend.
func begins(was, r modelcheck.ActionRecord) bool {
	return !was.Begun && r.Begun && was.Status != core.StatusStartUnknown
}

// begunAllowed is the re-check of design-flow "处理一条输入": a session start
// begins only where the precondition allows it on the state it begins from,
// the start's own unfinished record left out, and one it no longer allows
// ends not executed; a resend is not re-checked.
func (c *checks) begunAllowed(from *modelcheck.World, mv modelcheck.Move) error {
	return starts(from, mv, func(r, was modelcheck.ActionRecord, known bool, of modelcheck.Session) error {
		switch {
		case !known || was.Phase != modelcheck.PhaseRecorded:
		case begins(was, r) && !c.allowed(withoutOwn(from.Snapshot, r.Action), of.Object, r.Action.Kind):
			return fmt.Errorf("%s began %s, which the precondition refuses", mv.Label, r.Action.Key)
		case r.Phase == modelcheck.PhaseBegun && !begins(was, r):
			c.resends++
		case was.Status != core.StatusNotExecuted && r.Status == core.StatusNotExecuted:
			c.refused++
		}
		return nil
	})
}

// withoutOwn returns s with a's own unfinished advancing record taken out of
// the unit a is about, as sessions.Recheck reads the state; the scenarios
// start only the unit's sessions.
func withoutOwn(s *core.Snapshot, a core.Action) *core.Snapshot {
	id := ids.ItemID(a.Object.ID)
	u := s.Units[id]
	if a.Object.Kind != core.ObjectUnit || u == nil || u.Flow.Advancing == nil || u.Flow.Advancing.Key != a.Key {
		return s
	}
	c, v := *s, *u
	v.Flow.Advancing = nil
	c.Units = maps.Clone(s.Units)
	c.Units[id] = &v
	return &c
}

// stopAfterStart is the rule of design-flow "处理一条输入" that a session start
// whose done result is processed while its run still runs and should stop by
// "搁置和暂停的判定表" (core.RunShouldStop) gets a stop-run for its run; a run
// that has ended, or whose outcome was processed first, is not looked at.
func (c *checks) stopAfterStart(_ *modelcheck.World, mv modelcheck.Move) error {
	if mv.Step == nil || mv.Step.Before == nil {
		return nil
	}
	before := mv.Step.Before
	p, ok := mv.Step.Input.Payload.(core.ActionResultInput)
	if !ok || p.Outcome.Status != core.StatusDone || !p.Action.Kind.Props().StartsSession || !core.RunShouldStop(before, p.Action.Object) {
		return nil
	}
	st, err := core.DecodeSessionStarted(p.Outcome)
	if err != nil {
		return err
	}
	if r := before.Runs[st.Run]; r != nil && r.Ended || before.RunRecordOf(p.Action.Object, st.Purpose.Role()).Processed == st.Run {
		return nil
	}
	c.stops++
	stop := core.StopRunAction(sessionsProject, st.Session, st.Run)
	if !slices.ContainsFunc(mv.To.Actions, func(r modelcheck.ActionRecord) bool { return r.Action.Key == stop.Key }) {
		return fmt.Errorf("%s processed the start of run %s, which should stop, and recorded no stop-run", mv.Label, st.Run)
	}
	return nil
}

// sessionsScenario is one exploration of the session rules: the unit's state
// and its session's role, the policy's limit of runs without a valid result,
// the budgets of the adverse events, the user's events, the valid results of
// the runs, sessionsResults when nil, the ceiling, the rows it must name and
// the change to the stages that plants a defect, nil for none. With ledgered
// the world holds the ledger facts the review rules read (reviewFacts), the
// abstract ledger takes the ledger writes and the actions are those of
// model_review_test.go, whose starts move the clock so that each run begins
// after the runs before it, as the review rules' newest run needs; otherwise
// the world holds the unit alone and the ledger takes no write.
type sessionsScenario struct {
	name     string
	state    flow.UnitState
	role     port.SessionKind
	limit    int
	budgets  map[string]int
	user     func(*modelcheck.World) []modelcheck.Event
	valid    func(*modelcheck.World, modelcheck.Session) []kinds.Result
	ceiling  int
	rows     []string
	plant    func(st *modelcheck.Stages)
	ledgered bool
}

// reviewFacts are the options of a snapshot holding what the review rules'
// conclusion reads, as model_review_test.go's worlds hold it: the unit in
// state, of the task awaiting its units, with commits in its valid
// submission.
func reviewFacts(state flow.UnitState) []coretest.Option {
	return []coretest.Option{
		coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) {
			v.Ledger.Units = []port.ItemInfo{{
				ID: sessionsUnit, Kind: port.ItemKindUnit, Project: sessionsProject, Task: task, Status: port.StatusStarted,
			}}
		}),
		coretest.WithUnit(sessionsUnit, state, coretest.OfTask(task), submissions(true, 0)),
	}
}

// done ends an execution done: how the model executes asking train to pause
// or resume the project.
func done(*modelcheck.World, modelcheck.ActionRecord) []modelcheck.Outcome {
	return []modelcheck.Outcome{{Outcome: core.ActionOutcome{Status: core.StatusDone}}}
}

// run explores sc over sessionRules from a world of the unit in sc.state
// with its first next step applied, under the built-in properties, the
// agreement check and checks, and returns the counts of checks' cases.
func (sc sessionsScenario) run(t *testing.T) checks {
	t.Helper()
	return sc.runTo(t, t)
}

// runTo is run reporting the exploration's failures to tb.
func (sc sessionsScenario) runTo(t *testing.T, tb testing.TB) checks {
	t.Helper()
	s, c := sc.scenario(t)
	modelcheck.Run(tb, s)
	return *c
}

// scenario returns sc's exploration, as run explores it, and the checks its
// properties count their cases in.
func (sc sessionsScenario) scenario(t *testing.T) (modelcheck.Scenario, *checks) {
	t.Helper()
	r := sessionRules(t)
	st := decidetest.Stages(r, func(s *core.Snapshot, a core.Action) (bool, error) { return sessions.Recheck(r, s, a) })
	if sc.plant != nil {
		sc.plant(&st)
	}
	allowed, _ := r.Precondition()
	opts, ledger := []coretest.Option{coretest.WithUnit(sessionsUnit, sc.state)}, modelcheck.LedgerModel(quietLedger{})
	if sc.ledgered {
		opts, ledger = reviewFacts(sc.state), ledgermodel.New()
	}
	w, err := modelcheck.NewWorld(coretest.NewSnapshot(sessionsProject, sessionsT0, opts...), ledger)
	sessionsMust(t, err)
	w.Snapshot.ProjectView.Policy.Loops.InvalidResults = sc.limit
	n, _, err := st.Next(w.Snapshot, sessionsUnitRef)
	sessionsMust(t, err)
	sessionsMust(t, w.ApplyNext(n, &modelcheck.Applied{}))
	valid := sessionsResults
	if sc.valid != nil {
		valid = sc.valid
	}
	sources := []modelcheck.Source{decidetest.SessionRuns(valid)}
	if sc.user != nil {
		sources = append(sources, modelcheck.Source{Name: "user", Events: sc.user})
	}
	actions := decidetest.SessionStarts()
	if sc.ledgered {
		actions = actionModels()
	}
	for _, k := range []core.ActionKind{core.ActionPauseProjectOnTrain, core.ActionResumeProjectOnTrain} {
		actions[k] = modelcheck.ActionModel{Outcomes: done}
	}
	c := &checks{allowed: allowed}
	return modelcheck.Scenario{
		Name: sc.name, World: w, Rules: r, Stages: st, Actions: actions, Sources: sources,
		Budgets: sc.budgets, Ceiling: sc.ceiling, Goal: settled(sc.role), Rows: sc.rows,
		Properties: []modelcheck.Property{
			{Name: "no start at the limit", Step: c.noStartAtLimit},
			{Name: "the re-check", Step: c.begunAllowed},
			{Name: "stop after a start", Step: c.stopAfterStart},
		},
	}, c
}

// The gate scenarios, 125, 232, 195 and 58 worlds measured; each ceiling is
// 1.2 times that.
var (
	// sessionsEngineerRuns: a unit implementing whose engineer runs end
	// stopped and without a result, once each, or with a valid result, the
	// limit being two: 已经停下 and 没有合法的结果 hand the engineer the work
	// left and it is resumed, whether a resume's result is processed before
	// or after the end of the run it began.
	sessionsEngineerRuns = sessionsScenario{
		name: "engineer runs", state: flow.UnitImplementing, role: port.SessionKindEngineer, limit: 2,
		budgets: map[string]int{decidetest.ClassRunStopped: 1, decidetest.ClassRunNoResult: 1},
		ceiling: 150,
		rows:    []string{sessionsRowStopped, rowInvalid, rowStart, sessionsFixtureRow("engineer"), sessionsFixtureRow("wait")},
	}
	// reviewRuns: a unit in review whose review runs end stopped and with an
	// invalid result, once each, or with an approval, the limit being one, on
	// the review rules' next step and conclusion: 已经停下 ends the session and
	// a new review of the same submission starts; 没有合法的结果 at the limit
	// stops the review being resumed.
	reviewRuns = sessionsScenario{
		name: "review runs", state: flow.UnitInReview, role: port.SessionKindReviewer, limit: 1,
		budgets: map[string]int{decidetest.ClassRunStopped: 1, decidetest.ClassRunInvalidResult: 1},
		ceiling: 278, ledgered: true,
		rows: []string{sessionsRowStopped, rowInvalid, rowStart, rowNextReview, rowConclusion},
	}
	// pauseDuringStart: the user pauses the project once, at one point of
	// the engineer's start, while it executes, the run it began in progress
	// and nothing else pending: the start gets a stop-run for its run once
	// its result is processed, and the run stops. No run returns a valid
	// result while the pause is pending or in force. The user resumes once
	// nothing is left to process and no run is in progress, and the
	// engineer is resumed. These bounds keep the gate small; the deep
	// tier's pauseAroundStart lets the pause and the resume come at any
	// point.
	pauseDuringStart = sessionsScenario{
		name: "pause during a start", state: flow.UnitImplementing, role: port.SessionKindEngineer, limit: 2,
		budgets: map[string]int{"pause": 1}, user: userPause(startExecuting, stillWorld), valid: unlessPausing,
		ceiling: 234,
		rows:    append([]string{sessionsRowStopped, rowStart, sessionsFixtureRow("engineer"), sessionsFixtureRow("wait")}, pauseRows...),
	}
	// restartDuringStart: the service restarts once, at any point: a start
	// begun before it is sent again without the re-check, the run it began
	// going on.
	restartDuringStart = sessionsScenario{
		name: "restart during a start", state: flow.UnitImplementing, role: port.SessionKindEngineer, limit: 2,
		budgets: map[string]int{modelcheck.ClassRestart: 1},
		ceiling: 69,
		rows:    []string{rowStart, sessionsFixtureRow("engineer"), sessionsFixtureRow("wait")},
	}
)

// pauseAroundStart: the user pauses the project once, at any point, and
// resumes it at any point: a start recorded before the pause is not
// executed and the next step is worked out again after the resume; a start
// executing when the pause comes gets a stop-run for its run once its result
// is processed while the run still runs, and the run stops. It reaches 4,040
// worlds; the ceiling is 1.2 times that. The deep tier runs it whole; the
// gate's pauseDuringStart is its narrowed version, and the gate runs it only
// with a planted defect.
var pauseAroundStart = sessionsScenario{
	name: "pause around a start", state: flow.UnitImplementing, role: port.SessionKindEngineer, limit: 2,
	budgets: map[string]int{"pause": 1}, user: userPause(nil, nil),
	ceiling: 4_848,
	rows:    append([]string{sessionsRowStopped, rowStart, sessionsFixtureRow("engineer"), sessionsFixtureRow("wait")}, pauseRows...),
}

// TestModelSessionsEngineerRuns runs sessionsEngineerRuns.
func TestModelSessionsEngineerRuns(t *testing.T) {
	sessionsEngineerRuns.run(t)
}

// TestModelSessionsReviewRuns runs reviewRuns and checks it reached the
// limit.
func TestModelSessionsReviewRuns(t *testing.T) {
	if c := reviewRuns.run(t); c.atLimit == 0 {
		t.Error("no session reached its limit")
	}
}

// TestModelSessionsPauseDuringStart runs pauseDuringStart and checks that a
// start's result was processed while its run should stop.
func TestModelSessionsPauseDuringStart(t *testing.T) {
	if c := pauseDuringStart.run(t); c.stops == 0 {
		t.Error("no start's result was processed while its run should stop")
	}
}

// TestModelSessionsRestartDuringStart runs restartDuringStart and checks that
// a start was sent again.
func TestModelSessionsRestartDuringStart(t *testing.T) {
	if c := restartDuringStart.run(t); c.resends == 0 {
		t.Error("no start was sent again")
	}
}

// sessionsFollow returns the world reached from w by taking in turn the one
// move of m whose label matches each pattern, and fails when none or more
// than one matches.
func sessionsFollow(t *testing.T, m *modelcheck.Model, w *modelcheck.World, patterns ...string) *modelcheck.World {
	t.Helper()
	for i, p := range patterns {
		re := regexp.MustCompile(p)
		var found []modelcheck.Move
		var seen []string
		sessionsMust(t, m.Moves(w, func(mv modelcheck.Move) {
			seen = append(seen, mv.Label)
			if re.MatchString(mv.Label) {
				found = append(found, mv)
			}
		}))
		if len(found) != 1 {
			t.Fatalf("step %d: %d moves match %q among %q", i+1, len(found), p, seen)
		}
		w = found[0].To
	}
	return w
}

// TestModelSessionsReviewResumesLostSession follows a review, on the review
// rules, whose first session stops, its end recorded and not executed, and
// whose second session's only run is lost before confirming its start: the
// review then resumes the second session, not a third one (design-flow
// "启动、恢复和结束会话", a lost run resumes the same session).
func TestModelSessionsReviewResumesLostSession(t *testing.T) {
	sc, _ := sessionsScenario{
		state: flow.UnitInReview, role: port.SessionKindReviewer, limit: 2, ledgered: true,
		budgets: map[string]int{decidetest.ClassRunStopped: 1, decidetest.ClassRunLostUnconfirmed: 1},
	}.scenario(t)
	sc.World.Budgets = maps.Clone(sc.Budgets)
	m := &modelcheck.Model{Stages: sc.Stages, Actions: sc.Actions, Sources: sc.Sources}
	review := modelcheck.Session{Role: modelcheck.RoleReview, Object: sessionsUnitRef}
	sessionOf := func(w *modelcheck.World) ids.SessionID { return w.Agent.Runs[w.Runs[review]].Session }
	startRuns := []string{`^begin start-review `, `^end start-review .* done$`, `^action-result `}
	w := sessionsFollow(t, m, sc.World, startRuns[0])
	s1 := sessionOf(w)
	w = sessionsFollow(t, m, w, append(startRuns[1:], `^session runs: run \S+ stopped$`, `^run-outcome `, startRuns[0])...)
	s2 := sessionOf(w)
	w = sessionsFollow(t, m, w, append(startRuns[1:], `^session runs: run \S+ lost unconfirmed$`, `^run-outcome `)...)
	if s1 == s2 {
		t.Fatalf("the review after a stop resumed %s", s1)
	}
	var ends, resumes []ids.SessionID
	for _, r := range w.Actions {
		switch {
		case r.Phase == modelcheck.PhaseFinished:
		case r.Action.Kind == core.ActionEndSession:
			ends = append(ends, ids.SessionID(r.Action.Object.ID))
		case r.Action.Kind == core.ActionStartReview:
			b, err := core.DecodeSessionBrief(r.Action)
			sessionsMust(t, err)
			resumes = append(resumes, b.Session)
		}
	}
	if !slices.Equal(ends, []ids.SessionID{s1}) || !slices.Equal(resumes, []ids.SessionID{s2}) {
		t.Errorf("unfinished ends of %q and review starts in %q, want the end of %s and a resume of %s", ends, resumes, s1, s2)
	}
}

// failureLog is a testing.TB that keeps the errors reported to it.
type failureLog struct {
	testing.TB
	errs []string
}

func (f *failureLog) Errorf(format string, args ...any) {
	f.errs = append(f.errs, fmt.Sprintf(format, args...))
}

// plantedSessions runs sc, whose rows are not checked, and requires one
// failure containing want and a shortest trace of steps steps.
func plantedSessions(t *testing.T, sc sessionsScenario, want string, steps int) {
	t.Helper()
	sc.rows = nil
	f := &failureLog{TB: t}
	sc.runTo(t, f)
	trace := fmt.Sprintf("shortest trace, %d steps:", steps)
	if len(f.errs) != 1 || !strings.Contains(f.errs[0], want) || !strings.Contains(f.errs[0], trace) {
		t.Fatalf("reported %q, want one failure with %q and %q", f.errs, want, trace)
	}
	t.Log(f.errs[0])
}

type registerStage = func(*core.Snapshot, core.Input, core.Route) (core.Plan, error)

// sessionsStartResult reports whether in is the done result of a session
// start.
func sessionsStartResult(in core.Input) (core.ActionResultInput, bool) {
	p, ok := in.Payload.(core.ActionResultInput)
	return p, ok && p.Outcome.Status == core.StatusDone && p.Action.Kind.Props().StartsSession
}

// carriedAlwaysGo registers as register does, except that the result of a
// done session start reads a snapshot without the run the start began: the
// defect of a start-result rule that takes away the engineer items its
// message carried although that run has already ended without a valid
// result.
func carriedAlwaysGo(register registerStage) registerStage {
	return func(s *core.Snapshot, in core.Input, r core.Route) (core.Plan, error) {
		p, ok := sessionsStartResult(in)
		if !ok {
			return register(s, in, r)
		}
		st, err := core.DecodeSessionStarted(p.Outcome)
		if err != nil {
			return register(s, in, r)
		}
		c := *s
		c.Runs = maps.Clone(s.Runs)
		delete(c.Runs, st.Run)
		return register(&c, in, r)
	}
}

// noStopRuns registers as register does, except that no plan records a
// stop-run: the defect of rules that leave running the runs the state says
// should stop. The start result's own stop-run is not planted alone: where
// the pause comes while the start executes, agent has registered the run in
// the model and the pause's rule has asked it to stop already.
func noStopRuns(register registerStage) registerStage {
	return func(s *core.Snapshot, in core.Input, r core.Route) (core.Plan, error) {
		p, err := register(s, in, r)
		p.Actions = slices.DeleteFunc(p.Actions, func(a core.Action) bool { return a.Kind == core.ActionStopRun })
		return p, err
	}
}

// blindToLimit decides next steps as next does on a snapshot without the
// open no-valid-result stall records: the defect of a precondition that
// lets a session at its limit be started or resumed.
func blindToLimit(next func(*core.Snapshot, core.ObjectRef) (core.Next, bool, error)) func(*core.Snapshot, core.ObjectRef) (core.Next, bool, error) {
	return func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool, error) {
		c := *s
		c.ProjectView.Stalls = slices.DeleteFunc(slices.Clone(s.ProjectView.Stalls), func(v core.StallView) bool {
			return v.Kind == flow.StallNoValidResult
		})
		return next(&c, o)
	}
}

// TestModelSessionsPropertiesCatchPlantedViolations checks that property 7
// and each property the scenarios add report a planted defect with its
// shortest trace: a start result processed after the run it began ended
// without a valid result that still takes away the engineer's work, a
// session at its limit resumed, a start begun without the re-check, and no
// stop-run for a started run that should stop.
func TestModelSessionsPropertiesCatchPlantedViolations(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sc    sessionsScenario
		plant func(st *modelcheck.Stages)
		want  string
		steps int
	}{
		{
			"7", sessionsEngineerRuns,
			func(st *modelcheck.Stages) { st.Register = carriedAlwaysGo(st.Register) },
			"property 7: reaching the end", 8,
		},
		{
			"no start at the limit", reviewRuns,
			func(st *modelcheck.Stages) { st.Next = blindToLimit(st.Next) },
			"no start at the limit: run-outcome", 5,
		},
		{
			"the re-check", pauseAroundStart,
			func(st *modelcheck.Stages) {
				st.Recheck = func(*core.Snapshot, core.Action) (bool, error) { return true, nil }
			},
			"the re-check: begin start-engineer", 3,
		},
		{
			"stop after a start", pauseDuringStart,
			func(st *modelcheck.Stages) { st.Register = noStopRuns(st.Register) },
			"stop after a start: action-result", 5,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc := tc.sc
			sc.plant = tc.plant
			plantedSessions(t, sc, tc.want, tc.steps)
		})
	}
}
