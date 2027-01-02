package decide_test

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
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
	"github.com/wangzw/deepflow/internal/flow/decide/credentials"
	"github.com/wangzw/deepflow/internal/flow/decide/decidetest"
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch"
	"github.com/wangzw/deepflow/internal/flow/decide/sessions"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The project, task, units and credential names of the scenarios of dispatch
// stops and missing credentials.
const (
	modelProject ids.ProjectID = "0190a0b2-0000-7000-8000-0000000000e1"
	firstUnit    ids.ItemID    = "0190a0b2-0000-7000-8000-0000000000e2"
	secondUnit   ids.ItemID    = "0190a0b2-0000-7000-8000-0000000000e3"
	modelTask    ids.ItemID    = "0190a0b2-0000-7000-8000-0000000000e4"
	grantName                  = "DEPLOY_KEY"
	buildName                  = "NPM_TOKEN"
	placedChoice               = "placed"
	// placedEnv and platformEnv are the scenario's own entries of
	// World.Env: the user placed the credential files; how far the platform
	// went, invalid and then restored.
	placedEnv   = "model.placed"
	platformEnv = "model.platform"
	// classPlatform is the budget class of the platform's token failing.
	classPlatform = "platform"
)

// The inputs whose rows the scenarios name besides the rows of the packages
// under test, as design-flow writes them.
const (
	startName     core.TableInput = "启动、恢复和结束会话，其中启动和恢复另有没有名额、沙箱后端连不上和凭证取不到这几种没有启动，以及启动的结果未知"
	blockedRow    core.TableInput = "做不下去"
	replyRow      core.TableInput = "用户的话和对它的答复"
	answerUnitRow core.TableInput = "engineer 的待定事项和用户的答复"
)

var (
	modelStart = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)
	blockedRun = &kinds.EngineerBlocked{Envelope: kinds.Envelope{Kind: kinds.KindEngineerBlocked}, Reason: "the scenario ends here"}
	// dispatchNames are the inputs of dispatch's rules.
	dispatchNames = []string{"平台的令牌失效", "平台的令牌恢复", "因登录过期、限流或额度用完而失败", "因沙箱后端连不上而没有执行的动作", "停止派发之后再试"}
)

func listRow(name string) string { return "design-flow#输入的清单|" + name }

// standIn is the row of a stand-in rule: a rule the scenarios use for a row
// decide.Rules registers no rule for, so a property checked through it is
// not checked on the engine's rules.
func standIn(name string) string { return "design-flow#stand-in|" + name }

func unitRef(id ids.ItemID) core.ObjectRef {
	return core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)}
}

func noError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// modelRules returns the assembled rules with those of dispatch and
// credentials, and stand-ins for the rows the scenarios reach, each added
// only where no rule is registered: a start that started confirms the
// sandbox backend for the stops that dispatched its unit
// (dispatch.Succeeded); a valid result lifts the stops that dispatched its
// unit; the replies change nothing; the user's answer to a pending item
// about a unit is recorded and gives the actions credentials.Answered gives.
// Two next steps go first, at position 1 ahead of the engine's rows: a unit
// implementing starts or resumes its engineer until a run returns a valid
// result, and the units' task only waits. The scenarios check stopping
// dispatch and never start the task's architect; the task's scenarios check
// that start.
func modelRules(t *testing.T) *core.Rules {
	t.Helper()
	r, err := decide.Rules()
	noError(t, err)
	noError(t, dispatch.Register(r))
	noError(t, credentials.Register(r))
	plan := func(row core.TableInput, writes func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan) core.RegisterRule {
		return func(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
			p := writes(s, in, o)
			p.Row, p.Verdict = standIn(string(row)), core.VerdictApply
			return p
		}
	}
	nothing := func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan { return core.Plan{} }
	for _, e := range []struct {
		row  core.TableInput
		rule func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan
	}{
		{blockedRow, func(s *core.Snapshot, _ core.Input, o core.ObjectRef) core.Plan {
			return core.Plan{Flow: dispatch.Succeeded(s, o, false)}
		}},
		{replyRow, nothing},
		{answerUnitRow, answered},
	} {
		if _, ok := r.Units.Lookup(e.row, flow.UnitImplementing); !ok {
			noError(t, r.Units.Add(e.row, flow.UnitImplementing, core.WhereGeneral, standIn(string(e.row)), plan(e.row, e.rule)))
		}
	}
	if _, ok := r.Other.Lookup(startName); !ok {
		noError(t, r.Other.Add(startName, standIn("start results"), func(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
			p := core.Plan{Row: standIn("start results"), Verdict: core.VerdictApply}
			if a, ok := in.Payload.(core.ActionResultInput); ok && a.Outcome.Status == core.StatusDone {
				p.Flow = dispatch.Succeeded(s, o, true)
			}
			return p
		}))
	}
	if err := r.UnitNext.Add(flow.UnitImplementing, 1, standIn("engineer"), engineerNext); !errors.Is(err, core.ErrDuplicate) {
		noError(t, err)
	}
	noError(t, r.TaskNext.Add(flow.TaskAwaitingUnits, 1, standIn("task"), func(_ *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		return core.Next{Object: o, Wait: "task", Row: standIn("task")}, true
	}))
	return r
}

// unitRow returns the row of the rule r holds for input on a unit
// implementing: a stand-in's or the engine's.
func unitRow(t *testing.T, r *core.Rules, input core.TableInput) string {
	t.Helper()
	e, ok := r.Units.Lookup(input, flow.UnitImplementing)
	if !ok {
		t.Fatalf("no rule for %s on a unit implementing", input)
	}
	return e.Row
}

// otherRow returns the row of the rule r holds for the input outside the
// decision tables: a stand-in's or the engine's.
func otherRow(t *testing.T, r *core.Rules, input core.TableInput) string {
	t.Helper()
	e, ok := r.Other.Lookup(input)
	if !ok {
		t.Fatalf("no rule for %s", input)
	}
	return e.Row
}

// answered records the user's answer to the pending item of the unit o and
// adds the actions credentials.Answered gives for it.
func answered(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	c, _ := in.Payload.(core.ControlInput)
	a, _ := c.Request.Control.(flow.AnswerPending)
	u := s.Units[ids.ItemID(o.ID)]
	i := slices.IndexFunc(u.Ledger.Pendings, func(p port.PendingValue) bool { return p.ID == a.Pending && !p.Answered })
	if i < 0 {
		return core.Plan{}
	}
	by := port.By{Registrant: port.Registrant{Kind: port.RegistrantKindControl}, Reason: "the user answered"}
	return core.Plan{
		Ledger:  []port.LedgerWrite{port.AnswerPending{Pending: a.Pending, Text: a.Choice, By: by}},
		Actions: credentials.Answered(s, u.Ledger.Pendings[i], a.Choice == placedChoice),
	}
}

// unitEngineer returns the engineer session of the unit o, "" for none.
func unitEngineer(s *core.Snapshot, o core.ObjectRef) ids.SessionID {
	for _, id := range slices.Sorted(maps.Keys(s.Sessions)) {
		if v := s.Sessions[id]; v.Role == port.SessionKindEngineer && v.Object == o && !v.Ended {
			return id
		}
	}
	return ""
}

// engineerRunning reports whether the unit shows a run of its engineer.
func engineerRunning(u *core.UnitView) bool {
	return u.Flow.Run == flow.RunRunning || u.Flow.Run == flow.RunStopRequested
}

// engineerDone reports whether the engineer of o has returned a valid result
// that was processed.
func engineerDone(s *core.Snapshot, o core.ObjectRef) bool {
	id := unitEngineer(s, o)
	if id == "" || engineerRunning(s.Units[ids.ItemID(o.ID)]) {
		return false
	}
	r := s.Runs[s.Sessions[id].Latest]
	return r != nil && r.Outcome != nil && r.Outcome.Kind == port.OutcomeValidResult
}

// engineerNext is the stand-in next step of a unit implementing: it waits
// while the unit's start is unfinished, its engineer runs or has returned a
// valid result, and otherwise starts the engineer, resuming its session when
// it has one.
func engineerNext(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
	u := s.Units[ids.ItemID(o.ID)]
	wait := func(why core.WaitReason) (core.Next, bool) {
		return core.Next{Object: o, Wait: why, Row: standIn("engineer")}, true
	}
	switch {
	case u.Flow.Advancing != nil:
		return wait("start")
	case engineerRunning(u):
		return wait("engineer")
	case engineerDone(s, o):
		return wait("done")
	}
	payload, err := core.EncodeSessionBrief(core.SessionBrief{Purpose: core.PurposeEngineerImplement, Session: unitEngineer(s, o)})
	if err != nil {
		panic(err)
	}
	a := core.Action{Kind: core.ActionStartEngineer, Project: s.Project, Object: o, Key: s.NextAdvanceKey(core.ActionStartEngineer, o), Payload: payload}
	return core.Next{Object: o, Action: &a, Row: standIn("engineer")}, true
}

// recheckOver is the re-check of a start: a unit's is due while the next
// step, read with the unit's own unfinished start left out, starts its
// engineer; a start on any other object, which the scenarios do not record
// while the task only waits, is re-checked by sessions.Recheck.
func recheckOver(r *core.Rules) func(*core.Snapshot, core.Action) (bool, error) {
	return func(s *core.Snapshot, a core.Action) (bool, error) {
		if a.Object.Kind != core.ObjectUnit {
			return sessions.Recheck(r, s, a)
		}
		id := ids.ItemID(a.Object.ID)
		u := *s.Units[id]
		u.Flow.Advancing = nil
		c := *s
		c.Units = maps.Clone(s.Units)
		c.Units[id] = &u
		n, ok, err := r.NextStep(&c, a.Object)
		return ok && n.Action != nil && n.Action.Kind == a.Kind, err
	}
}

// modelWorld returns the world of the project at modelStart with units
// implementing, of a task awaiting them, each entered a minute after the one
// before it and each with its first next step applied, under the policy edit
// changes.
func modelWorld(t *testing.T, st modelcheck.Stages, edit func(*flow.Policy), units ...ids.ItemID) *modelcheck.World {
	t.Helper()
	opts := []coretest.Option{coretest.WithProjectView(func(v *core.ProjectView) {
		v.Policy.DispatchRetry, v.Policy.Loops.ActionRetries = 10*time.Minute, 3
		if edit != nil {
			edit(&v.Policy)
		}
	}), coretest.WithTask(modelTask, flow.TaskAwaitingUnits, func(v *core.TaskView) {
		v.Ledger.Units = nil
		for _, id := range units {
			v.Ledger.Units = append(v.Ledger.Units, port.ItemInfo{ID: id, Kind: port.ItemKindUnit, Project: modelProject, Task: modelTask, Status: port.StatusStarted})
		}
	})}
	for i, id := range units {
		since := modelStart.Add(time.Duration(i-len(units)) * time.Minute)
		opts = append(opts, coretest.WithUnit(id, flow.UnitImplementing, coretest.OfTask(modelTask), coretest.WithRun(flow.RunNone), func(u *core.UnitView) { u.Ledger.StatusSince = since }))
	}
	w, err := modelcheck.NewWorld(coretest.NewSnapshot(modelProject, modelStart, opts...), ledgermodel.New())
	noError(t, err)
	for _, id := range units {
		n, ok, err := st.Next(w.Snapshot, unitRef(id))
		noError(t, err)
		if !ok || n.Action == nil {
			t.Fatalf("unit %s has no start as its next step: %+v", id, n)
		}
		var out modelcheck.Applied
		noError(t, w.ApplyNext(n, &out))
	}
	return w
}

// taken returns the world m's move of each label leads to in turn from w.
func taken(t *testing.T, m *modelcheck.Model, w *modelcheck.World, labels ...string) *modelcheck.World {
	t.Helper()
	for _, label := range labels {
		var next *modelcheck.World
		var seen []string
		noError(t, m.Moves(w, func(mv modelcheck.Move) {
			seen = append(seen, mv.Label)
			if mv.Label == label {
				next = mv.To
			}
		}))
		if next == nil {
			t.Fatalf("no move %q among %q", label, seen)
		}
		w = next
	}
	return w
}

func setEnv(w *modelcheck.World, key, value string) {
	if w.Env == nil {
		w.Env = map[string]string{}
	}
	w.Env[key] = value
}

// engineerRuns is the source of the ends of the engineers' runs, a valid
// result being that the engineer cannot go on.
func engineerRuns() modelcheck.Source {
	return decidetest.SessionRuns(func(_ *modelcheck.World, s modelcheck.Session) []kinds.Result {
		if s.Role == modelcheck.RoleEngineer {
			return []kinds.Result{blockedRun}
		}
		return nil
	})
}

// platform is the source of the platform's token failing, under
// classPlatform, while dispatch stops for another reason, and then
// recovering, each once: the changes external reports.
func platform(w *modelcheck.World) []modelcheck.Event {
	change := func(label, class, next string, c port.ExternalChange) modelcheck.Event {
		return modelcheck.Event{Label: label, Class: class, Apply: func(w *modelcheck.World) ([]core.Input, error) {
			c.Project, c.At = w.Snapshot.Project, w.Snapshot.Now
			w.External = append(w.External, c)
			setEnv(w, platformEnv, next)
			return nil, nil
		}}
	}
	switch w.Env[platformEnv] {
	case "":
		if len(w.Snapshot.ProjectView.DispatchStops) == 0 {
			return nil
		}
		return []modelcheck.Event{change("token invalid", classPlatform, "invalid",
			port.ExternalChange{Number: 1, Kind: port.ExternalChangeKindTokenInvalid, TokenFailure: port.TokenFailureRejected})}
	case "invalid":
		return []modelcheck.Event{change("token restored", "", "restored", port.ExternalChange{Number: 2, Kind: port.ExternalChangeKindTokenRestored})}
	}
	return nil
}

// user is the source of the user's moves on credentials, taken once a
// pending item about a credential is open: for one about a unit, placing
// the files and answering that they are placed, unless the answer is being
// processed; for the project's one about a build credential, placing the
// files, once.
func user(w *modelcheck.World) []modelcheck.Event {
	place := func(w *modelcheck.World) { setEnv(w, placedEnv, "yes") }
	var out []modelcheck.Event
	for _, id := range slices.Sorted(maps.Keys(w.Snapshot.Units)) {
		for _, p := range w.Snapshot.Units[id].Ledger.Pendings {
			in := coretest.Control(modelProject, w.Snapshot.Now, ids.IdempotencyKey("answer/"+string(p.ID)), flow.AnswerPending{Pending: p.ID, Choice: placedChoice})
			if p.Answered || p.Withdrawn || slices.ContainsFunc(w.Pending, func(x core.Input) bool { return x.Kind == in.Kind && x.Identity == in.Identity }) {
				continue
			}
			out = append(out, modelcheck.Event{Label: "places the files and answers " + string(p.ID), Apply: func(w *modelcheck.World) ([]core.Input, error) {
				place(w)
				return []core.Input{in}, nil
			}})
		}
	}
	open := func(p port.PendingValue) bool { return p.Subject.Credential != "" && !p.Answered && !p.Withdrawn }
	if w.Env[placedEnv] == "" && slices.ContainsFunc(w.Snapshot.ProjectView.Pendings, open) {
		out = append(out, modelcheck.Event{Label: "places the files", Apply: func(w *modelcheck.World) ([]core.Input, error) {
			place(w)
			return nil, nil
		}})
	}
	return out
}

// missingUntilPlaced gives the names as missing until the user placed the
// files.
func missingUntilPlaced(names ...string) func(w *modelcheck.World) []string {
	return func(w *modelcheck.World) []string {
		if w.Env[placedEnv] != "" {
			return nil
		}
		return names
	}
}

// goal is the end of a scenario of the units: every engineer has returned a
// valid result, no stop, hold, input or unfinished action is left; or the
// world has spent its time passing while dispatch is stopped, the only
// timers set are the stops' retries, no hold is left and nothing but an
// adverse event can happen: it only waits for the next retry, the bound the
// scenario puts on retrying after a stop of dispatch. The hold waiting for
// the architect that an engineer unable to go on leaves (实施中|做不下去)
// does not count.
func goal(m *modelcheck.Model, started bool, units ...ids.ItemID) func(*modelcheck.World) bool {
	return func(w *modelcheck.World) bool {
		s := w.Snapshot
		quiet := len(w.Pending)+len(w.Changes)+len(w.External) == 0
		if !quiet {
			return false
		}
		unreleased := func(h port.Hold) bool {
			return h.ReleasedAt == nil && h.Reason != string(flow.HoldAwaitingArchitect)
		}
		done := len(s.ProjectView.DispatchStops) == 0 &&
			!slices.ContainsFunc(w.Actions, func(r modelcheck.ActionRecord) bool { return r.Phase != modelcheck.PhaseFinished })
		for _, id := range units {
			done = done && (engineerDone(s, unitRef(id)) || started && engineerRunning(s.Units[id])) &&
				!slices.ContainsFunc(s.Units[id].Ledger.Holds, unreleased)
		}
		if done {
			return true
		}
		if w.Budgets[modelcheck.ClassTime] > 0 || len(w.Timers) == 0 || len(s.ProjectView.DispatchStops) == 0 {
			return false
		}
		for _, tm := range w.Timers {
			if tm.Kind != core.InputTimerDispatchRetry {
				return false
			}
		}
		for _, u := range s.Units {
			if slices.ContainsFunc(u.Ledger.Holds, unreleased) {
				return false
			}
		}
		normal := false
		if err := m.Moves(w, func(mv modelcheck.Move) { normal = normal || mv.Class == "" }); err != nil {
			return false
		}
		return !normal
	}
}

// stopsHoldOnlyStarts checks property 18 on every world and move. While
// dispatch is stopped, the next step of each unit is the one it has with no
// stop, or that step held back when it starts a session; once no stop is
// left, no retry timer or stall record of a stop is. A plan of a row of
// dispatch's inputs writes nothing to the ledger, and in flow only the stop,
// its stall record, its retry timer and an engineer's unfinished work.
func stopsHoldOnlyStarts(r *core.Rules) modelcheck.Property {
	rows := map[string]bool{}
	for _, name := range dispatchNames {
		rows[listRow(name)] = true
	}
	return modelcheck.Property{Name: "property 18", State: func(w *modelcheck.World) error {
		s := w.Snapshot
		if len(s.ProjectView.DispatchStops) == 0 {
			for key := range w.Timers {
				if strings.HasPrefix(key, "dispatch-retry/") {
					return fmt.Errorf("the retry timer %s outlives the stops", key)
				}
			}
			for _, v := range s.ProjectView.Stalls {
				if v.Kind == flow.StallDispatchStop {
					return fmt.Errorf("a stall record of a stop outlives the stops, since %s", v.Since)
				}
			}
			return nil
		}
		free := *s
		free.ProjectView.DispatchStops = nil
		for _, id := range slices.Sorted(maps.Keys(s.Units)) {
			o := unitRef(id)
			n, _, err := r.NextStep(s, o)
			if err != nil {
				return err
			}
			n0, _, err := r.NextStep(&free, o)
			if err != nil {
				return err
			}
			held := n0.Action != nil && n0.Action.Kind.Props().StartsSession && reflect.DeepEqual(n, n0.Applied(false))
			if !reflect.DeepEqual(n, n0) && !held {
				return fmt.Errorf("unit %s: the next step of row %s differs from the one without stops of row %s", id, n.Row, n0.Row)
			}
		}
		return nil
	}, Step: func(_ *modelcheck.World, mv modelcheck.Move) error {
		if mv.Step == nil {
			return nil
		}
		for _, p := range mv.Step.Plans {
			if !rows[p.Row] {
				continue
			}
			if len(p.Ledger)+len(p.Bound) > 0 {
				return fmt.Errorf("the plan of row %s writes to the ledger", p.Row)
			}
			for _, x := range p.Flow {
				switch x := x.(type) {
				case core.DispatchStopWrite, core.EngineerItemWrite:
				case core.StallWrite:
					if !x.StopsDispatch {
						return fmt.Errorf("the plan of row %s writes a stall record %s", p.Row, x.Kind)
					}
				case core.TimerWrite:
					if !strings.HasPrefix(x.Key, "dispatch-retry/") {
						return fmt.Errorf("the plan of row %s sets the timer %s", p.Row, x.Key)
					}
				default:
					return fmt.Errorf("the plan of row %s writes %T", p.Row, x)
				}
			}
		}
		return nil
	}}
}

// onlyTrialsStart fails when a move begins a start of a session, not a
// resend, while dispatch is stopped and the start's object is not the one a
// retry dispatched (design-flow "停下来的办法").
func onlyTrialsStart(from *modelcheck.World, mv modelcheck.Move) error {
	stops := from.Snapshot.ProjectView.DispatchStops
	if len(stops) == 0 || !strings.HasPrefix(mv.Label, "begin ") {
		return nil
	}
	for i, r := range from.Actions {
		after := mv.To.Actions[i]
		if !r.Action.Kind.Props().StartsSession || r.Phase != modelcheck.PhaseRecorded || after.Phase != modelcheck.PhaseBegun ||
			r.Begun || r.Status == core.StatusStartUnknown {
			continue
		}
		if !slices.ContainsFunc(stops, func(d core.DispatchStop) bool { return d.Trial != nil && *d.Trial == r.Action.Object }) {
			return fmt.Errorf("%s began while dispatch stops and %s %s is no stop's trial", r.Action.Key, r.Action.Object.Kind, r.Action.Object.ID)
		}
	}
	return nil
}

// oneBuildPending fails when the project has more than one pending item
// about a build credential that is not withdrawn, answered or not
// (design-flow "授权和对外动作").
func oneBuildPending(w *modelcheck.World) error {
	var standing []ids.PendingID
	for _, p := range w.Snapshot.ProjectView.Pendings {
		if p.Subject.Credential != "" && !p.Withdrawn {
			standing = append(standing, p.ID)
		}
	}
	if len(standing) > 1 {
		return fmt.Errorf("pending items about build credentials not withdrawn %v", standing)
	}
	return nil
}

// modelCase is one exploration of a scenario: its name, units and budgets,
// and its ceiling, at most 1.2 times the worlds it reaches.
type modelCase struct {
	name    string
	units   []ids.ItemID
	budgets map[string]int
	ceiling int
}

// The explorations of the gate, each within its share of the time under
// make test's flags, run without the agreement check, which the deep tier
// runs on them.
var (
	dispatchGate = modelCase{"dispatch stops, one unit", []ids.ItemID{firstUnit}, map[string]int{
		modelcheck.ClassTime: 1, decidetest.ClassBackendUnreachable: 1, decidetest.ClassRunLoginExpired: 1,
	}, 564}
	grantGate = modelCase{"credentials missing, grant", []ids.ItemID{firstUnit}, map[string]int{modelcheck.ClassTime: 0}, 178}
	buildGate = modelCase{"credentials missing, build", []ids.ItemID{firstUnit}, map[string]int{
		modelcheck.ClassTime: 0, decidetest.ClassCredentialsMissing: 1,
	}, 62}
)

// dispatchScenario is the scenario of units implementing whose engineers
// start while dispatch stops for the sandbox backend, a login that expired
// and the platform's token, within c's budgets.
func dispatchScenario(t *testing.T, c modelCase) modelcheck.Scenario {
	t.Helper()
	r := modelRules(t)
	st := decidetest.Stages(r, recheckOver(r))
	actions := decidetest.StartRefusals(nil)
	sources := []modelcheck.Source{engineerRuns(), {Name: "platform", Events: platform}}
	m := &modelcheck.Model{Stages: st, Actions: actions, Sources: sources}
	rows := []string{standIn("engineer"), otherRow(t, r, startName), unitRow(t, r, blockedRow), listRow("停止派发之后再试")}
	for class, names := range map[string][]string{
		decidetest.ClassBackendUnreachable: {"因沙箱后端连不上而没有执行的动作"},
		decidetest.ClassRunLoginExpired:    {"因登录过期、限流或额度用完而失败"},
		classPlatform:                      {"平台的令牌失效", "平台的令牌恢复"},
	} {
		if c.budgets[class] > 0 {
			for _, name := range names {
				rows = append(rows, listRow(name))
			}
		}
	}
	slices.Sort(rows)
	return modelcheck.Scenario{
		Name:       c.name,
		World:      modelWorld(t, st, nil, c.units...),
		Rules:      r,
		Stages:     st,
		Actions:    actions,
		Sources:    sources,
		Budgets:    c.budgets,
		Ceiling:    c.ceiling,
		Properties: []modelcheck.Property{stopsHoldOnlyStarts(r), {Name: "dispatch trial", Step: onlyTrialsStart}},
		Goal:       goal(m, false, c.units...),
		Rows:       rows,
	}
}

// credentialScenario is the scenario of units implementing whose engineers'
// starts find the credential missing until the user places its files: a
// credential a grant carries, or, as missing, a build credential the policy
// declares. It starts when the first unit's start has found it missing and
// the result is to be processed; a start finding it missing again, the
// sandbox backend refusing a start and time passing are within budgets.
func credentialScenario(t *testing.T, missing string, c modelCase) modelcheck.Scenario {
	t.Helper()
	r := modelRules(t)
	st := decidetest.Stages(r, recheckOver(r))
	names := missingUntilPlaced(missing)
	actions := decidetest.StartRefusals(func(w *modelcheck.World, _ modelcheck.ActionRecord) []string { return names(w) })
	actions[core.ActionCheckCredentials] = decidetest.CredentialChecks(func(w *modelcheck.World, list []string) []string {
		return slices.DeleteFunc(slices.Clone(list), func(n string) bool { return !slices.Contains(names(w), n) })
	})
	sources := []modelcheck.Source{{Name: "user", Events: user}}
	rows := []string{"design-flow#各状态通用的规定|凭证取不到而没有启动", standIn("engineer"), otherRow(t, r, startName)}
	if c.budgets[decidetest.ClassBackendUnreachable] > 0 {
		sources = append(sources, engineerRuns())
		rows = append(rows, unitRow(t, r, blockedRow), listRow("因沙箱后端连不上而没有执行的动作"), listRow("停止派发之后再试"))
	}
	m := &modelcheck.Model{Stages: st, Actions: actions, Sources: sources}
	var edit func(*flow.Policy)
	if missing == buildName {
		edit = func(p *flow.Policy) { p.BuildCredentials = []string{buildName} }
	} else {
		rows = append(rows, listRow("用户答复凭证已经放好之后再读一次凭证目录"), unitRow(t, r, answerUnitRow), rowHoldReleased)
	}
	w := modelWorld(t, st, edit, c.units...)
	w.Budgets = map[string]int{decidetest.ClassCredentialsMissing: 1}
	start := string(core.ActionStartEngineer) + " " + string(w.Actions[0].Action.Key)
	w = taken(t, m, w, "begin "+start, "end "+start+" "+string(core.StatusCredentialsMissing))
	return modelcheck.Scenario{
		Name:    c.name,
		World:   w,
		Rules:   r,
		Stages:  st,
		Actions: actions,
		Sources: sources,
		Budgets: c.budgets,
		Ceiling: c.ceiling,
		Properties: []modelcheck.Property{
			stopsHoldOnlyStarts(r), {Name: "dispatch trial", Step: onlyTrialsStart}, {Name: "one build pending", State: oneBuildPending},
		},
		Goal: goal(m, c.budgets[decidetest.ClassBackendUnreachable] == 0, c.units...),
		Rows: rows,
	}
}

// TestModelDispatchStop explores one unit implementing whose engineer
// starts while dispatch stops for the sandbox backend and for a login that
// expired, the two stops overlapping where the start's result and the run's
// end interleave: the retry dispatches the unit, whose start or run then
// succeeds or fails again. It checks the built-in properties, property 18
// and that only a stop's trial starts while dispatch stops.
func TestModelDispatchStop(t *testing.T) {
	sc := dispatchScenario(t, dispatchGate)
	sc.NoAgreement = true
	modelcheck.Run(t, sc)
}

// TestModelCredentialsMissing explores a unit implementing whose engineer's
// start found a credential missing: one a grant carries, for which the unit
// is held until the user places the files and answers so, the directory is
// read again and the hold released; and a build credential, for which the
// start stays and the project gets one pending item however often the start
// finds it missing. It checks the built-in properties, property 18 and that
// the project has at most one pending item about a build credential that is
// not withdrawn.
func TestModelCredentialsMissing(t *testing.T) {
	for _, c := range []struct {
		missing string
		c       modelCase
	}{{grantName, grantGate}, {buildName, buildGate}} {
		t.Run(c.c.name, func(t *testing.T) {
			sc := credentialScenario(t, c.missing, c.c)
			sc.NoAgreement = true
			modelcheck.Run(t, sc)
		})
	}
}
