package decidetest_test

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/decide/decidetest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	project     ids.ProjectID = "0190a0b2-0000-7000-8000-000000000001"
	unit        ids.ItemID    = "0190a0b2-0000-7000-8000-0000000000c1"
	task        ids.ItemID    = "0190a0b2-0000-7000-8000-0000000000c2"
	report      ids.ReportID  = "0190a0b2-0000-7000-8000-0000000000c3"
	engineer    ids.SessionID = "0190a0b2-0000-7000-8000-0000000000d1"
	engineerRun ids.RunID     = "0190a0b2-0000-7000-8000-0000000000d2"
)

var (
	t0         = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)
	unitRef    = core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}
	taskRef    = core.ObjectRef{Kind: core.ObjectTask, ID: string(task)}
	reportRef  = core.ObjectRef{Kind: core.ObjectReport, ID: string(report)}
	projectRef = core.ObjectRef{Kind: core.ObjectProject}
	blocked    = &kinds.EngineerBlocked{Envelope: kinds.Envelope{Kind: kinds.KindEngineerBlocked}, Reason: "the fixture cannot go on"}
)

func fixtureRow(name string) string { return "design-flow#decidetest|" + name }

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func equal(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %+v, want %+v", what, got, want)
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

func newWorld(t testing.TB, opts ...coretest.Option) *modelcheck.World {
	t.Helper()
	w, err := modelcheck.NewWorld(coretest.NewSnapshot(project, t0, opts...), quietLedger{})
	must(t, err)
	return w
}

// The rows a valid result, a stop and the user discarding the session reach
// for a unit implementing, and the names in "输入的清单" of the results of
// the session actions.
const (
	rowStopped core.TableInput = "已经停下"
	rowBlocked core.TableInput = "做不下去"
	rowReply   core.TableInput = "用户的话和对它的答复"
	rowStop    core.TableInput = "重试、丢弃会话、中断和终止运行"
	nameStart  core.TableInput = "启动、恢复和结束会话，其中启动和恢复另有没有名额、沙箱后端连不上和凭证取不到这几种没有启动，以及启动的结果未知"
	nameSend   core.TableInput = "停下的消息，中断和终止，投递"
)

// gateCeiling is 1.2 times the worlds the gate scenario reaches, measured
// at 74.
const gateCeiling = 88

// gateRules are the fixture rules of the gate scenario, registered on the
// real cells its inputs reach: the next step starts the unit's engineer while
// the unit has no engineer session; a valid result or a stop ends the
// session; the user discarding the session asks its run to stop; the replies
// and the action results change nothing.
func gateRules(t testing.TB) *core.Rules {
	t.Helper()
	r := &core.Rules{}
	rule := func(row core.TableInput, a func(*core.Snapshot, core.Input) *core.Action) core.RegisterRule {
		return func(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
			if x := a(s, in); x != nil {
				return core.Plan{Row: fixtureRow(string(row)), Verdict: core.VerdictApply, Actions: []core.Action{*x}}
			}
			return core.Plan{Row: fixtureRow(string(row)), Verdict: core.VerdictDiscard}
		}
	}
	none := func(*core.Snapshot, core.Input) *core.Action { return nil }
	end := func(s *core.Snapshot, in core.Input) *core.Action {
		p, _ := in.Payload.(core.RunInput)
		a := core.EndSessionAction(s.Project, p.Session)
		return &a
	}
	stop := func(s *core.Snapshot, in core.Input) *core.Action {
		p, _ := in.Payload.(core.ControlInput)
		c, _ := p.Request.Control.(flow.DiscardSession)
		for _, r := range s.Runs {
			if r.Session == c.Session && !r.Ended {
				a := core.StopRunAction(s.Project, c.Session, r.ID)
				return &a
			}
		}
		return nil
	}
	for row, a := range map[core.TableInput]func(*core.Snapshot, core.Input) *core.Action{
		rowStopped: end, rowBlocked: end, rowStop: stop, rowReply: none,
	} {
		must(t, r.Units.Add(row, flow.UnitImplementing, core.WhereOwn, fixtureRow(string(row)), rule(row, a)))
	}
	must(t, r.Other.Add(nameStart, fixtureRow("start results"), rule("start results", none)))
	must(t, r.Other.Add(nameSend, fixtureRow("stop results"), rule("stop results", none)))
	must(t, r.UnitNext.Add(flow.UnitImplementing, 1, fixtureRow("engineer"), func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		if s.Units[ids.ItemID(o.ID)].Flow.Advancing != nil || slices.ContainsFunc(slices.Collect(maps.Values(s.Sessions)), func(v *core.SessionView) bool {
			return v.Role == port.SessionKindEngineer && v.Object == o
		}) {
			return core.Next{Object: o, Wait: "engineer", Row: fixtureRow("engineer")}, true
		}
		payload, err := core.EncodeSessionBrief(core.SessionBrief{Purpose: core.PurposeEngineerImplement})
		if err != nil {
			panic(err)
		}
		a := core.Action{Kind: core.ActionStartEngineer, Project: s.Project, Object: o, Key: "start-engineer", Payload: payload}
		return core.Next{Object: o, Action: &a, Row: fixtureRow("engineer")}, true
	}))
	return r
}

// recheckOver is the gate's re-check: a start is due while the next step,
// read with the object's own unfinished advancing action left out, records
// an action of its kind.
func recheckOver(r *core.Rules) func(*core.Snapshot, core.Action) (bool, error) {
	return func(s *core.Snapshot, a core.Action) (bool, error) {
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

// discards is the user discarding a session whose run is in progress and not
// asked to stop, once every input is processed and every action finished,
// which keeps the gate scenario small.
func discards(w *modelcheck.World) []modelcheck.Event {
	var out []modelcheck.Event
	if len(w.Pending) > 0 || slices.ContainsFunc(w.Actions, func(a modelcheck.ActionRecord) bool { return a.Phase != modelcheck.PhaseFinished }) {
		return nil
	}
	for _, id := range slices.Sorted(maps.Keys(w.Snapshot.Runs)) {
		r := w.Snapshot.Runs[id]
		if r.Ended || r.StopAsked {
			continue
		}
		in := coretest.Control(project, w.Snapshot.Now, ids.IdempotencyKey("discard/"+string(id)), flow.DiscardSession{Session: r.Session})
		out = append(out, modelcheck.Event{Label: "discards " + string(r.Session), Class: "discard", Apply: func(*modelcheck.World) ([]core.Input, error) {
			return []core.Input{in}, nil
		}})
	}
	return out
}

// TestModelSessionSupport runs the gate scenario: a unit implementing whose
// engineer the fixture rules start through the real stages, with the
// re-check, the run's ends, a stop and the session's end, under the
// built-in properties and the agreement check. It checks the wiring, not
// the engine's rules. The end is every action finished, every input
// processed and the engineer's session ended.
func TestModelSessionSupport(t *testing.T) {
	sc := sessionSupportScenario(t)
	st := modelcheck.Run(t, sc)
	if got, want := [3]int{st.States, st.Edges, st.Depth}, [3]int{74, 110, 13}; got != want {
		t.Errorf("%s explored %v worlds, moves and depth, want %v", sc.Name, got, want)
	}
}

// BenchmarkModelSessionSupport explores the gate scenario of
// TestModelSessionSupport.
func BenchmarkModelSessionSupport(b *testing.B) {
	modelcheck.Benchmark(b, sessionSupportScenario(b))
}

// sessionSupportScenario is the gate scenario of TestModelSessionSupport.
func sessionSupportScenario(t testing.TB) modelcheck.Scenario {
	t.Helper()
	r := gateRules(t)
	st := decidetest.Stages(r, recheckOver(r))
	w := newWorld(t, coretest.WithUnit(unit, flow.UnitImplementing))
	n, _, err := st.Next(w.Snapshot, unitRef)
	must(t, err)
	var out modelcheck.Applied
	must(t, w.ApplyNext(n, &out))
	rows := []string{fixtureRow("engineer"), fixtureRow("start results"), fixtureRow("stop results")}
	for _, row := range []core.TableInput{rowStopped, rowBlocked, rowReply, rowStop} {
		rows = append(rows, fixtureRow(string(row)))
	}
	return modelcheck.Scenario{
		Name:    "session support",
		World:   w,
		Rules:   r,
		Stages:  st,
		Actions: decidetest.SessionStarts(),
		Sources: []modelcheck.Source{
			decidetest.SessionRuns(func(*modelcheck.World, modelcheck.Session) []kinds.Result { return []kinds.Result{blocked} }),
			{Name: "user", Events: discards},
		},
		Budgets: map[string]int{"discard": 1},
		Ceiling: gateCeiling,
		Rows:    rows,
		Goal: func(w *modelcheck.World) bool {
			return len(w.Pending) == 0 && slices.ContainsFunc(w.Actions, func(a modelcheck.ActionRecord) bool { return a.Action.Kind == core.ActionEndSession }) &&
				!slices.ContainsFunc(w.Actions, func(a modelcheck.ActionRecord) bool { return a.Phase != modelcheck.PhaseFinished })
		},
	}
}

// TestModelRoutesDroppedRuns processes, on a world that dropped the first of
// two ended runs of the unit's engineer, an interrupt and a termination of
// that run and the user's answer to a pending item it raised: each is routed
// and registered as on the snapshot that still holds the run.
func TestModelRoutesDroppedRuns(t *testing.T) {
	const (
		first   ids.RunID     = "0190a0b2-0000-7000-8000-0000000000d3"
		pending ids.PendingID = "0190a0b2-0000-7000-8000-0000000000d4"
	)
	valid := &port.Outcome{Kind: port.OutcomeValidResult}
	s := coretest.NewSnapshot(project, t0,
		coretest.WithUnit(unit, flow.UnitImplementing, func(u *core.UnitView) {
			u.Ledger.Pendings = []port.PendingValue{{
				ID: pending, Subject: port.PendingSubject{Project: project, Item: unit}, Kind: port.PendingKindDecision, Raiser: first,
			}}
		}),
		coretest.WithSession(engineer, port.SessionKindEngineer, unitRef),
		coretest.WithSessionRun(engineer, first, func(r *core.RunView) { r.StartedAt, r.Ended, r.Outcome = t0.Add(-2*time.Hour), true, valid }),
		coretest.WithSessionRun(engineer, engineerRun, func(r *core.RunView) { r.StartedAt, r.Ended, r.Outcome = t0.Add(-time.Hour), true, valid }),
	)
	r := &core.Rules{}
	for _, row := range []core.TableInput{rowStop, "engineer 的待定事项和用户的答复"} {
		must(t, r.Units.Add(row, flow.UnitImplementing, core.WhereGeneral, fixtureRow(string(row)), func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
			return core.Plan{Row: fixtureRow(string(row)), Verdict: core.VerdictDiscard}
		}))
	}
	st := decidetest.Stages(r, nil)
	m := &modelcheck.Model{Stages: st}
	for _, in := range []core.Input{
		coretest.Control(project, t0, "interrupt", flow.InterruptRun{Run: first}),
		coretest.Control(project, t0, "terminate", flow.TerminateRun{Run: first}),
		coretest.Control(project, t0, "answer", flow.AnswerPending{Pending: pending, Choice: "continue"}),
	} {
		t.Run(string(in.Kind), func(t *testing.T) {
			w, err := modelcheck.NewWorld(s, quietLedger{})
			must(t, err)
			if w.Snapshot.Runs[first] != nil {
				t.Fatalf("the world keeps run %s", first)
			}
			routes, err := core.RouteInput(in, decidetest.Resolver(s, nil))
			must(t, err)
			var plans []core.Plan
			for _, route := range routes {
				p, err := r.Register(s, in, route)
				must(t, err)
				plans = append(plans, p)
			}
			w.Pending = []core.Input{in}
			var step *modelcheck.Step
			must(t, m.Moves(w, func(mv modelcheck.Move) {
				if mv.Step != nil && mv.Step.Before != nil {
					step = mv.Step
				}
			}))
			if step == nil {
				t.Fatal("the input was not processed")
			}
			equal(t, "routes", step.Routes, routes)
			equal(t, "plans", step.Plans, plans)
		})
	}
}

// TestModelStoppedResultRoutes checks that the model processes a run that
// was asked to stop and stopped carrying a valid result as the engine does:
// the result's rows first, then the stopped row, each reaching its rule.
func TestModelStoppedResultRoutes(t *testing.T) {
	m := &modelcheck.Model{Stages: decidetest.Stages(gateRules(t), nil), Actions: decidetest.SessionStarts(), Sources: []modelcheck.Source{
		decidetest.SessionRuns(func(*modelcheck.World, modelcheck.Session) []kinds.Result { return []kinds.Result{blocked} }),
	}}
	move := func(w *modelcheck.World, label string) modelcheck.Move {
		t.Helper()
		var found *modelcheck.Move
		var labels []string
		must(t, m.Moves(w, func(mv modelcheck.Move) {
			labels = append(labels, mv.Label)
			if mv.Label == label {
				found = &mv
			}
		}))
		if found == nil {
			t.Fatalf("no move %q among %q", label, labels)
		}
		return *found
	}
	w := newWorld(t, coretest.WithUnit(unit, flow.UnitImplementing),
		coretest.WithSession(engineer, port.SessionKindEngineer, unitRef), coretest.WithSessionRun(engineer, engineerRun))
	must(t, w.StopAsked(engineerRun))
	ended := move(w, fmt.Sprintf("session runs: run %s %s %s", engineerRun, port.OutcomeStopped, kinds.KindEngineerBlocked)).To
	in := ended.Pending[0]
	step := move(ended, string(in.Kind)+" "+in.Identity).Step
	var routes []core.TableInput
	for _, r := range step.Routes {
		routes = append(routes, r.Input)
	}
	rows := make([]string, len(step.Plans))
	for i, p := range step.Plans {
		rows[i] = p.Row
	}
	equal(t, "routes, rows, cells without a rule", []any{routes, rows, len(step.Unregistered)}, []any{
		[]core.TableInput{rowReply, rowBlocked, rowStopped},
		[]string{fixtureRow(string(rowReply)), fixtureRow(string(rowBlocked)), fixtureRow(string(rowStopped))},
		0,
	})
}
