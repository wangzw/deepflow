package modelcheck

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/flow/core"
)

// Scenario is one exploration of the flow model: the world it starts from,
// the engine's rules and stages, how actions execute, the events from
// outside the engine, the budgets of the adverse ones, and what is checked
// besides the built-in properties (design-flow "算法保持的性质和验证").
type Scenario struct {
	// Name names the scenario in failures and logs.
	Name string
	// World is the world the exploration starts from: NewWorld of a coretest
	// snapshot and a LedgerModel, with the sessions running listed in
	// Sessions and Runs, and a record in Actions for each advancing action of
	// the snapshot that properties 2 and 7 need, since NewWorld records none.
	// Run explores a copy.
	World *World
	// Rules are the decision rules, normally decide.Rules(): Run registers
	// with Rules.Register and decides next steps with Rules.NextStep where
	// Stages leaves Register or Next nil.
	Rules *core.Rules
	// Stages are the engine's stages; Routes is required, and Decided too
	// unless NoAgreement is set.
	Stages Stages
	// Actions execute the recorded actions, by kind.
	Actions map[core.ActionKind]ActionModel
	// Sources are the origins of events outside the engine.
	Sources []Source
	// Budgets replace the world's: how many more events of each budget class
	// may happen.
	Budgets map[string]int
	// Ceiling is how many worlds the exploration may reach, at most 1.2
	// times the count measured when it was chosen.
	Ceiling int
	// Properties are checked besides the built-in ones.
	Properties []Property
	// Goal reports whether a world is the end every world must be able to
	// reach (property 7); nil means every unit and task of the project has
	// ended, every report is declined, withdrawn or completed, and no
	// recorded action is unfinished.
	Goal func(w *World) bool
	// Rows are design rows, written like core.Plan.Row, each of which some
	// plan registered or next step applied must name over the explored
	// worlds; a cell's rule serving only one of the rows that share its
	// cell shows here.
	Rows []string
	// NoAgreement switches off the check that what design-flow "处理一条输入"
	// re-decides agrees with deciding every open object; only a scenario the
	// deep tier also runs with the check may set it.
	NoAgreement bool
	// Order switches the check of property 5 on; nil leaves it off.
	Order *Order
}

// markGoal is the mark bit of the worlds at the scenario's goal.
const markGoal = 0

// edge is a move as the explorer walks it, with the same input processed
// over every open object for the agreement check.
type edge struct {
	Move
	whole *Move
}

func (e edge) String() string { return e.Label }

// runner holds what one run of a scenario checks.
type runner struct {
	sc    Scenario
	model *Model
	// whole is the model that decides every open object, nil without the
	// agreement check.
	whole *Model
	props []Property
	kinds map[string]Kind
	// reach are the kinds of the moves property 7 may reach the goal by.
	reach Kinds
	goal  func(*World) bool
	named map[string]bool
	// order is the check of property 5, nil when it is off.
	order *orderCheck
}

// Run explores sc breadth first. On every world and move it checks the
// built-in properties 1, 2, 3, 7, 13 and 19, property 5 when sc.Order is set,
// and sc.Properties; unless switched off, the agreement of the decided set
// with deciding every open object; and that the second round of next steps
// of design-flow "处理一条输入" writes no other object's records, in both
// scopes when the agreement is checked. Once the
// exploration is complete, it checks that the goal is reachable from every
// world by normal moves and time passing, the adverse budget classes left
// out (property 7), and that every row of sc.Rows was named. It reports each
// failure through t.Errorf, a failed check with its shortest trace, and a
// failure of property 5 also with the shortest trace of the world it differs
// from; it logs the statistics and returns them.
func Run(t testing.TB, sc Scenario) Stats {
	t.Helper()
	r, err := newRunner(sc)
	if err != nil {
		t.Errorf("scenario %s: %v", sc.Name, err)
		return Stats{}
	}
	g, err := Explore(r.system())
	st := g.Stats()
	t.Logf("scenario %s: %s rows-named=%d", sc.Name, st, len(r.named))
	if err != nil {
		t.Errorf("scenario %s: %v%s", sc.Name, err, otherTrace(g, err))
		return st
	}
	if err := g.CannotReach(-1, markGoal, r.reach, "property 7: reaching the end"); err != nil {
		t.Errorf("scenario %s: %v", sc.Name, err)
	}
	for _, row := range sc.Rows {
		if !r.named[row] {
			t.Errorf("scenario %s: no plan or next step names row %s over %d worlds", sc.Name, row, st.States)
		}
	}
	return st
}

// Benchmark runs each scenario of scs once per iteration of b, as Run does
// but without its logs, and reports the worlds explored per second.
func Benchmark(b *testing.B, scs ...Scenario) {
	b.Helper()
	var states int
	for b.Loop() {
		for _, sc := range scs {
			states += Run(quiet{b}, sc).States
		}
	}
	b.ReportMetric(float64(states)/b.Elapsed().Seconds(), "states/s")
}

// quiet is a testing.TB that drops logs.
type quiet struct{ testing.TB }

func (quiet) Logf(string, ...any) {}

func newRunner(sc Scenario) (*runner, error) {
	st := sc.Stages
	switch {
	case sc.World == nil:
		return nil, errors.New("no world to start from")
	case st.Routes == nil:
		return nil, errors.New("no routing stage")
	case sc.Rules == nil && (st.Register == nil || st.Next == nil):
		return nil, errors.New("no rules for the registration or the next stage")
	case !sc.NoAgreement && st.Decided == nil:
		return nil, errors.New("the agreement check needs Stages.Decided")
	}
	if st.Register == nil {
		st.Register = sc.Rules.Register
	}
	if st.Next == nil {
		st.Next = sc.Rules.NextStep
	}
	props := append(builtIn(st.Next), sc.Properties...)
	st.Register, st.Next = validPlans(st.Register), advancingOnce(st.Next)
	r := &runner{
		sc:    sc,
		model: &Model{Stages: st, Actions: sc.Actions, Sources: sc.Sources},
		props: props,
		kinds: map[string]Kind{"": 0},
		goal:  sc.Goal,
		named: map[string]bool{},
	}
	if sc.Order != nil {
		if slices.ContainsFunc(sc.Sources, func(s Source) bool { return s.Name == factsEnv }) {
			return nil, fmt.Errorf("a source is named %q, the order check's entry of the world's Env", factsEnv)
		}
		r.order = newOrderCheck(sc.Order)
		r.props = append(r.props, Property{Name: "property 5", State: r.order.check})
	}
	if !sc.NoAgreement {
		whole := *r.model
		whole.Stages.Decided = nil
		r.whole = &whole
	}
	for i, class := range slices.Sorted(maps.Keys(sc.Budgets)) {
		if i+1 >= kindLimit {
			return nil, fmt.Errorf("more than %d budget classes", kindLimit-1)
		}
		r.kinds[class] = Kind(i + 1)
	}
	r.reach = KindsOf(0)
	if k, ok := r.kinds[ClassTime]; ok {
		r.reach |= KindsOf(k)
	}
	if r.goal == nil {
		r.goal = ended
	}
	return r, nil
}

func (r *runner) system() *System[*World, edge] {
	w := r.sc.World.Clone()
	w.Budgets = maps.Clone(r.sc.Budgets)
	return &System[*World, edge]{
		Initial: w,
		Next:    r.next,
		Key:     func(w *World, buf []byte) []byte { return w.AppendKey(buf) },
		State:   r.state,
		Step:    r.step,
		Marks: func(w *World) uint64 {
			if r.goal(w) {
				return 1 << markGoal
			}
			return 0
		},
		Ceiling: r.sc.Ceiling,
	}
}

// next emits the moves out of w; each move that processes an input carries
// the same input processed over every open object. Both models process the
// inputs in the same order. Under the order check, the world an event names
// a fact in keeps the fact.
func (r *runner) next(w *World, emit func(Transition[*World, edge])) error {
	var moves []Move
	if err := r.model.Moves(w, func(mv Move) { moves = append(moves, mv) }); err != nil {
		return err
	}
	edges := make([]edge, len(moves))
	for i, mv := range moves {
		edges[i] = edge{Move: mv}
	}
	if r.whole != nil {
		var whole []Move
		if err := r.whole.deliveries(w, func(mv Move) { whole = append(whole, mv) }); err != nil {
			return fmt.Errorf("over every open object: %w", err)
		}
		if err := pair(edges, whole); err != nil {
			return err
		}
	}
	for _, e := range edges {
		if r.order != nil && e.Fact != "" {
			addFact(e.To, e.Fact)
		}
		emit(Transition[*World, edge]{Kind: r.kinds[e.Class], Label: e, To: e.To})
	}
	return nil
}

// pair gives each edge that processes an input the move of whole that
// processed the same input over every open object; whole holds one move per
// input, in the same order. It returns an error when the counts differ.
func pair(edges []edge, whole []Move) error {
	var inputs []int
	for i, e := range edges {
		if e.Step != nil && e.Step.Before != nil {
			inputs = append(inputs, i)
		}
	}
	if len(inputs) != len(whole) {
		return fmt.Errorf("agreement: %d inputs processed over the decided set and %d over every open object", len(inputs), len(whole))
	}
	for k, i := range inputs {
		edges[i].whole = &whole[k]
	}
	return nil
}

func (r *runner) state(w *World) error {
	for _, p := range r.props {
		if p.State == nil {
			continue
		}
		if err := p.State(w); err != nil {
			return fmt.Errorf("%s: %w", p.Name, err)
		}
	}
	return nil
}

// step names the rows of the move's plans and next steps, requires its
// second round of next steps to write no other object's records, and so
// the same input over every open object too, compares the two, and runs the
// properties' checks.
func (r *runner) step(from *World, t Transition[*World, edge]) error {
	mv := t.Label
	if mv.Step != nil {
		for _, p := range mv.Step.Plans {
			if p.Row != "" {
				r.named[p.Row] = true
			}
		}
		for _, n := range mv.Step.Next {
			r.named[n.Row] = true
		}
		if err := spilled(mv.Step); err != nil {
			return err
		}
	}
	if mv.whole != nil {
		if err := spilled(mv.whole.Step); err != nil {
			return fmt.Errorf("over every open object: %w", err)
		}
		if err := agree(mv.Move, *mv.whole); err != nil {
			return err
		}
	}
	for _, p := range r.props {
		if p.Step == nil {
			continue
		}
		if err := p.Step(from, mv.Move); err != nil {
			return fmt.Errorf("%s: %w", p.Name, err)
		}
	}
	return nil
}

// spilled reports the first write of st's second round of next steps to
// another object's records, nil when there is none.
func spilled(st *Step) error {
	if len(st.Spills) == 0 {
		return nil
	}
	sp, after := st.Spills[0], "a restart"
	if in := st.Input; st.Before != nil {
		after = "input " + string(in.Kind) + " " + in.Identity
	}
	return fmt.Errorf("after %s the second round's step of %s %s wrote the records of %s %s",
		after, sp.By.Kind, sp.By.ID, sp.Of.Kind, sp.Of.ID)
}

// ended is the default goal: no unit, task or report of the project is open
// and no recorded action is unfinished.
func ended(w *World) bool {
	if slices.ContainsFunc(w.openObjects(), func(o core.ObjectRef) bool {
		return o.Kind == core.ObjectUnit || o.Kind == core.ObjectTask || o.Kind == core.ObjectReport
	}) {
		return false
	}
	return !slices.ContainsFunc(w.Actions, func(r ActionRecord) bool { return r.Phase != PhaseFinished })
}
