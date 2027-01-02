package line

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// parts are what the lines of a tenant are built from. Decide, Preparer,
// Checker and Waker may be nil.
type parts struct {
	Store    store.Repository
	Ledger   port.Ledger
	External port.External
	Train    port.Train
	Agent    port.Agent
	Rules    *core.Rules
	Router   Router
	Loader   Loader
	Records  RecordWriter
	Actions  ActionRecorder
	Decide   DecideFunc
	Preparer Preparer
	Checker  Checker
	Waker    ActionWaker
	Clock    clock.Clock
}

// processor handles the inputs of one line, a project's or, with the empty
// project, the service line's, one at a time. Not safe for concurrent use.
type processor struct {
	parts
	project ids.ProjectID
	sources *sources
	apply   applier
}

// projectLine returns the processor of project's line.
func (pt parts) projectLine(project ids.ProjectID) *processor {
	return pt.processor(project, projectSources(project, pt.Store, pt.Ledger, pt.External, pt.Train, pt.Agent))
}

// serviceLine returns the processor of the service line.
func (pt parts) serviceLine() *processor {
	return pt.processor("", serviceSources(pt.Store, pt.Agent))
}

func (pt parts) processor(project ids.ProjectID, src *sources) *processor {
	return &processor{
		parts: pt, project: project, sources: src,
		apply: applier{store: pt.Store, ledger: pt.Ledger, records: pt.Records, actions: pt.Actions},
	}
}

// run handles e in one write transaction that commits what handle applied
// together with e's position, or nothing (design-flow "并发与事务边界").
// e's input is prepared before it. After the commit the executor is woken
// when an action was recorded, an action write applied or a timer changed.
func (p *processor) run(ctx context.Context, e entry) error {
	if e.Input != nil && p.Preparer != nil {
		in, err := p.prepare(ctx, *e.Input)
		if err != nil {
			return err
		}
		e.Input = &in
	}
	return p.Store.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		now := clock.NowUTC(p.Clock)
		var out applied
		if err := p.handle(ctx, tx, e, now, &out); err != nil {
			return err
		}
		if err := p.Store.SetPosition(ctx, tx, storedPosition(p.project, e, now)); err != nil {
			return err
		}
		return p.wake(ctx, out)
	})
}

// prepare returns what the Preparer made of in. One that changed the kind,
// identity or project of in is core.ErrInvalid.
func (p *processor) prepare(ctx context.Context, in core.Input) (core.Input, error) {
	got, err := p.Preparer.Prepare(ctx, in)
	switch {
	case err != nil:
		return core.Input{}, err
	case got.Kind != in.Kind || got.Identity != in.Identity || got.Project != in.Project:
		return core.Input{}, fmt.Errorf("%w: preparing input %s changed what identifies it", core.ErrInvalid, in.Kind)
	}
	return got, nil
}

// handle processes e in tx at now and adds what it applied to out; it moves
// no position. e is read again at its position, where a different entry is
// a defect. Its input is registered; on a project line the scope Decide
// returns, the whole project when Decide is nil, then gets its next steps
// (design-flow "处理一条输入").
func (p *processor) handle(ctx context.Context, tx *gorm.DB, e entry, now time.Time, out *applied) error {
	again, ok, err := p.sources.at(ctx, tx, e.Source, e.Position)
	switch {
	case err != nil:
		return err
	case !ok || !sameInput(again.Input, e.Input):
		return fmt.Errorf("%w: source %s holds another entry at position %d", core.ErrInvalid, e.Source, e.Position)
	case e.Input == nil:
		return nil
	}
	reg, pre, err := p.register(ctx, tx, *e.Input, now, out)
	if err != nil || p.project == "" {
		return err
	}
	scope := core.Scope{Whole: true}
	if p.Decide != nil {
		if scope, err = p.Decide(ctx, tx, pre, reg); err != nil {
			return err
		}
	}
	return p.nextSteps(ctx, tx, scope, now, out)
}

// sameInput reports whether a and b are the same input, or both none.
func sameInput(a, b *core.Input) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Kind == b.Kind && a.Identity == b.Identity && a.Project == b.Project
}

// register applies the registration of in route by route, each on the
// snapshot read before it or, once an earlier route wrote, on a new read of
// the remaining routes' objects, every read with the records in names, and
// returns it, checked with
// core.Registration.Validate, with that first snapshot. An impossible cell
// writes a stall record about the route's object (design-flow
// "不会出现的输入"). Finish runs after the first read, which must show the
// action unfinished, and so does recording that a run's outcome has been
// processed, for the session's role and object that read gives; the
// Checker, when there is one, runs after both on that first snapshot, and
// the input it returns is the one registered. After the routes, the result
// of an action that needs the project sandbox puts the sandbox idle timer
// (core.SandboxIdleTimer).
func (p *processor) register(ctx context.Context, tx *gorm.DB, in core.Input, now time.Time, out *applied) (reg core.Registration, pre *core.Snapshot, err error) {
	reg.Input = in
	if reg.Routes, err = p.Router.Route(ctx, tx, in); err != nil {
		return reg, nil, err
	}
	if pre, err = p.Loader.Load(ctx, tx, p.project, named(in, reg.Routes), now); err != nil {
		return reg, nil, err
	}
	if err = p.apply.finish(ctx, tx, in, out); err != nil {
		return reg, nil, err
	}
	if err = p.apply.processed(ctx, tx, p.project, pre, in, now, out); err != nil {
		return reg, nil, err
	}
	if p.Checker != nil {
		if in, err = p.check(ctx, tx, pre, in); err != nil {
			return reg, nil, err
		}
		reg.Input = in
	}
	reg.Plans = make([]core.Plan, len(reg.Routes))
	s, stale := pre, false
	for i, r := range reg.Routes {
		if r.Table == core.TableTrigger {
			continue
		}
		if stale {
			if s, err = p.Loader.Load(ctx, tx, p.project, named(in, reg.Routes[i:]), now); err != nil {
				return reg, nil, err
			}
		}
		var plan core.Plan
		if plan, err = p.Rules.Register(s, in, r); err != nil {
			return reg, nil, err
		}
		switch plan.Verdict {
		case core.VerdictApply:
			err = p.apply.plan(ctx, tx, p.project, plan, now, out)
		case core.VerdictStall:
			stall := core.StallWrite{Kind: flow.StallImpossible, Object: r.Object, Detail: plan.Stall.Detail}
			err = p.apply.flow(ctx, tx, p.project, stall, now, out)
		}
		if err != nil {
			return reg, nil, err
		}
		reg.Plans[i] = plan
		stale = plan.Verdict == core.VerdictStall || len(plan.Ledger)+len(plan.Flow)+len(plan.Bound)+len(plan.Actions) > 0
	}
	if w, ok := core.SandboxIdleTimer(reg.Input, pre.ProjectView.Policy, now); ok {
		if err = p.apply.flow(ctx, tx, p.project, w, now, out); err != nil {
			return reg, nil, err
		}
	}
	reg.Flow, reg.Actions, reg.Changed = slices.Clip(out.Flow), slices.Clip(out.Actions), slices.Clip(out.Changed)
	return reg, pre, reg.Validate()
}

// check returns what the Checker made of in on pre. One that changed the
// kind, identity or project of in is core.ErrInvalid.
func (p *processor) check(ctx context.Context, tx *gorm.DB, pre *core.Snapshot, in core.Input) (core.Input, error) {
	got, err := p.Checker.Check(ctx, tx, pre, in)
	switch {
	case err != nil:
		return core.Input{}, err
	case !sameInput(&got, &in):
		return core.Input{}, fmt.Errorf("%w: checking input %s changed what identifies it", core.ErrInvalid, in.Kind)
	}
	return got, nil
}

// nextSteps loads scope and applies, on that one snapshot, the next step of
// each unit and then each task of scope in id order; with scope.Whole, of
// each unit and task of the project the snapshot holds, not the
// counterparts of other projects. Then, with scope.Dispatcher or
// scope.Whole, it applies the project's, the dispatcher queue's. The units,
// tasks and dispatcher queue whose records a step of another object wrote
// (core.Written) are then loaded again and decided once more in the same
// order (design-flow "处理一条输入").
func (p *processor) nextSteps(ctx context.Context, tx *gorm.DB, scope core.Scope, now time.Time, out *applied) error {
	for round := 0; round < 2; round++ {
		if round > 0 && len(scope.Units)+len(scope.Tasks) == 0 && !scope.Dispatcher {
			return nil
		}
		s, err := p.Loader.Load(ctx, tx, p.project, scope, now)
		if err != nil {
			return err
		}
		if scope, err = p.decideEach(ctx, tx, s, p.objects(s, scope), now, out); err != nil {
			return err
		}
	}
	return nil
}

// objects returns what nextSteps decides of scope on s, in order.
func (p *processor) objects(s *core.Snapshot, scope core.Scope) []core.ObjectRef {
	units, tasks := scope.Units, scope.Tasks
	if scope.Whole {
		units, tasks = nil, nil
		for id, u := range s.Units {
			if u.Ledger.Project == p.project {
				units = append(units, id)
			}
		}
		for id, t := range s.Tasks {
			if t.Ledger.Project == p.project {
				tasks = append(tasks, id)
			}
		}
	}
	objects := append(refs(core.ObjectUnit, units), refs(core.ObjectTask, tasks)...)
	if scope.Dispatcher || scope.Whole {
		objects = append(objects, core.ObjectRef{Kind: core.ObjectProject})
	}
	return objects
}

// decideEach applies, on s, the next step of each of objects in order and
// returns the scope of the units, tasks and dispatcher queue whose records a
// step of another object wrote. The ledger's answers for the items a step's
// ledger writes changed, other than its own object, are read in tx.
func (p *processor) decideEach(ctx context.Context, tx *gorm.DB, s *core.Snapshot, objects []core.ObjectRef, now time.Time, out *applied) (core.Scope, error) {
	var again core.Scope
	for _, o := range objects {
		n, ok, err := p.Rules.NextStep(s, o)
		if err != nil {
			return again, err
		}
		if !ok {
			continue
		}
		var step applied
		if err := p.apply.next(ctx, tx, p.project, n, now, &step); err != nil {
			return again, err
		}
		out.add(step)
		changed := slices.DeleteFunc(slices.Clone(step.Changed), func(id ids.ItemID) bool { return string(id) == o.ID })
		var info map[ids.ItemID]port.ItemInfo
		if len(changed) > 0 {
			got, err := p.Ledger.Items(ctx, tx, changed)
			if err != nil {
				return again, err
			}
			info = make(map[ids.ItemID]port.ItemInfo, len(got))
			for _, i := range got {
				info[i.ID] = i
			}
		}
		for _, w := range core.Written(p.project, o, step.Flow, changed, info) {
			switch w.Kind {
			case core.ObjectUnit:
				again.Units = appendNew(again.Units, ids.ItemID(w.ID))
			case core.ObjectTask:
				again.Tasks = appendNew(again.Tasks, ids.ItemID(w.ID))
			case core.ObjectProject:
				again.Dispatcher = true
			}
		}
	}
	return again, nil
}

// settle is a project line's start-up pass (design-flow "处理一条输入"): one
// transaction that applies the next steps of the whole project and moves no
// position.
func (p *processor) settle(ctx context.Context) error {
	return p.Store.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		var out applied
		if err := p.nextSteps(ctx, tx, core.Scope{Whole: true}, clock.NowUTC(p.Clock), &out); err != nil {
			return err
		}
		return p.wake(ctx, out)
	})
}

// wake has the executor woken after the commit when out says so.
func (p *processor) wake(ctx context.Context, out applied) error {
	if !out.Wake || p.Waker == nil {
		return nil
	}
	return db.AfterCommit(ctx, func(context.Context) { p.Waker.Wake() })
}

// scopeOf returns the scope that holds the objects of routes: their units,
// tasks, reports, target branches and sessions, and the dispatcher queue for
// a route of its table.
func scopeOf(routes []core.Route) core.Scope {
	var s core.Scope
	for _, r := range routes {
		switch id := r.Object.ID; r.Object.Kind {
		case core.ObjectUnit:
			s.Units = appendNew(s.Units, ids.ItemID(id))
		case core.ObjectTask:
			s.Tasks = appendNew(s.Tasks, ids.ItemID(id))
		case core.ObjectReport:
			s.Reports = appendNew(s.Reports, ids.ReportID(id))
		case core.ObjectTargetBranch:
			s.Branches = appendNew(s.Branches, id)
		case core.ObjectSession:
			s.Sessions = appendNew(s.Sessions, ids.SessionID(id))
		}
		s.Dispatcher = s.Dispatcher || r.Table == core.TableDispatcher
	}
	return s
}

// named returns the scope of routes with the records in names (core.Names),
// the scope of a registration's loads.
func named(in core.Input, routes []core.Route) core.Scope {
	s, n := scopeOf(routes), core.Names(in)
	s.Sessions, s.Runs, s.Actions = n.Sessions, n.Runs, n.Actions
	return s
}

func appendNew[T comparable](list []T, v T) []T {
	if slices.Contains(list, v) {
		return list
	}
	return append(list, v)
}

// refs returns the objects of kind with the given ids, each once, in id
// order.
func refs(kind core.ObjectKind, items []ids.ItemID) []core.ObjectRef {
	items = slices.Compact(slices.Sorted(slices.Values(items)))
	out := make([]core.ObjectRef, len(items))
	for i, id := range items {
		out[i] = core.ObjectRef{Kind: kind, ID: string(id)}
	}
	return out
}
