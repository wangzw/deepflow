package modelcheck

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Stages are the engine's pure stages the model runs each input through
// (design-flow "处理一条输入"). Routes, Register and Next are required.
// Prepare nil leaves every input as it is. Decided nil re-decides every open
// object and the ended tasks whose architect is still to be resumed to
// answer (wholeObjects). Recheck is required once an action that starts a
// session is executed.
type Stages struct {
	// Prepare adds to an input what the processing line prepares for it
	// before routing (design-flow "计划的生效"): the copies made before the
	// transaction and the checks made in it before registration. It reads
	// the world as the input finds it, before the input's run is ended, and
	// does not change it; the input it returns keeps its kind, identity and
	// project.
	Prepare func(w *World, in core.Input) (core.Input, error)
	// Routes maps an input to its registrations, normally core.RouteInput
	// with a resolver over the snapshot and the actions the world recorded,
	// finished ones included, as flow's store keeps them; it does not
	// change actions. The snapshot also shows the runs the exploration
	// began that it no longer keeps, of sessions it holds, as ended runs
	// without an outcome (RunSessions), as agent answers about any run.
	Routes func(s *core.Snapshot, actions []ActionRecord, in core.Input) ([]core.Route, error)
	// Register returns the plan of one route, normally
	// (*core.Rules).Register; an error matching core.ErrNoRule is a cell
	// with no rule.
	Register func(s *core.Snapshot, in core.Input, r core.Route) (core.Plan, error)
	// Next returns the next step of one object, normally
	// (*core.Rules).NextStep.
	Next func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool, error)
	// Decided returns what an input re-decides, normally core.DecidedSet.
	// The model passes the snapshot read before registration and the
	// relations core.RelationsOf derives from the snapshot after it, which
	// are complete: a Decided whose Need is not empty is an error.
	Decided func(s *core.Snapshot, in core.Input, objects []core.ObjectRef, reg core.Registered, rel core.Relations) core.Decided
	// Recheck reports whether an action that starts a session is still due,
	// normally the kind's core.Handler.Recheck.
	Recheck func(s *core.Snapshot, a core.Action) (bool, error)
}

// Step is what processing one input did, or, without an input, the pass over
// the whole project after a restart of the service.
type Step struct {
	Input core.Input
	// Before is the snapshot read before registration, the one routing and
	// the first route read; nil for a restart.
	Before *core.Snapshot
	// Routes are the input's routes and Plans the plans registered, one per
	// route at its index: the zero Plan for a trigger route and for a cell
	// with no rule.
	Routes []core.Route
	Plans  []core.Plan
	// Registered is what registration applied; its Actions include the
	// action the input's result finished.
	Registered core.Registered
	// Stalls are the routes whose cell cannot occur and Unregistered the
	// stage's errors for the cells with no rule; each breaks property 1.
	Stalls       []core.Route
	Unregistered []error
	// Objects are the objects the next stage decided first, in order, and
	// Again those it decided a second time: the objects whose records the
	// step of another object wrote. Next are the steps it applied, those of
	// the second round after the first's.
	Objects []core.ObjectRef
	Again   []core.ObjectRef
	Next    []core.Next
	// Spills are the second round's writes to another object's records; each
	// breaks the rule that a second round is the last.
	Spills []Spill
}

// Spill is a next step of the second round that wrote the records of Of, an
// object other than By, its own.
type Spill struct {
	By, Of core.ObjectRef
}

// process handles in on w as the processing line does (design-flow
// "处理一条输入"): it prepares the input, keeps the snapshot read before
// registration, ends the run a run's result reports and finishes the action
// a result finishes, routes the input and registers it route by route on the
// snapshot read before, each plan applied before the next route and the
// snapshot read again after a route that wrote or stalled, works out what
// the input re-decides and applies the next steps of those objects, and then
// of the objects those steps wrote for (nextStage). The
// registration's reads hold the action records the input names
// (core.Names), as the loader reads them; the next stage's read holds none.
func (w *World) process(st *Stages, in core.Input) (*Step, error) {
	if err := in.Validate(); err != nil {
		return nil, err
	}
	in, err := w.prepare(st, in)
	if err != nil {
		return nil, err
	}
	named := core.Names(in).Actions
	w.Snapshot.Actions = w.namedActions(named)
	step := &Step{Input: in, Before: cloneOf(w.Snapshot)}
	var out Applied
	if err = w.endRun(in, &out); err != nil {
		return nil, fmt.Errorf("processing the outcome of input %s: %w", in.Kind, err)
	}
	w.finishResult(in, &out)
	w.Snapshot.Actions = w.namedActions(named)
	routes, err := st.Routes(w.routing(step.Before), w.Actions, in)
	if err != nil {
		return nil, fmt.Errorf("routing input %s: %w", in.Kind, err)
	}
	step.Routes, step.Plans = routes, make([]core.Plan, len(routes))
	var objects []core.ObjectRef
	read, stale := step.Before, false
	for i, r := range routes {
		if err = r.Validate(); err != nil {
			return nil, fmt.Errorf("route %d of input %s: %w", i, in.Kind, err)
		}
		if !slices.Contains(objects, r.Object) {
			objects = append(objects, r.Object)
		}
		if r.Table == core.TableTrigger {
			continue
		}
		if stale {
			read = w.Snapshot
		}
		var p core.Plan
		p, err = st.Register(read, in, r)
		switch {
		case errors.Is(err, core.ErrNoRule):
			step.Unregistered = append(step.Unregistered, err)
			continue
		case err != nil:
			return nil, fmt.Errorf("registering route %d of input %s: %w", i, in.Kind, err)
		case p.Verdict == core.VerdictStall:
			step.Stalls = append(step.Stalls, r)
		}
		if err = w.ApplyPlan(p, r.Object, &out); err != nil {
			return nil, fmt.Errorf("applying the plan of row %s: %w", p.Row, err)
		}
		step.Plans[i] = p
		stale = p.Verdict == core.VerdictStall || len(p.Ledger)+len(p.Bound)+len(p.Flow)+len(p.Actions) > 0
	}
	w.Snapshot.Actions = nil
	step.Registered = core.Registered{Flow: out.Flow, Actions: out.Actions, Changed: out.Changed}
	if st.Decided == nil {
		step.Objects = w.wholeObjects()
	} else {
		d := st.Decided(step.Before, in, objects, step.Registered, core.RelationsOf(w.Snapshot))
		if step.Objects, err = w.decidedObjects(d); err != nil {
			return nil, err
		}
	}
	return step, w.nextStage(st, step)
}

// namedActions returns the recorded actions whose keys are in keys as the
// loader reads the action records an input names, nil for none.
func (w *World) namedActions(keys []ids.IdempotencyKey) map[ids.IdempotencyKey]*core.ActionView {
	var out map[ids.IdempotencyKey]*core.ActionView
	for _, key := range keys {
		if i := w.action(key); i >= 0 {
			r := w.Actions[i]
			put(&out, key, &core.ActionView{Ref: r.Action.Ref(), For: r.Action.For, Status: r.Status, Finished: r.Phase == PhaseFinished})
		}
	}
	return out
}

// prepare returns in with what st's preparation stage adds, in itself when
// there is no such stage. It returns an error for a failure of the stage and
// for an input that changed its kind, identity or project or fails
// core.Input.Validate.
func (w *World) prepare(st *Stages, in core.Input) (core.Input, error) {
	if st.Prepare == nil {
		return in, nil
	}
	out, err := st.Prepare(w, in)
	switch {
	case err != nil:
		return core.Input{}, fmt.Errorf("preparing input %s %s: %w", in.Kind, in.Identity, err)
	case out.Kind != in.Kind || out.Identity != in.Identity || out.Project != in.Project:
		return core.Input{}, fmt.Errorf("preparing input %s %s changed its kind, identity or project", in.Kind, in.Identity)
	}
	if err := out.Validate(); err != nil {
		return core.Input{}, fmt.Errorf("preparing input %s %s: %w", in.Kind, in.Identity, err)
	}
	return out, nil
}

// nextStage works out the next step of each of step's objects on one
// snapshot, the one registration left, and applies the steps in order, as
// the processing line does. It then does the same for the objects whose
// records the step of another object wrote (core.Written), on the world the
// first round left, in the order of wholeObjects; what a step of this second
// round writes for another object is a spill.
func (w *World) nextStage(st *Stages, step *Step) error {
	again, err := w.decideEach(st, step, step.Objects, false)
	if err != nil || len(again) == 0 {
		return err
	}
	step.Again = again
	_, err = w.decideEach(st, step, again, true)
	return err
}

// decideEach applies the next steps of objects, worked out on one snapshot,
// and returns the objects the world holds whose records a step of another
// object wrote, in order; in the second round it records them as spills.
func (w *World) decideEach(st *Stages, step *Step, objects []core.ObjectRef, second bool) ([]core.ObjectRef, error) {
	if len(objects) == 0 {
		return nil, nil
	}
	s := cloneOf(w.Snapshot)
	var units, tasks []ids.ItemID
	var reports []ids.ReportID
	var project bool
	var branches []string
	for _, o := range objects {
		n, ok, err := st.Next(s, o)
		if err != nil {
			return nil, fmt.Errorf("next step of %s %s: %w", o.Kind, o.ID, err)
		}
		if !ok {
			continue
		}
		var out Applied
		if err := w.ApplyNext(n, &out); err != nil {
			return nil, fmt.Errorf("applying the next step of row %s: %w", n.Row, err)
		}
		step.Next = append(step.Next, n)
		for _, x := range w.written(o, out) {
			if second {
				step.Spills = append(step.Spills, Spill{By: o, Of: x})
				continue
			}
			switch id := x.ID; x.Kind {
			case core.ObjectUnit:
				units = appendNew(units, ids.ItemID(id))
			case core.ObjectTask:
				tasks = appendNew(tasks, ids.ItemID(id))
			case core.ObjectReport:
				reports = appendNew(reports, ids.ReportID(id))
			case core.ObjectProject:
				project = true
			case core.ObjectTargetBranch:
				branches = appendNew(branches, id)
			}
		}
	}
	objs := refs(units, tasks, reports)
	if project {
		objs = append(objs, core.ObjectRef{Kind: core.ObjectProject})
	}
	for _, b := range slices.Sorted(slices.Values(branches)) {
		objs = append(objs, core.ObjectRef{Kind: core.ObjectTargetBranch, ID: b})
	}
	return objs, nil
}

// written returns the objects the world holds, other than by, whose records
// by's next step wrote as out shows them (core.Written), the ledger's answers
// for the items it changed read from the snapshot's relations.
func (w *World) written(by core.ObjectRef, out Applied) []core.ObjectRef {
	var info map[ids.ItemID]port.ItemInfo
	if slices.ContainsFunc(out.Changed, func(id ids.ItemID) bool { return string(id) != by.ID }) {
		info = core.RelationsOf(w.Snapshot).Info
	}
	s := w.Snapshot
	return slices.DeleteFunc(core.Written(s.Project, by, out.Flow, out.Changed, info), func(o core.ObjectRef) bool {
		switch o.Kind {
		case core.ObjectUnit:
			return s.Units[ids.ItemID(o.ID)] == nil
		case core.ObjectTask:
			return s.Tasks[ids.ItemID(o.ID)] == nil
		case core.ObjectReport:
			return s.Reports[ids.ReportID(o.ID)] == nil
		case core.ObjectTargetBranch:
			_, ok := s.ProjectView.Faults[o.ID]
			return !ok
		}
		return false
	})
}

func appendNew[T comparable](list []T, v T) []T {
	if slices.Contains(list, v) {
		return list
	}
	return append(list, v)
}

// openObjects returns the open objects of the world's project: its units and
// then its tasks that have not ended, its reports whose progress is not
// final (declined, withdrawn or completed), each kind in id order, the
// project, and its target branches in fault in name order.
func (w *World) openObjects() []core.ObjectRef { return w.objects(false) }

// wholeObjects returns what deciding the whole project covers (design-flow
// "处理一条输入"): the open objects, with the ended tasks that have a
// question or user's words their architect has not got among the tasks, as
// their architect is resumed only to answer ("任务的判定表", row 已结束).
func (w *World) wholeObjects() []core.ObjectRef { return w.objects(true) }

func (w *World) objects(answering bool) []core.ObjectRef {
	s := w.Snapshot
	var units, tasks []ids.ItemID
	for id, u := range s.Units {
		if u.Ledger.Project == s.Project && !u.Ledger.Status.Ended() {
			units = append(units, id)
		}
	}
	for id, t := range s.Tasks {
		if t.Ledger.Project == s.Project && (!t.Ledger.Status.Ended() || answering && toAnswer(t)) {
			tasks = append(tasks, id)
		}
	}
	var reports []ids.ReportID
	for id, r := range s.Reports {
		switch r.Progress {
		case flow.ReportDeclined, flow.ReportWithdrawn, flow.ReportCompleted:
		default:
			reports = append(reports, id)
		}
	}
	objs := refs(units, tasks, reports)
	objs = append(objs, core.ObjectRef{Kind: core.ObjectProject})
	for _, b := range slices.Sorted(maps.Keys(s.ProjectView.Faults)) {
		if s.ProjectView.Faults[b].Step != core.FaultNone {
			objs = append(objs, core.ObjectRef{Kind: core.ObjectTargetBranch, ID: b})
		}
	}
	return objs
}

// toAnswer reports whether t has a question or user's words not delivered
// to its architect and not answered.
func toAnswer(t *core.TaskView) bool {
	return slices.ContainsFunc(t.Deliveries, func(d core.Delivery) bool {
		return (d.Kind == core.DeliveryQuestion || d.Kind == core.DeliveryWords) && !d.Delivered && !d.Answered
	})
}

// decidedObjects returns the objects of d: wholeObjects for a whole project;
// otherwise its units, tasks and reports, and the project for the
// dispatcher queue.
func (w *World) decidedObjects(d core.Decided) ([]core.ObjectRef, error) {
	if !d.Need.Empty() {
		return nil, fmt.Errorf("the decided set lacks relations the snapshot gives: %+v", d.Need)
	}
	if d.Whole {
		return w.wholeObjects(), nil
	}
	var units, tasks []ids.ItemID
	for _, id := range d.Items {
		switch {
		case w.Snapshot.Units[id] != nil:
			units = append(units, id)
		case w.Snapshot.Tasks[id] != nil:
			tasks = append(tasks, id)
		default:
			return nil, fmt.Errorf("decided item %s is not in the snapshot", id)
		}
	}
	objs := refs(units, tasks, d.Reports)
	if d.Dispatcher {
		objs = append(objs, core.ObjectRef{Kind: core.ObjectProject})
	}
	return objs, nil
}

func refs(units, tasks []ids.ItemID, reports []ids.ReportID) []core.ObjectRef {
	var objs []core.ObjectRef
	for _, id := range slices.Sorted(slices.Values(units)) {
		objs = append(objs, core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)})
	}
	for _, id := range slices.Sorted(slices.Values(tasks)) {
		objs = append(objs, core.ObjectRef{Kind: core.ObjectTask, ID: string(id)})
	}
	for _, id := range slices.Sorted(slices.Values(reports)) {
		objs = append(objs, core.ObjectRef{Kind: core.ObjectReport, ID: string(id)})
	}
	return objs
}
