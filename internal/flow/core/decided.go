package core

import (
	"maps"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Registered is what the registration stage recorded for one input, as
// DecidedSet reads it.
type Registered struct {
	// Flow are the changes of flow's records registration applied, in order,
	// with the writes bound to a ledger write's result resolved.
	Flow []FlowWrite
	// Actions are the actions registration recorded and those it finished.
	Actions []ActionRef
	// Changed are the items whose ledger records registration's writes
	// changed, in order (port WriteResult.Changed).
	Changed []ids.ItemID
}

// Need lists the relations DecidedSet lacked: the keys to read with the
// ledger port's Items, Waiters and HoldsNaming, each list sorted and without
// duplicates, and whether to read OpenItems.
type Need struct {
	Info, Waiters, HoldsNaming []ids.ItemID
	Open                       bool
}

// Empty reports whether n lists nothing.
func (n Need) Empty() bool {
	return len(n.Info) == 0 && len(n.Waiters) == 0 && len(n.HoldsNaming) == 0 && !n.Open
}

// Decided is the set of objects of the project an input re-decides.
type Decided struct {
	// Items are units and tasks of the project, sorted, each once; a work
	// item is replaced by its unit.
	Items []ids.ItemID
	// Reports are cross-project reports the project received, sorted, each
	// once.
	Reports []ids.ReportID
	// Dispatcher says the dispatcher queue is re-decided.
	Dispatcher bool
	// Whole says the whole project is re-decided: every open item, every
	// report and the dispatcher queue.
	Whole bool
	// Need is what the relations lacked; while it is not empty, the other
	// fields are incomplete.
	Need Need
}

// DecidedSet returns what the input in re-decides (design-flow
// "处理一条输入"), from objects, the objects in is about; reg, what its
// registration recorded; rel, the ledger relations read after registration;
// and s, read before registration. It reads nothing else. When rel lacks a
// relation the set needs, Need lists it: the caller reads what Need lists,
// adds it to rel and calls again, and the set is complete after at most
// three such rounds.
func DecidedSet(s *Snapshot, in Input, objects []ObjectRef, reg Registered, rel Relations) Decided {
	d := decision{project: s.Project, rel: &rel, items: map[ids.ItemID]struct{}{}, reports: map[ids.ReportID]struct{}{}}
	named := slices.Clone(objects)
	for _, w := range reg.Flow {
		objs, _ := touched(w)
		named = append(named, objs...)
	}
	for _, a := range reg.Actions {
		named = append(named, a.Object)
	}
	seeds, work := d.resolve(append(d.name(named), reg.Changed...))
	d.relate(seeds, work)
	d.owner(s, in)
	d.widen(s, in, reg, named)
	d.batchMembers(s)
	return d.result()
}

type decision struct {
	project ids.ProjectID
	rel     *Relations
	items   map[ids.ItemID]struct{}
	reports map[ids.ReportID]struct{}
	out     Decided
}

// name adds the reports and the dispatcher queue objs name and returns the
// items they name.
func (d *decision) name(objs []ObjectRef) []ids.ItemID {
	var items []ids.ItemID
	for _, o := range objs {
		switch o.Kind {
		case ObjectUnit, ObjectTask:
			items = append(items, ids.ItemID(o.ID))
		case ObjectReport:
			d.reports[ids.ReportID(o.ID)] = struct{}{}
		case ObjectProject:
			d.out.Dispatcher = true
		}
	}
	return items
}

// resolve returns the ledger's answer for each of items it knows, a work
// item's answer standing for its unit, and the work items so replaced; it
// asks for the answers rel lacks.
func (d *decision) resolve(items []ids.ItemID) (out []port.ItemInfo, work []ids.ItemID) {
	d.out.Need.Info = append(d.out.Need.Info, d.rel.MissingInfo(items)...)
	for _, id := range sortedUnique(items) {
		info, ok := d.rel.Info[id]
		if !ok {
			continue
		}
		if info.Kind == port.ItemKindWorkItem {
			work = append(work, id)
			info = port.ItemInfo{ID: info.Unit, Kind: port.ItemKindUnit, Project: info.Project, Task: info.Task, Unit: info.Unit}
		}
		if info.ID != "" {
			out = append(out, info)
		}
	}
	return out, work
}

func (d *decision) add(info port.ItemInfo) {
	if info.Project == d.project {
		d.items[info.ID] = struct{}{}
	}
}

// relate adds the seeds, their waiters, their tasks and the tasks' waiters,
// the items whose holds name them or one of the work items work the seeds
// stand for, and the open units of the tasks among them; the relations of
// the items it adds are not followed.
func (d *decision) relate(seeds []port.ItemInfo, work []ids.ItemID) {
	keys := slices.Clone(work)
	var waited, tasks []ids.ItemID
	for _, s := range seeds {
		d.add(s)
		keys = append(keys, s.ID)
		waited = append(waited, s.ID)
		if s.Task != "" {
			waited = append(waited, s.Task)
			d.add(port.ItemInfo{ID: s.Task, Project: s.Project})
		}
		if s.Kind == port.ItemKindTask && s.Project == d.project {
			tasks = append(tasks, s.ID)
		}
	}
	d.out.Need.Waiters = d.rel.MissingWaiters(waited)
	d.out.Need.HoldsNaming = d.rel.MissingHoldsNaming(keys)
	var found []ids.ItemID
	for _, k := range waited {
		found = append(found, d.rel.Waiters[k]...)
	}
	for _, k := range keys {
		found = append(found, d.rel.HoldsNaming[k]...)
	}
	related, _ := d.resolve(found)
	for _, info := range related {
		d.add(info)
	}
	if len(tasks) == 0 {
		return
	}
	d.out.Need.Open = !d.rel.HasOpen()
	for _, info := range d.rel.Open {
		if info.Kind == port.ItemKindUnit && slices.Contains(tasks, info.Task) {
			d.add(info)
		}
	}
}

// owner adds the owner of the session whose action's result in is, as s
// shows the session: its unit unless that has ended, its task even when that
// has ended, whose architect is resumed only to answer once its session has
// ended, its report, or the dispatcher queue; the owner's relations are not
// followed.
func (d *decision) owner(s *Snapshot, in Input) {
	p, ok := in.Payload.(ActionResultInput)
	if !ok || p.Action.Object.Kind != ObjectSession {
		return
	}
	v := s.Sessions[ids.SessionID(p.Action.Object.ID)]
	if v == nil {
		return
	}
	items := d.name([]ObjectRef{v.Object})
	d.out.Need.Info = append(d.out.Need.Info, d.rel.MissingInfo(items)...)
	for _, id := range items {
		if info, ok := d.rel.Info[id]; ok && (info.Kind == port.ItemKindTask || !info.Status.Ended()) {
			d.add(info)
		}
	}
}

// batchMembers says the dispatcher queue is re-decided when a decided unit
// is a member of a batch of s, whose next step reads the batch (design-flow
// "处理一条输入").
func (d *decision) batchMembers(s *Snapshot) {
	for _, b := range s.ProjectView.Batches {
		for _, m := range b.Members {
			if _, ok := d.items[m.Unit]; ok {
				d.out.Dispatcher = true
				return
			}
		}
	}
}

func (d *decision) result() Decided {
	out := d.out
	out.Items = slices.Sorted(maps.Keys(d.items))
	out.Reports = slices.Sorted(maps.Keys(d.reports))
	out.Need.Info = sortedUnique(out.Need.Info)
	return out
}

// Written returns the objects other than by whose records the next step of
// by changed, each once, in the order found (design-flow "处理一条输入"):
// those the touched table names for the flow writes flows, and the units and
// tasks of project among changed, the items whose ledger records the step's
// ledger writes changed, by info's answer for each, a work item standing for
// its unit. An item info lacks is left out, and so are sessions and the
// service, which have no next step.
func Written(project ids.ProjectID, by ObjectRef, flows []FlowWrite, changed []ids.ItemID, info map[ids.ItemID]port.ItemInfo) []ObjectRef {
	var out []ObjectRef
	add := func(o ObjectRef) {
		switch o.Kind {
		case ObjectUnit, ObjectTask, ObjectReport, ObjectProject, ObjectTargetBranch:
			if o != by && !slices.Contains(out, o) {
				out = append(out, o)
			}
		}
	}
	for _, w := range flows {
		objs, _ := touched(w)
		for _, o := range objs {
			add(o)
		}
	}
	for _, id := range changed {
		i, ok := info[id]
		if !ok || i.Project != project {
			continue
		}
		switch i.Kind {
		case port.ItemKindUnit:
			add(ObjectRef{Kind: ObjectUnit, ID: string(i.ID)})
		case port.ItemKindWorkItem:
			add(ObjectRef{Kind: ObjectUnit, ID: string(i.Unit)})
		case port.ItemKindTask:
			add(ObjectRef{Kind: ObjectTask, ID: string(i.ID)})
		}
	}
	return out
}

// touched is the touched table: the objects whose next step reads the records
// a flow write changes, as class 1 names objects, and whether it changes the
// project's own state instead. A type without a case counts as changing the
// project's state.
func touched(w FlowWrite) ([]ObjectRef, bool) {
	unit := func(id ids.ItemID) []ObjectRef { return []ObjectRef{{Kind: ObjectUnit, ID: string(id)}} }
	task := func(id ids.ItemID) []ObjectRef { return []ObjectRef{{Kind: ObjectTask, ID: string(id)}} }
	switch w := w.(type) {
	case QueueWrite:
		return task(w.Task), false
	case MailboxWrite:
		return task(w.Task), false
	case TaskRecordWrite:
		return task(w.Task), false
	case EngineerItemWrite:
		return unit(w.Unit), false
	case WorktreeWrite:
		return unit(w.Unit), false
	case EngineRecordWrite:
		return unit(w.Unit), false
	case TrainRecordWrite:
		return unit(w.Unit), false
	case TimerWrite:
		return []ObjectRef{w.Object}, false
	case ActionWrite:
		return []ObjectRef{w.Action.Object}, false
	case RunWrite:
		return []ObjectRef{w.Object}, false
	case StallWrite:
		objs := append([]ObjectRef{w.Object}, w.Affected...)
		return objs, !slices.ContainsFunc(objs, func(o ObjectRef) bool { return o.Kind == ObjectUnit || o.Kind == ObjectTask })
	case ReportWrite:
		return []ObjectRef{{Kind: ObjectReport, ID: string(w.Record.ID)}}, false
	case DispatcherWrite, DispatcherRunWrite:
		return []ObjectRef{{Kind: ObjectProject}}, false
	case BatchWrite:
		objs := []ObjectRef{{Kind: ObjectProject}}
		if w.Batch.Task != "" {
			objs = append(objs, task(w.Batch.Task)...)
		}
		for _, m := range w.Batch.Members {
			objs = append(objs, unit(m.Unit)...)
		}
		return objs, false
	case ControlResultWrite, GrantWrite, InstructionWrite, DeliveryWrite:
		return nil, false
	case PauseWrite, DispatchStopWrite, PolicyWrite, FaultWrite, RequirementWrite:
		return nil, true
	}
	return nil, true
}
