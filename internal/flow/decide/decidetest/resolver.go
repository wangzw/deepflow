package decidetest

import (
	"fmt"
	"maps"
	"reflect"
	"slices"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Resolver returns the reads core.RouteInput needs answered from s and the
// actions the world recorded, as the engine's router answers them from
// flow's store and the ports: items as core.RelationsOf gives them, those it
// does not give left out, as the ledger leaves out the items it does not
// know; sessions and runs from s.Sessions and s.Runs, where modelcheck's
// routing stage shows the runs the world dropped as ended runs without an
// outcome (modelcheck.RunSessions); an action's object from any recorded
// action, finished ones included, or else from an unfinished advancing
// action s shows; an issue no item of the project has is not the service's;
// the units whose close-out is unfinished are those with a worktree, engine
// or train record, the tasks those whose core.TaskView.Recorded holds. Any
// other lookup s and the actions cannot answer is an error naming what it
// looked for.
func Resolver(s *core.Snapshot, actions []modelcheck.ActionRecord) core.Resolver {
	return resolver{s: s, actions: actions}
}

type resolver struct {
	s       *core.Snapshot
	actions []modelcheck.ActionRecord
}

func lacks(format string, args ...any) error {
	return fmt.Errorf("decidetest: the snapshot lacks "+format, args...)
}

func (v resolver) Items(items []ids.ItemID) ([]port.ItemInfo, error) {
	known := core.RelationsOf(v.s).Info
	out := make([]port.ItemInfo, 0, len(items))
	for _, id := range items {
		if info, ok := known[id]; ok {
			out = append(out, info)
		}
	}
	return out, nil
}

func (v resolver) Origin(task ids.ItemID) (port.Origin, error) {
	t := v.s.Tasks[task]
	if t == nil {
		return port.Origin{}, lacks("task %s", task)
	}
	return t.Ledger.Origin, nil
}

func (v resolver) OriginTasks(o port.Origin) ([]ids.ItemID, error) {
	if o.Report != "" {
		r := v.s.Reports[o.Report]
		if r == nil {
			return nil, lacks("report %s", o.Report)
		}
		return slices.Clone(r.Tasks), nil
	}
	var out []ids.ItemID
	for _, id := range slices.Sorted(maps.Keys(v.s.Tasks)) {
		if v.s.Tasks[id].Ledger.Origin == o {
			out = append(out, id)
		}
	}
	return out, nil
}

func (v resolver) Pending(id ids.PendingID) (port.PendingValue, error) {
	var lists [][]port.PendingValue
	for _, u := range v.s.Units {
		lists = append(lists, u.Ledger.Pendings)
	}
	for _, t := range v.s.Tasks {
		lists = append(lists, t.Ledger.Pendings)
	}
	for _, list := range lists {
		if i := slices.IndexFunc(list, func(p port.PendingValue) bool { return p.ID == id }); i >= 0 {
			return list[i], nil
		}
	}
	return port.PendingValue{}, lacks("pending item %s", id)
}

func (v resolver) Session(session ids.SessionID) (port.SessionKind, port.Owner, error) {
	sv := v.s.Sessions[session]
	if sv == nil {
		return "", port.Owner{}, lacks("session %s", session)
	}
	o := port.Owner{Project: v.s.Project}
	switch id := sv.Object.ID; sv.Object.Kind {
	case core.ObjectUnit, core.ObjectTask:
		o.Item = ids.ItemID(id)
		if info, ok := core.RelationsOf(v.s).Info[o.Item]; ok {
			o.Project = info.Project
		}
	case core.ObjectReport:
		o.Report = ids.ReportID(id)
	}
	return sv.Role, o, nil
}

func (v resolver) Run(run ids.RunID) (ids.SessionID, port.SessionKind, port.Owner, error) {
	r := v.s.Runs[run]
	if r == nil {
		return "", "", port.Owner{}, lacks("run %s", run)
	}
	kind, o, err := v.Session(r.Session)
	return r.Session, kind, o, err
}

func (v resolver) Action(key ids.IdempotencyKey) (core.ObjectRef, error) {
	if i := slices.IndexFunc(v.actions, func(r modelcheck.ActionRecord) bool { return r.Action.Key == key }); i >= 0 {
		return v.actions[i].Action.Object, nil
	}
	refs := []*core.ActionRef{v.s.ProjectView.Advancing}
	for _, u := range v.s.Units {
		refs = append(refs, u.Flow.Advancing)
	}
	for _, t := range v.s.Tasks {
		refs = append(refs, t.Advancing)
	}
	for _, r := range v.s.Reports {
		refs = append(refs, r.Advancing)
	}
	for _, a := range refs {
		if a != nil && a.Key == key {
			return a.Object, nil
		}
	}
	return core.ObjectRef{}, lacks("action %s", key)
}

func (v resolver) Issue(issue port.IssueRef) (ids.ItemID, bool, error) {
	for _, id := range v.items() {
		var linked *port.IssueRef
		if u := v.s.Units[id]; u != nil {
			linked = u.Ledger.Issue
		} else {
			linked = v.s.Tasks[id].Ledger.Issue
		}
		if linked != nil && *linked == issue {
			return id, true, nil
		}
	}
	return "", false, nil
}

// items returns the project's units and tasks in identifier order.
func (v resolver) items() []ids.ItemID {
	var out []ids.ItemID
	for id, u := range v.s.Units {
		if u.Ledger.Project == v.s.Project {
			out = append(out, id)
		}
	}
	for id, t := range v.s.Tasks {
		if t.Ledger.Project == v.s.Project {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out
}

func (v resolver) ReportTask(report ids.ReportID) (ids.ItemID, error) {
	r := v.s.Reports[report]
	if r == nil {
		return "", lacks("report %s", report)
	}
	return r.FromTask, nil
}

func (v resolver) Collating(unit ids.ItemID) (bool, error) {
	p := &v.s.ProjectView
	member := func(no int64) bool {
		return slices.ContainsFunc(p.Batches, func(b core.Batch) bool {
			return b.No == no && slices.ContainsFunc(b.Members, func(m flow.BatchUnit) bool { return m.Unit == unit })
		})
	}
	return slices.ContainsFunc(p.DispatcherQueue, func(e core.DispatcherEntry) bool {
		return e.Session != "" && slices.ContainsFunc(e.Batches, member)
	}), nil
}

func (v resolver) Objects() (units, tasks []ids.ItemID, err error) {
	for _, id := range v.items() {
		if u := v.s.Units[id]; u != nil {
			f := u.Flow
			if !u.Ledger.Status.Ended() || f.Worktree != nil || f.Train != nil || !reflect.ValueOf(f.Engine).IsZero() {
				units = append(units, id)
			}
		} else if t := v.s.Tasks[id]; !t.Ledger.Status.Ended() || t.Recorded {
			tasks = append(tasks, id)
		}
	}
	return units, tasks, nil
}

func (v resolver) Reports() ([]core.ReportRef, error) {
	var out []core.ReportRef
	for _, id := range slices.Sorted(maps.Keys(v.s.Reports)) {
		r := v.s.Reports[id]
		ref := core.ReportRef{ID: id, Progress: r.Progress}
		if e, ok := r.Conclusion.(*kinds.TriagerExisting); ok && r.Progress == flow.ReportExistingItem {
			ref.Item = e.Item
		}
		out = append(out, ref)
	}
	return out, nil
}

func (v resolver) Faults() ([]core.FaultRef, error) {
	var out []core.FaultRef
	for _, b := range slices.Sorted(maps.Keys(v.s.ProjectView.Faults)) {
		f := v.s.ProjectView.Faults[b]
		out = append(out, core.FaultRef{Branch: b, Task: f.Task, RepairUnits: slices.Clone(f.RepairUnits)})
	}
	return out, nil
}

func (v resolver) Matter(task ids.ItemID, run ids.RunID) ([]ids.ItemID, error) {
	t := v.s.Tasks[task]
	if t == nil {
		return nil, lacks("task %s", task)
	}
	if i := slices.IndexFunc(t.Queue, func(e core.QueueEntry) bool { return e.Taken == run }); i >= 0 {
		return slices.Clone(t.Queue[i].Units), nil
	}
	return nil, nil
}

func (v resolver) TrainReport(no int64) (ids.ItemID, error) {
	for _, id := range v.items() {
		u := v.s.Units[id]
		if u == nil || u.Flow.Train == nil {
			continue
		}
		tr := u.Flow.Train
		if tr.Open != nil && tr.Open.No == no || slices.ContainsFunc(tr.Answered, func(r core.TrainReport) bool { return r.No == no }) {
			return id, nil
		}
	}
	return "", lacks("train report %d", no)
}

func (v resolver) Investigation(session ids.SessionID) (string, error) {
	for _, e := range v.s.ProjectView.DispatcherQueue {
		if e.Session == session && e.Branch != "" {
			return e.Branch, nil
		}
	}
	return "", lacks("the fault session %s looks into", session)
}
