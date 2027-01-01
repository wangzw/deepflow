package core

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// WholeProjectInput reports whether an input of kind re-decides the whole
// project by its kind alone, so the caller can load the whole project before
// registration: pausing and resuming the project, setting the policy,
// trying dispatch again after a stop, a target branch breaking and
// recovering. The inputs that cause or lift a stop of dispatch are known
// only from what registration wrote.
func WholeProjectInput(kind InputKind) bool {
	switch kind {
	case InputControlPauseProject, InputControlResumeProject, InputControlSetPolicy,
		InputTimerDispatchRetry, InputTrainTargetBroken, InputTrainTargetRecovered:
		return true
	}
	return false
}

// WholeProject returns the whole project as re-decided, for the pass each
// project gets after the service starts, before it reads its next input:
// every open unit and task of rel.Open, the reports s holds and the
// dispatcher queue. Whole tells the caller to load the reports s lacks;
// Need.Open is set until rel holds the open items.
func WholeProject(s *Snapshot, rel Relations) Decided {
	d := decision{project: s.Project, rel: &rel, items: map[ids.ItemID]struct{}{}, reports: map[ids.ReportID]struct{}{}}
	d.whole(s)
	return d.result()
}

// widen adds the classes that do not follow from the seeds' relations: every
// registered unit when the running engineers or their quota may have
// changed, the urgent units of a target branch in fault, and the whole
// project. named are the objects of the input and those registration's
// flow writes and actions name.
func (d *decision) widen(s *Snapshot, in Input, reg Registered, named []ObjectRef) {
	whole := WholeProjectInput(in.Kind)
	quota := false
	faulted := map[string]bool{}
	for branch, f := range s.ProjectView.Faults {
		faulted[branch] = f.Step != FaultNone
	}
	for _, w := range reg.Flow {
		_, project := touched(w)
		whole = whole || project
		switch w := w.(type) {
		case PolicyWrite:
			quota = true
		case FaultWrite:
			faulted[w.Branch] = faulted[w.Branch] || (!w.Ended && w.Record.Step != FaultNone)
		}
	}
	for _, a := range reg.Actions {
		quota = quota || startsEngineer(a.Kind)
	}
	for _, o := range named {
		quota = quota || o.Kind == ObjectUnit && d.engineer(s, ids.ItemID(o.ID))
	}
	for branch, fault := range faulted {
		if fault {
			for _, id := range s.ProjectView.Urgent[branch] {
				d.items[id] = struct{}{}
			}
		}
	}
	if quota {
		d.open(func(info port.ItemInfo) bool {
			return info.Kind == port.ItemKindUnit && info.Status == port.StatusRegistered
		})
	}
	if whole {
		d.whole(s)
	}
}

// engineer reports whether the unit id names, a work item standing for its
// unit, counted as a running engineer before registration: its run has not
// ended, or it is preparing a worktree for a start or starting an engineer.
func (d *decision) engineer(s *Snapshot, id ids.ItemID) bool {
	if info, ok := d.rel.Info[id]; ok && info.Kind == port.ItemKindWorkItem {
		id = info.Unit
	}
	u, ok := s.Units[id]
	if !ok {
		return false
	}
	return u.Flow.Run == flow.RunRunning || u.Flow.Run == flow.RunStopRequested ||
		u.Flow.Advancing != nil && startsEngineer(u.Flow.Advancing.Kind)
}

func startsEngineer(kind ActionKind) bool {
	return kind == ActionPrepareWorktree || kind == ActionStartEngineer
}

// open adds the project's open items keep accepts, and asks for the open
// items while rel lacks them.
func (d *decision) open(keep func(port.ItemInfo) bool) {
	d.out.Need.Open = d.out.Need.Open || !d.rel.HasOpen()
	for _, info := range d.rel.Open {
		if keep(info) {
			d.add(info)
		}
	}
}

func (d *decision) whole(s *Snapshot) {
	d.out.Whole, d.out.Dispatcher = true, true
	d.open(func(info port.ItemInfo) bool {
		return info.Kind == port.ItemKindUnit || info.Kind == port.ItemKindTask
	})
	for id := range s.Reports {
		d.reports[id] = struct{}{}
	}
}
