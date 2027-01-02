package plans

import (
	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// taskRow is the rule of the cells of 新增、修改或撤销单元，交回计划 in which
// the architect's result is adopted: it creates the new units, work items and
// dependencies unless the result's check failed, registers the versions of
// the new units' plans and of the interface list, and puts them into the
// run's batch. Every reason the batch does not pass goes into its reasons.
func taskRow(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	a, run, ok := architectResult(in)
	if !ok {
		return core.Plan{Row: rowTask, Verdict: core.VerdictDiscard}
	}
	task := ids.ItemID(o.ID)
	w := writes{flow: dispatch.Returned(s, in)}
	reasons := gateReasons(in)
	var np newPlans
	if len(reasons) == 0 && len(a.AddUnits) > 0 {
		w.ledger = append(w.ledger, createItems(s, task, a))
		np = planVersions(in, a, 0)
		reasons = append(reasons, np.reasons...)
	}
	list, listReasons := interfaceVersion(in, a)
	reasons = append(reasons, listReasons...)
	if list != nil {
		list.Item = task
		w.ledger = append(w.ledger, *list)
	}
	base := batchFor(s, task, run)
	base.Reasons = addReasons(base.Reasons, reasons...)
	p := w.plan(rowTask)
	switch {
	case len(np.bound) > 0 || list != nil:
		p.Bound = append(p.Bound, np.bound...)
		p.Bound = append(p.Bound, core.BoundWrite{After: len(w.ledger) - 1, Flow: func(r []port.WriteResult) (core.FlowWrite, error) {
			b := base
			if err := np.join(&b, r, 0); err != nil {
				return nil, err
			}
			if list != nil {
				b.Interfaces = r[len(r)-1].Version
			}
			return core.BatchWrite{Batch: b}, nil
		}})
	case len(reasons) > 0:
		p.Flow = append(p.Flow, core.BatchWrite{Batch: base})
	}
	return p
}

// createItems creates the units of the result with their work items and the
// dependencies of both.
func createItems(s *core.Snapshot, task ids.ItemID, a *kinds.ArchitectResult) port.CreateItems {
	c := port.CreateItems{Project: s.Project, By: engine(reasonTask)}
	depend := func(waiting string, ds []kinds.Dependency) {
		for _, d := range ds {
			c.Dependencies = append(c.Dependencies, port.NewDependency{
				Waiting: port.ItemRef{Ref: waiting}, On: port.ItemRef{ID: d.On, Ref: string(d.OnRef)},
				Until: port.Until(d.Until), Blocks: port.Blocks(d.Blocks), Reason: d.Reason,
			})
		}
	}
	for _, u := range a.AddUnits {
		unit := port.NewUnit{
			Ref: string(u.Ref), Task: port.ItemRef{ID: task}, Title: u.Title, Priority: port.Priority(u.Priority),
			Urgent: u.Urgent, Theme: u.Theme, Fix: u.Fix,
		}
		if u.IntroducedBy != nil {
			unit.IntroducedBy = &port.IntroducedBy{Units: u.IntroducedBy.Units, Unknown: u.IntroducedBy.Unknown}
		}
		c.Units = append(c.Units, unit)
		depend(string(u.Ref), u.Dependencies)
		for _, w := range u.WorkItems {
			ref := workItemRef(string(u.Ref), w)
			c.WorkItems = append(c.WorkItems, port.NewWorkItem{Ref: ref, Unit: port.ItemRef{Ref: string(u.Ref)}, Number: w.Number, Title: w.Title})
			depend(ref, w.Dependencies)
		}
	}
	return c
}

// newPlans are the plans of the units a result creates: the bound writes
// that register their versions, each after the write that created the units,
// and why a plan has no version.
type newPlans struct {
	bound   []core.BoundWrite
	refs    []string
	depths  []int
	reasons []string
}

// planVersions returns the bound registrations of the new units' plans;
// after is the index of the write that creates the units.
func planVersions(in core.Input, a *kinds.ArchitectResult, after int) newPlans {
	var n newPlans
	for _, f := range a.Plans {
		if f.UnitRef == "" {
			continue
		}
		src, missing := fromCopy(in, f, "unit "+string(f.UnitRef))
		if missing != "" {
			n.reasons = append(n.reasons, missing)
			continue
		}
		ref := string(f.UnitRef)
		n.refs = append(n.refs, ref)
		n.depths = append(n.depths, depthOf(in, ref))
		n.bound = append(n.bound, core.BoundWrite{After: after, Ledger: func(r []port.WriteResult) (port.LedgerWrite, error) {
			return src.register(r[after].Items[ref]), nil
		}})
	}
	return n
}

// join puts the units registered with n, and n's reasons, into b; r are the
// results of the writes, the one that created the units at index after.
func (n newPlans) join(b *core.Batch, r []port.WriteResult, after int) error {
	for i, ref := range n.refs {
		unit, ok := r[after].Items[ref]
		if !ok || len(r) <= after+1+i {
			return core.ErrInvalid
		}
		*b = withMember(*b, unit, r[after+1+i].Version, n.depths[i])
	}
	b.Reasons = addReasons(b.Reasons, n.reasons...)
	return nil
}

// NewUnitPlans returns the bound writes that register the plan versions of
// the units the result's CreateItems, at ledger index after, creates, and
// put them in the batch of the result's run with the depths the result's
// check found. A plan file without a copy registers nothing and goes into the
// batch's reasons.
func NewUnitPlans(s *core.Snapshot, in core.Input, after int) []core.BoundWrite {
	a, run, ok := architectResult(in)
	task := sessionTask(s, in)
	if !ok || task == "" {
		return nil
	}
	n := planVersions(in, a, after)
	if len(n.bound) == 0 && len(n.reasons) == 0 {
		return nil
	}
	base := batchFor(s, task, run)
	return append(n.bound, core.BoundWrite{After: after, Flow: func(r []port.WriteResult) (core.FlowWrite, error) {
		b := base
		if err := n.join(&b, r, after); err != nil {
			return nil, err
		}
		return core.BatchWrite{Batch: b}, nil
	}})
}

// interfaceVersion returns the registration of the interface list's version,
// for the caller to name the task in, and the reasons the batch does not
// pass for it: no copy, or no statement of the units it affects.
func interfaceVersion(in core.Input, a *kinds.ArchitectResult) (*port.RegisterPlanVersion, []string) {
	l := a.InterfaceList
	if l == nil {
		return nil, nil
	}
	c, ok := in.Prepared.Copy(string(l.Path))
	if !ok || !c.Found {
		return nil, []string{"the interface list " + string(l.Path) + " has no copy: the file does not exist"}
	}
	v := planSource{copyPath: c.CopyPath, digest: c.Digest}.register("")
	if !l.NoneAffected && len(l.Affected) == 0 {
		return &v, []string{"the interface list does not state which units it affects"}
	}
	return &v, nil
}

// InterfaceList returns the ledger write and the bound write that register
// the version of the interface list the result carries and put it in the
// batch of the result's run, with the reason when the list does not say which
// units it affects. The bound write's After counts in the returned ledger
// writes. It returns nothing when the result has no interface list or its
// file has no copy; the batch's reasons then come from the task row.
func InterfaceList(s *core.Snapshot, in core.Input) ([]port.LedgerWrite, []core.BoundWrite) {
	a, run, ok := architectResult(in)
	task := sessionTask(s, in)
	if !ok || task == "" {
		return nil, nil
	}
	v, reasons := interfaceVersion(in, a)
	if v == nil {
		return nil, nil
	}
	v.Item = task
	base := batchFor(s, task, run)
	return []port.LedgerWrite{*v}, []core.BoundWrite{{After: 0, Flow: func(r []port.WriteResult) (core.FlowWrite, error) {
		b := base
		b.Interfaces = r[0].Version
		b.Reasons = addReasons(b.Reasons, reasons...)
		return core.BatchWrite{Batch: b}, nil
	}}}
}
