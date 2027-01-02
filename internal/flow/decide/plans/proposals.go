package plans

import (
	"slices"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// proposals is the core.ProposalFunc of design-flow "计划的生效": the
// constraints of an architect's result, of the user's change of a
// dependency, and of each batch of a collation, each proposed once.
func proposals(s *core.Snapshot, in core.Input, done []core.ConstraintCheck) (core.ConstraintProposal, bool) {
	checked := func(key string) bool {
		return slices.ContainsFunc(done, func(c core.ConstraintCheck) bool { return c.Key == key })
	}
	switch p := in.Payload.(type) {
	case core.RunInput:
		switch r := p.Result.(type) {
		case *kinds.ArchitectResult:
			if !checked(core.CheckResult) {
				return resultProposal(s, in, p, r)
			}
		case *kinds.DispatcherPlanCheck:
			return collationProposal(s, p, r, done)
		}
	case core.ControlInput:
		c, ok := p.Request.Control.(flow.ChangeDependency)
		if !ok || len(c.Add) == 0 || checked(core.CheckControl) {
			return core.ConstraintProposal{}, false
		}
		prop := core.ConstraintProposal{Key: core.CheckControl}
		for _, d := range c.Add {
			prop.Cycle.Constraints = append(prop.Cycle.Constraints, port.ProposedConstraint{
				Kind: port.ConstraintKindDependency, Waiting: port.ItemRef{ID: c.Unit}, Counterpart: port.ItemRef{ID: d.On},
				Until: port.Until(d.Until), Blocks: port.Blocks(d.Blocks),
			})
			prop.Counterparts = appendOnce(prop.Counterparts, d.On)
		}
		return prop, true
	}
	return core.ConstraintProposal{}, false
}

func appendOnce[T comparable](list []T, v T) []T {
	if slices.Contains(list, v) {
		return list
	}
	return append(list, v)
}

// workItemRef is the reference of a new work item in a proposal and in
// CreateItems.
func workItemRef(unit string, w kinds.NewWorkItem) string {
	if w.Ref != "" {
		return string(w.Ref)
	}
	return unit + "/" + w.Number
}

// resultProposal proposes the new units, work items and dependencies of an
// architect's result, with the units whose chain depth its plans need.
func resultProposal(s *core.Snapshot, in core.Input, p core.RunInput, a *kinds.ArchitectResult) (core.ConstraintProposal, bool) {
	prop := core.ConstraintProposal{Key: core.CheckResult}
	task := port.ItemRef{ID: sessionTask(s, in)}
	depend := func(waiting port.ItemRef, ds []kinds.Dependency) {
		for _, d := range ds {
			on := port.ItemRef{ID: d.On, Ref: string(d.OnRef)}
			prop.Cycle.Constraints = append(prop.Cycle.Constraints, port.ProposedConstraint{
				Kind: port.ConstraintKindDependency, Waiting: waiting, Counterpart: on,
				Until: port.Until(d.Until), Blocks: port.Blocks(d.Blocks),
			})
			if d.On != "" {
				prop.Counterparts = appendOnce(prop.Counterparts, d.On)
			}
		}
	}
	for _, u := range a.AddUnits {
		unit := port.ItemRef{Ref: string(u.Ref)}
		prop.Cycle.Items = append(prop.Cycle.Items, port.ProposedItem{Ref: unit.Ref, Kind: port.ItemKindUnit, Parent: task})
		depend(unit, u.Dependencies)
		for _, w := range u.WorkItems {
			ref := workItemRef(unit.Ref, w)
			prop.Cycle.Items = append(prop.Cycle.Items, port.ProposedItem{Ref: ref, Kind: port.ItemKindWorkItem, Parent: unit})
			depend(port.ItemRef{Ref: ref}, w.Dependencies)
		}
	}
	for _, c := range a.Modify {
		depend(port.ItemRef{ID: c.Item}, c.AddDependencies)
	}
	for _, f := range a.Plans {
		prop.Depths = appendOnce(prop.Depths, port.ItemRef{ID: f.Unit, Ref: string(f.UnitRef)})
	}
	if a.InterfaceList != nil {
		for _, u := range a.InterfaceList.Affected {
			prop.Depths = appendOnce(prop.Depths, port.ItemRef{ID: u})
		}
	}
	for _, u := range matterUnits(s, p) {
		prop.Depths = appendOnce(prop.Depths, port.ItemRef{ID: u})
	}
	empty := len(prop.Cycle.Items)+len(prop.Cycle.Constraints)+len(prop.Counterparts)+len(prop.Depths) == 0
	return prop, !empty
}

// matterUnits returns the members of the batches a conclusion on a
// plan-check-failed entry concerns: the entries the run took, and the
// batches their units are in.
func matterUnits(s *core.Snapshot, p core.RunInput) []ids.ItemID {
	v := s.Sessions[p.Session]
	if v == nil || v.Object.Kind != core.ObjectTask {
		return nil
	}
	t := s.Tasks[ids.ItemID(v.Object.ID)]
	if t == nil {
		return nil
	}
	var units []ids.ItemID
	for _, e := range t.Queue {
		if e.Taken != p.Run || e.Origin != flow.OriginPlanCheckFailed {
			continue
		}
		for _, u := range e.Units {
			units = appendOnce(units, u)
			for _, b := range s.ProjectView.Batches {
				if slices.ContainsFunc(b.Members, func(m flow.BatchUnit) bool { return m.Unit == u }) {
					for _, m := range b.Members {
						units = appendOnce(units, m.Unit)
					}
				}
			}
		}
	}
	return units
}

// collationProposal proposes the next batch of the running collation the
// result is the dispatcher's conclusions of: the waits of its adopted
// members and those of the earlier batches that pass. A batch without waits
// has nothing to check. The collation is the entry the rule of the
// conclusions finds for the run, also before the start's result names the
// session on it.
func collationProposal(s *core.Snapshot, p core.RunInput, r *kinds.DispatcherPlanCheck, done []core.ConstraintCheck) (core.ConstraintProposal, bool) {
	i := entryOfRun(s, p)
	if i < 0 || s.ProjectView.DispatcherQueue[i].Kind != flow.DispatcherCollation {
		return core.ConstraintProposal{}, false
	}
	var earlier []port.ProposedConstraint
	for _, no := range s.ProjectView.DispatcherQueue[i].Batches {
		j := slices.IndexFunc(s.ProjectView.Batches, func(b core.Batch) bool { return b.No == no })
		if j < 0 {
			continue
		}
		waits, passes := batchWaits(s, s.ProjectView.Batches[j], r)
		k := slices.IndexFunc(done, func(c core.ConstraintCheck) bool { return c.Key == core.CheckBatch(no) })
		switch {
		case k < 0 && len(waits) > 0:
			prop := core.ConstraintProposal{Key: core.CheckBatch(no)}
			prop.Cycle.Constraints = slices.Concat(earlier, waits)
			for _, w := range waits {
				prop.Counterparts = appendOnce(prop.Counterparts, w.Counterpart.ID)
			}
			return prop, true
		case k >= 0 && passes && !done[k].Cycle && len(done[k].Missing) == 0:
			earlier = append(earlier, waits...)
		}
	}
	return core.ConstraintProposal{}, false
}

// batchWaits returns the waits the conclusions r give the adopted members of
// b, and whether the batch passes by them: every adopted member has a
// conclusion of start or wait. A member is adopted while its version is
// pending or failed and its unit has not ended.
func batchWaits(s *core.Snapshot, b core.Batch, r *kinds.DispatcherPlanCheck) ([]port.ProposedConstraint, bool) {
	var waits []port.ProposedConstraint
	passes := true
	for _, m := range b.Members {
		u := s.Units[m.Unit]
		if u == nil || u.Ledger.Status.Ended() || !slices.ContainsFunc(u.Ledger.Versions, func(v port.PlanVersion) bool {
			return v.Version == m.Version && (v.State == port.PlanVersionStatePending || v.State == port.PlanVersionStateFailed)
		}) {
			continue
		}
		c := slices.IndexFunc(r.Units, func(c kinds.UnitConclusion) bool { return c.Unit == m.Unit && c.Version == m.Version })
		switch {
		case c < 0:
			passes = false
		case r.Units[c].Conclusion == kinds.PlanConclusionWait:
			for _, on := range r.Units[c].On {
				waits = append(waits, port.ProposedConstraint{
					Kind: port.ConstraintKindWait, Waiting: port.ItemRef{ID: m.Unit}, Counterpart: port.ItemRef{ID: on},
				})
			}
		case r.Units[c].Conclusion != kinds.PlanConclusionStart:
			passes = false
		}
	}
	return waits, passes
}
