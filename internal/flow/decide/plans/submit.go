package plans

import (
	"fmt"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The reasons the engine gives the ledger for the writes of the submission.
const (
	reasonSubmitted = "the architect returned a new plan version"
	reasonTask      = "the architect changed the task's units"
	reasonHalted    = "the architect returned a new plan for the started unit"
)

// planSource is what a version is registered from.
type planSource struct {
	copyPath, digest string
	worktree, code   bool
	credentials      []string
}

func (p planSource) register(unit ids.ItemID) port.RegisterPlanVersion {
	return port.RegisterPlanVersion{
		Item: unit, CopyPath: p.copyPath, Digest: p.digest, NeedsWorktree: p.worktree, ChangesCode: p.code,
		Credentials: slices.Clone(p.credentials), By: engine(reasonSubmitted),
	}
}

// fromCopy returns the source of the plan file path, or the reason there is
// none.
func fromCopy(in core.Input, f kinds.PlanFile, subject string) (planSource, string) {
	if c, ok := in.Prepared.Copy(string(f.Path)); ok && c.Found {
		return planSource{c.CopyPath, c.Digest, f.Worktree, f.Code, f.Credentials}, ""
	}
	return planSource{}, fmt.Sprintf("the plan file %s of %s has no copy: the file does not exist", f.Path, subject)
}

// submitted is the rule of the cells of 交回新计划. A started unit is halted
// whether or not its plan file has a copy. A unit whose plan file has none
// is not a member of the batch holding the reason, so a plan-check-failed
// entry of its own names it.
func submitted(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	unit := ids.ItemID(o.ID)
	row := rowGeneral + string(inputSubmitted)
	discard := core.Plan{Row: row, Verdict: core.VerdictDiscard}
	a, run, ok := architectResult(in)
	u := s.Units[unit]
	state, err := s.UnitState(unit)
	if !ok || u == nil || err != nil {
		return discard
	}
	var w writes
	task := resultTask(s, in, u)
	if u.Ledger.Task != task {
		w.flow = append(w.flow, core.QueueWrite{Task: task, Entry: core.QueueEntry{
			Origin: flow.OriginPlanCheckFailed, Units: []ids.ItemID{unit}, Since: s.Now,
		}})
		return w.plan(row)
	}
	var src planSource
	var missing string
	switch i := slices.IndexFunc(a.Plans, func(f kinds.PlanFile) bool { return f.Unit == unit }); {
	case i >= 0:
		src, missing = fromCopy(in, a.Plans[i], "unit "+string(unit))
	case a.InterfaceList != nil && slices.Contains(a.InterfaceList.Affected, unit):
		src, missing = carried(u)
	default:
		return discard
	}
	base := batchFor(s, task, run)
	reasons := addReasons(base.Reasons, gateReasons(in)...)
	var bound []core.BoundWrite
	if missing != "" {
		base.Reasons = addReasons(reasons, missing)
		w.flow = append(w.flow, core.BatchWrite{Batch: base}, core.QueueWrite{Task: task, Entry: core.QueueEntry{
			Origin: flow.OriginPlanCheckFailed, Units: []ids.ItemID{unit}, Since: s.Now,
		}})
	} else {
		depth := depthOf(in, string(unit))
		w.ledger = append(w.ledger, src.register(unit))
		bound = []core.BoundWrite{{After: 0, Flow: func(r []port.WriteResult) (core.FlowWrite, error) {
			b := withMember(base, unit, r[0].Version, depth)
			b.Reasons = reasons
			return core.BatchWrite{Batch: b}, nil
		}}}
		for _, b := range s.ProjectView.Batches {
			if b.No != base.No && slices.ContainsFunc(b.Members, func(m flow.BatchUnit) bool { return m.Unit == unit }) {
				w.flow = append(w.flow, core.BatchWrite{Batch: without(b, unit)})
			}
		}
	}
	p := w.plan(row)
	p.Bound = bound
	if slices.Contains(startedStates, state) {
		after, _ := latest(u.Ledger.Versions)
		e := halt(s, unit, after.Version, engine(reasonHalted))
		p.Ledger = append(p.Ledger, e.ledger...)
		p.Actions = e.actions
	}
	return p
}

// carried returns the source of an affected unit: its latest version's copy,
// flags and credentials.
func carried(u *core.UnitView) (planSource, string) {
	v, ok := latest(u.Ledger.Versions)
	if !ok {
		return planSource{}, fmt.Sprintf("unit %s is named as affected and has no plan version", u.Ledger.ID)
	}
	return planSource{v.CopyPath, v.Digest, v.NeedsWorktree, v.ChangesCode, v.Credentials}, ""
}

// architectResult returns the architect result a run input carries and its
// run.
func architectResult(in core.Input) (*kinds.ArchitectResult, ids.RunID, bool) {
	r, ok := in.Payload.(core.RunInput)
	if !ok {
		return nil, "", false
	}
	a, ok := r.Result.(*kinds.ArchitectResult)
	return a, r.Run, ok && a != nil
}

// sessionTask returns the task of the architect session whose result in is.
func sessionTask(s *core.Snapshot, in core.Input) ids.ItemID {
	if r, ok := in.Payload.(core.RunInput); ok {
		if v := s.Sessions[r.Session]; v != nil && v.Role == port.SessionKindArchitect && v.Object.Kind == core.ObjectTask {
			return ids.ItemID(v.Object.ID)
		}
	}
	return ""
}

// batchFor returns the unsettled batch the run formed, or the batch its
// first version forms.
func batchFor(s *core.Snapshot, task ids.ItemID, run ids.RunID) core.Batch {
	for _, b := range s.ProjectView.Batches {
		if b.Run == run {
			return b
		}
	}
	return core.Batch{Task: task, Stage: flow.BatchValidating, Since: s.Now, Run: run}
}

// without returns b with unit and what is said of it taken out.
func without(b core.Batch, unit ids.ItemID) core.Batch {
	b.Members = slices.DeleteFunc(slices.Clone(b.Members), func(m flow.BatchUnit) bool { return m.Unit == unit })
	b.Failed = slices.DeleteFunc(slices.Clone(b.Failed), func(f ids.ItemID) bool { return f == unit })
	b.Notes = slices.DeleteFunc(slices.Clone(b.Notes), func(n core.MemberNote) bool { return n.Unit == unit })
	return b
}

// withMember returns b with unit and its version, and a note of its depth.
func withMember(b core.Batch, unit ids.ItemID, version, depth int) core.Batch {
	b = without(b, unit)
	b.Members = append(b.Members, flow.BatchUnit{Unit: unit, Version: version})
	b.Notes = append(b.Notes, core.MemberNote{Unit: unit, Depth: depth})
	return b
}

// addReasons returns rs with each of more that it lacks.
func addReasons(rs []string, more ...string) []string {
	rs = slices.Clone(rs)
	for _, m := range more {
		if !slices.Contains(rs, m) {
			rs = append(rs, m)
		}
	}
	return slices.Clip(rs)
}

// gateReasons returns why the result's constraint check failed, none when it
// passed or was not made.
func gateReasons(in core.Input) []string {
	c, ok := in.Prepared.Check(core.CheckResult)
	if !ok {
		return nil
	}
	var rs []string
	if c.Cycle {
		members := slices.Concat(c.CycleRefs, idTexts(c.CycleItems))
		rs = append(rs, "the dependencies make a cycle through "+strings.Join(members, ", "))
	}
	if len(c.Missing) > 0 {
		rs = append(rs, "the dependencies name items the ledger lacks: "+strings.Join(idTexts(c.Missing), ", "))
	}
	return rs
}

func idTexts(items []ids.ItemID) []string {
	texts := make([]string, len(items))
	for i, id := range items {
		texts[i] = string(id)
	}
	return texts
}

func depthOf(in core.Input, key string) int {
	c, _ := in.Prepared.Check(core.CheckResult)
	return c.Depths[key]
}
