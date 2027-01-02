package decidetest

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// maxChecks bounds the proposals Prepare asks for one input; a proposal
// function still proposing after that many does not end.
const maxChecks = 64

var checkBy = port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: "the model checks a proposal"}

// Prepare returns the preparation stage of the plan scenarios over r
// (design-flow "计划的生效"). Every file an architect's result names, its plan
// files and its interface list, has a copy, under a digest of its path.
// Each proposal of r's proposal function is checked on a clone of the
// world's ledger: a counterpart the snapshot does not hold is missing, and
// each wait proposed between items the snapshot holds is started on the
// clone, where a refusal with a cycle error is a cycle through the items it
// names. The chain depths are not computed, so every depth is zero.
// Proposed items, dependencies and constraints naming an item by reference
// are not modelled and fail the stage, as does a proposal function that
// does not end.
func Prepare(r *core.Rules) func(*modelcheck.World, core.Input) (core.Input, error) {
	propose, _ := r.Proposals()
	return func(w *modelcheck.World, in core.Input) (core.Input, error) {
		p := &core.Prepared{}
		if run, ok := in.Payload.(core.RunInput); ok {
			if a, ok := run.Result.(*kinds.ArchitectResult); ok && a != nil {
				for _, f := range a.Plans {
					p.Copies = addCopy(p.Copies, string(f.Path))
				}
				if a.InterfaceList != nil {
					p.Copies = addCopy(p.Copies, string(a.InterfaceList.Path))
				}
			}
		}
		for propose != nil {
			prop, more := propose(w.Snapshot, in, p.Checks)
			if !more {
				break
			}
			if len(p.Checks) == maxChecks {
				return core.Input{}, fmt.Errorf("decidetest: the proposals for input %s do not end", in.Identity)
			}
			c, err := check(w, prop)
			if err != nil {
				return core.Input{}, err
			}
			p.Checks = append(p.Checks, c)
		}
		if len(p.Copies)+len(p.Checks) > 0 {
			in.Prepared = p
		}
		return in, nil
	}
}

func addCopy(copies []core.PlanCopy, file string) []core.PlanCopy {
	if slices.ContainsFunc(copies, func(c core.PlanCopy) bool { return c.Path == file }) {
		return copies
	}
	sum := sha256.Sum256([]byte(file))
	digest := hex.EncodeToString(sum[:])
	return append(copies, core.PlanCopy{Path: file, Found: true, Digest: digest, CopyPath: path.Join(".workflow/versions", digest, path.Base(file))})
}

func check(w *modelcheck.World, prop core.ConstraintProposal) (core.ConstraintCheck, error) {
	c := core.ConstraintCheck{Key: prop.Key}
	if len(prop.Cycle.Items) > 0 {
		return c, fmt.Errorf("decidetest: proposal %s proposes items, which the model does not prepare", prop.Key)
	}
	known := core.RelationsOf(w.Snapshot).Info
	for _, id := range prop.Counterparts {
		if _, ok := known[id]; !ok {
			c.Missing = append(c.Missing, id)
		}
	}
	l := w.Ledger.Clone()
	for _, pc := range prop.Cycle.Constraints {
		if pc.Kind != port.ConstraintKindWait || pc.Waiting.ID == "" || pc.Counterpart.ID == "" {
			return c, fmt.Errorf("decidetest: proposal %s has a %s constraint the model does not prepare", prop.Key, pc.Kind)
		}
		if slices.Contains(c.Missing, pc.Counterpart.ID) {
			continue
		}
		_, _, err := l.Apply(port.StartWait{Unit: pc.Waiting.ID, On: pc.Counterpart.ID, By: checkBy}, w.Snapshot.Now)
		var cycle *port.CycleError
		switch {
		case errors.As(err, &cycle):
			c.Cycle, c.CycleItems = true, slices.Clone(cycle.Items)
			return c, nil
		case err != nil:
			return c, fmt.Errorf("decidetest: proposal %s: %w", prop.Key, err)
		}
	}
	return c, nil
}

// Verdicts are the conclusions a dispatcher session working on a collation
// gives in the plan scenarios: each combination of Conclusions over the
// adopted members of the collation's batches, a member being adopted while
// its unit has not ended and its version there is pending or failed. When no
// member is adopted any more, the members the run's start handed the session
// (SessionStarts) take their place, with the versions handed; a run handed
// none gives no conclusion, since a result without units is not valid. A wait
// or a conflict names the next member, the last the first, and a
// single member gets neither. With Partial, while no adopted member has a
// conclusion yet, one more result gives every member but the last a start
// and the last none. A session gives its conclusions only once its queue
// entry names it, that is after its start's result was processed; before,
// its run can end only in the adverse ways of SessionRuns.
type Verdicts struct {
	Conclusions []kinds.PlanConclusion
	Partial     bool
}

// architectEnv returns the entry of World.Env recording that a run of the
// plan scenarios' architect ended with the i-th of PlanRuns' results.
func architectEnv(i int) string { return "decidetest.architect result " + strconv.Itoa(i) }

// PlanRuns returns the source of the ends of the runs in progress in the
// plan scenarios: SessionRuns whose valid results are, for an architect's
// session, each of architect that no run ended with before, and the
// conclusions of verdicts for a dispatcher's. Each result of architect is so
// given at most once in a scenario, recorded in World.Env: a run resumed
// after the architect gave them all has no valid result and stays in
// progress. This bounds the round trips of plans between the architect and
// the collations, which the engine bounds by the loop limit of design-flow
// "上限和策略参数", a rule the plan scenarios do not run. Only a
// dispatcher's run also ends in the adverse ways; the runs of other sessions
// end only with their valid results.
func PlanRuns(architect []*kinds.ArchitectResult, verdicts Verdicts) modelcheck.Source {
	runs := sessionRuns(func(w *modelcheck.World, s modelcheck.Session) []kinds.Result {
		switch s.Role {
		case modelcheck.RoleArchitect:
			var out []kinds.Result
			for i, a := range architect {
				if _, given := w.Env[architectEnv(i)]; !given {
					out = append(out, a)
				}
			}
			return out
		case modelcheck.RoleDispatcher:
			return verdicts.results(w, s)
		}
		return nil
	}, func(w *modelcheck.World, res kinds.Result) {
		i := slices.IndexFunc(architect, func(a *kinds.ArchitectResult) bool { return kinds.Result(a) == res })
		if i < 0 {
			return
		}
		if w.Env == nil {
			w.Env = map[string]string{}
		}
		w.Env[architectEnv(i)] = "given"
	})
	return modelcheck.Source{Name: runs.Name, Events: func(w *modelcheck.World) []modelcheck.Event {
		var others []string
		for of, run := range w.Runs {
			if of.Role != modelcheck.RoleDispatcher {
				others = append(others, "run "+string(run)+" ")
			}
		}
		return slices.DeleteFunc(runs.Events(w), func(e modelcheck.Event) bool {
			return e.Class != "" && slices.ContainsFunc(others, func(prefix string) bool { return strings.HasPrefix(e.Label, prefix) })
		})
	}}
}

func (v Verdicts) results(w *modelcheck.World, s modelcheck.Session) []kinds.Result {
	session := w.Agent.Runs[w.Runs[s]].Session
	queue := w.Snapshot.ProjectView.DispatcherQueue
	i := slices.IndexFunc(queue, func(e core.DispatcherEntry) bool {
		return e.Running && e.Kind == flow.DispatcherCollation && e.Session == session
	})
	if i < 0 {
		return nil
	}
	members, concluded := adoptedMembers(w.Snapshot, queue[i])
	if len(members) == 0 {
		members = handedMembers(w, w.Runs[s])
	}
	if len(members) == 0 {
		return nil
	}
	var out []kinds.Result
	var build func(k int, units []kinds.UnitConclusion)
	build = func(k int, units []kinds.UnitConclusion) {
		if k == len(members) {
			out = append(out, planCheck(units))
			return
		}
		m := members[k]
		for _, c := range v.Conclusions {
			u := kinds.UnitConclusion{Unit: m.Unit, Version: m.Version, Conclusion: c}
			if c == kinds.PlanConclusionWait || c == kinds.PlanConclusionConflict {
				if len(members) == 1 {
					continue
				}
				u.On = []ids.ItemID{members[(k+1)%len(members)].Unit}
			}
			build(k+1, append(slices.Clip(units), u))
		}
	}
	build(0, nil)
	if v.Partial && !concluded && len(members) > 1 {
		var units []kinds.UnitConclusion
		for _, m := range members[:len(members)-1] {
			units = append(units, kinds.UnitConclusion{Unit: m.Unit, Version: m.Version, Conclusion: kinds.PlanConclusionStart})
		}
		out = append(out, planCheck(units))
	}
	return out
}

func planCheck(units []kinds.UnitConclusion) *kinds.DispatcherPlanCheck {
	return &kinds.DispatcherPlanCheck{Envelope: kinds.Envelope{Kind: kinds.KindDispatcherPlanCheck}, Units: units}
}

// adoptedMembers returns the adopted members of entry e's batches in e's
// order, and whether any of them has a conclusion in its batch's notes.
func adoptedMembers(s *core.Snapshot, e core.DispatcherEntry) ([]flow.BatchUnit, bool) {
	var members []flow.BatchUnit
	concluded := false
	for _, no := range e.Batches {
		i := slices.IndexFunc(s.ProjectView.Batches, func(b core.Batch) bool { return b.No == no })
		if i < 0 {
			continue
		}
		b := s.ProjectView.Batches[i]
		for _, m := range b.Members {
			u := s.Units[m.Unit]
			if u == nil || u.Ledger.Status.Ended() || !slices.ContainsFunc(u.Ledger.Versions, func(v port.PlanVersion) bool {
				return v.Version == m.Version && (v.State == port.PlanVersionStatePending || v.State == port.PlanVersionStateFailed)
			}) {
				continue
			}
			members = append(members, m)
			concluded = concluded || slices.ContainsFunc(b.Notes, func(n core.MemberNote) bool { return n.Unit == m.Unit && n.Conclusion != "" })
		}
	}
	return members, concluded
}

// Property25 is property 25 of design-flow "算法保持的性质和验证" as the
// model sees it: the project has at most one entry of its dispatcher queue in
// progress and at most one run of a dispatcher session in progress, and no
// start resumes a dispatcher session after the session's end was recorded,
// which the engine records once it has handled the session's conclusion.
func Property25() modelcheck.Property {
	return modelcheck.Property{Name: "property 25", State: oneDispatch}
}

func oneDispatch(w *modelcheck.World) error {
	s := w.Snapshot
	var entries []int64
	for _, e := range s.ProjectView.DispatcherQueue {
		if e.Running {
			entries = append(entries, e.No)
		}
	}
	if len(entries) > 1 {
		return fmt.Errorf("the dispatcher queue has the entries %v in progress", entries)
	}
	var runs []ids.RunID
	for id, r := range s.Runs {
		if v := s.Sessions[r.Session]; v != nil && v.Role == port.SessionKindDispatcher && !r.Ended {
			runs = append(runs, id)
		}
	}
	if len(runs) > 1 {
		slices.Sort(runs)
		return fmt.Errorf("the dispatcher runs %v are in progress", runs)
	}
	ended := map[ids.SessionID]bool{}
	for _, r := range w.Actions {
		switch r.Action.Kind {
		case core.ActionEndSession:
			ended[ids.SessionID(r.Action.Object.ID)] = true
		case core.ActionStartDispatcher:
			if b, err := core.DecodeSessionBrief(r.Action); err == nil && b.Session != "" && ended[b.Session] {
				return fmt.Errorf("action %s resumes the dispatcher session %s after its end was recorded", r.Action.Key, b.Session)
			}
		}
	}
	return nil
}

// PlansSettled is the end of the plan scenarios: no input, ledger change,
// train event or external change waits to be processed and no recorded
// action is unfinished; the dispatcher queue is empty and no dispatcher
// session has a run; every batch left has failed, still fails for some
// unit and names each unit it fails for in an entry of origin
// plan-check-failed in its task's architect's queue; and each unit whose
// latest plan version is pending or failed is a member of such a batch. A
// failed batch waits for the architect's conclusion, which the rules of
// "交给 architect 的事和它的结论" apply; one that fails for no unit any more
// is formed again at the queue's next step.
func PlansSettled(w *modelcheck.World) bool {
	s := w.Snapshot
	switch {
	case len(w.Pending)+len(w.Changes)+len(w.TrainEvents)+len(w.External) > 0,
		slices.ContainsFunc(w.Actions, func(r modelcheck.ActionRecord) bool { return r.Phase != modelcheck.PhaseFinished }),
		len(s.ProjectView.DispatcherQueue) > 0:
		return false
	}
	for of := range w.Runs {
		if of.Role == modelcheck.RoleDispatcher {
			return false
		}
	}
	for _, b := range s.ProjectView.Batches {
		if b.Stage != flow.BatchFailed {
			return false
		}
		t, units := s.Tasks[b.Task], failingUnits(s, b)
		if len(units) == 0 {
			return false
		}
		for _, unit := range units {
			if t == nil || !slices.ContainsFunc(t.Queue, func(e core.QueueEntry) bool {
				return e.Origin == flow.OriginPlanCheckFailed && slices.Contains(e.Units, unit)
			}) {
				return false
			}
		}
	}
	for id, u := range s.Units {
		l, ok := latestVersion(u.Ledger.Versions)
		if !ok || u.Ledger.Status.Ended() || l.State != port.PlanVersionStatePending && l.State != port.PlanVersionStateFailed {
			continue
		}
		if !slices.ContainsFunc(s.ProjectView.Batches, func(b core.Batch) bool {
			return slices.ContainsFunc(b.Members, func(m flow.BatchUnit) bool { return m.Unit == id })
		}) {
			return false
		}
	}
	return true
}

// failingUnits returns the units the failed batch b still fails for, as the
// queue's next step reads them: each unit of Failed that has not ended and
// whose note is not handled.
func failingUnits(s *core.Snapshot, b core.Batch) []ids.ItemID {
	var units []ids.ItemID
	for _, unit := range b.Failed {
		if u := s.Units[unit]; u != nil && u.Ledger.Status.Ended() {
			continue
		}
		if i := slices.IndexFunc(b.Notes, func(n core.MemberNote) bool { return n.Unit == unit }); i >= 0 && b.Notes[i].Handled {
			continue
		}
		units = append(units, unit)
	}
	return units
}

func latestVersion(versions []port.PlanVersion) (port.PlanVersion, bool) {
	var l port.PlanVersion
	for _, v := range versions {
		if v.Version > l.Version {
			l = v
		}
	}
	return l, l.Version > 0
}
