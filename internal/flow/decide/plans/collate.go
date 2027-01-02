package plans

import (
	"slices"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// collated is the rule of the dispatcher queue's row 对照计划的结论: the
// batches of the running collation, in the order they were returned, take
// effect or fail by the conclusions, and the session ends. A conclusion on a
// member not adopted is ignored. When an adopted member has none, the
// conclusions go into the notes, nothing is executed and the session stays
// for the queue's next step to resume.
func collated(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	row := rowDispatcher + string(inputCollated)
	r, _ := in.Payload.(core.RunInput)
	res, ok := r.Result.(*kinds.DispatcherPlanCheck)
	if !ok || res == nil {
		return core.Plan{Row: row, Verdict: core.VerdictDiscard}
	}
	w := writes{flow: append(runProcessed(r), dispatch.Returned(s, in)...)}
	end := []core.Action{core.EndSessionAction(s.Project, r.Session)}
	i := entryOfRun(s, r)
	if i < 0 || s.ProjectView.DispatcherQueue[i].Kind != flow.DispatcherCollation {
		p := w.plan(row)
		p.Actions = end
		return p
	}
	e := s.ProjectView.DispatcherQueue[i]
	batches := entryBatches(s, e)
	complete := true
	for j, b := range batches {
		var all bool
		batches[j].Notes, all = noted(s, b, res)
		complete = complete && all
	}
	if !complete {
		for _, b := range batches {
			w.flow = append(w.flow, core.BatchWrite{Batch: b})
		}
		w.flow = append(w.flow, sessionMarked(s, r, i)...)
		return w.plan(row)
	}
	for _, b := range batches {
		decideBatch(s, in, b, &w)
	}
	w.flow = append(w.flow, core.DispatcherWrite{Entry: e, Settled: true})
	p := w.plan(row)
	p.Actions = end
	return p
}

// decideBatch adds the writes of batch b, whose notes hold the conclusions:
// it passes when every adopted member starts or waits and its constraint
// check found neither a cycle nor a missing counterpart, which fails every
// member that waits.
func decideBatch(s *core.Snapshot, in core.Input, b core.Batch, w *writes) {
	check, _ := in.Prepared.Check(core.CheckBatch(b.No))
	refused := check.Cycle || len(check.Missing) > 0
	if refused {
		c := check
		c.Key = core.CheckResult
		b.Reasons = addReasons(b.Reasons, gateReasons(core.Input{Prepared: &core.Prepared{Checks: []core.ConstraintCheck{c}}})...)
	}
	var members, failing []ids.ItemID
	for _, m := range adopted(s, b) {
		members = append(members, m.Unit)
		n, _ := noteOf(b, m.Unit)
		if (n.Conclusion != kinds.PlanConclusionStart && n.Conclusion != kinds.PlanConclusionWait) ||
			(refused && n.Conclusion == kinds.PlanConclusionWait) {
			failing = append(failing, m.Unit)
		}
	}
	if len(failing) == 0 {
		b.Stage = flow.BatchPassed
		takeEffect(s, b, members, w)
		return
	}
	b.Failed = failing
	inline(withBatch(s, b), inputFailed, failing, w)
	conflictEntries(s, b, w)
	b.Stage = flow.BatchFailed
	w.flow = append(w.flow, core.BatchWrite{Batch: b})
}

// noted returns the notes of b with the conclusions res gives its adopted
// members, and whether each of them has one. A member res gives none keeps
// the conclusion an earlier result gave on its version: a note is reset
// whenever the member's version in b changes, so a note with a conclusion
// is one on the version b holds.
func noted(s *core.Snapshot, b core.Batch, res *kinds.DispatcherPlanCheck) ([]core.MemberNote, bool) {
	notes := slices.Clone(b.Notes)
	complete := true
	for _, m := range adopted(s, b) {
		k := slices.IndexFunc(notes, func(x core.MemberNote) bool { return x.Unit == m.Unit })
		c := slices.IndexFunc(res.Units, func(c kinds.UnitConclusion) bool { return c.Unit == m.Unit && c.Version == m.Version })
		switch {
		case c >= 0:
			u := res.Units[c]
			n := core.MemberNote{Unit: m.Unit, Conclusion: u.Conclusion, On: u.On, Explanation: u.Explanation, Missing: u.Missing}
			if k >= 0 {
				n.Depth = notes[k].Depth
				notes[k] = n
			} else {
				notes = append(notes, n)
			}
		case k >= 0 && notes[k].Conclusion != "":
		default:
			complete = false
			if k < 0 {
				notes = append(notes, core.MemberNote{Unit: m.Unit})
			}
		}
	}
	return notes, complete
}

// adopted returns the members of b whose conclusions are adopted: the unit
// has not ended and its version there is still pending or failed.
func adopted(s *core.Snapshot, b core.Batch) []flow.BatchUnit {
	var out []flow.BatchUnit
	for _, m := range b.Members {
		u := s.Units[m.Unit]
		if u != nil && !u.Ledger.Status.Ended() && slices.ContainsFunc(u.Ledger.Versions, func(v port.PlanVersion) bool {
			return v.Version == m.Version && (v.State == port.PlanVersionStatePending || v.State == port.PlanVersionStateFailed)
		}) {
			out = append(out, m)
		}
	}
	return out
}

// entryBatches returns the batches of entry e that s holds, in e's order.
func entryBatches(s *core.Snapshot, e core.DispatcherEntry) []core.Batch {
	var out []core.Batch
	for _, no := range e.Batches {
		if i := slices.IndexFunc(s.ProjectView.Batches, func(b core.Batch) bool { return b.No == no }); i >= 0 {
			out = append(out, s.ProjectView.Batches[i])
		}
	}
	return out
}

// stopped is the rule of the dispatcher queue's row 已经停下: the session
// ends and its entry stays at the front, waiting for a new session.
func stopped(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	row := rowDispatcher + string(inputStopped)
	r, ok := in.Payload.(core.RunInput)
	if !ok {
		return core.Plan{Row: row, Verdict: core.VerdictDiscard}
	}
	w := writes{flow: append(core.RunStallsCleared(projectRef, r.Run), runProcessed(r)...)}
	if i := entryOfRun(s, r); i >= 0 {
		e := s.ProjectView.DispatcherQueue[i]
		e.Running, e.Session = false, ""
		w.flow = append(w.flow, core.DispatcherWrite{Entry: e})
	}
	p := w.plan(row)
	p.Actions = []core.Action{core.EndSessionAction(s.Project, r.Session)}
	return p
}

// runProcessed returns the write that records r's run, whose outcome is
// being processed, as processed: no longer the dispatcher run, and not
// recorded as it again by the start's result when that is processed later.
func runProcessed(r core.RunInput) []core.FlowWrite {
	return []core.FlowWrite{core.DispatcherRunWrite{Run: r.Run, Processed: true}}
}

// sessionMarked returns the write that records the session of run r on the
// running entry i when the entry names none, the start's result not processed
// yet, and nothing otherwise: that result then finds the entry marked and
// does not record the session on it again.
func sessionMarked(s *core.Snapshot, r core.RunInput, i int) []core.FlowWrite {
	if i < 0 || s.ProjectView.DispatcherQueue[i].Session != "" {
		return nil
	}
	e := s.ProjectView.DispatcherQueue[i]
	e.Session = r.Session
	if v := s.Runs[r.Run]; v != nil {
		e.Session = v.Session
	}
	return []core.FlowWrite{core.DispatcherWrite{Entry: e}}
}

// entryOfRun returns the index of the running entry run r worked on, or -1:
// the entry of the run's session, else the only running entry while it names
// no session, the start's result not processed yet, when no other dispatcher
// run is in flight. The run's session need not be the newest dispatcher
// session: an earlier one whose end is not executed yet may tie with it.
func entryOfRun(s *core.Snapshot, r core.RunInput) int {
	session, q := r.Session, s.ProjectView.DispatcherQueue
	if v := s.Runs[r.Run]; v != nil {
		session = v.Session
	}
	if i := slices.IndexFunc(q, func(e core.DispatcherEntry) bool { return e.Running && e.Session == session }); session != "" && i >= 0 {
		return i
	}
	other := slices.ContainsFunc(s.RunsOf(projectRef), func(v core.RunView) bool {
		o := s.Sessions[v.Session]
		return v.ID != r.Run && o != nil && o.Role == port.SessionKindDispatcher
	})
	i := slices.IndexFunc(q, func(e core.DispatcherEntry) bool { return e.Running })
	if other || i < 0 || q[i].Session != "" ||
		slices.ContainsFunc(q[i+1:], func(e core.DispatcherEntry) bool { return e.Running }) {
		return -1
	}
	return i
}

// invalid is the rule of the dispatcher queue's row 没有合法的结果: the
// queue's next step resumes the session, until a run that counts reaches the
// policy's limit and the stall is recorded.
func invalid(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	row := rowDispatcher + string(inputInvalid)
	r, ok := in.Payload.(core.RunInput)
	if !ok {
		return core.Plan{Row: row, Verdict: core.VerdictDiscard}
	}
	w := writes{flow: append(core.RunStallsCleared(projectRef, r.Run), runProcessed(r)...)}
	k := r.Outcome.Kind
	counts := k == port.OutcomeNoResult || k == port.OutcomeInvalidResult || (k == port.OutcomeLost && !r.Outcome.NeverConfirmedStarted)
	limit := s.ProjectView.Policy.Loops.InvalidResults
	if v := s.Sessions[r.Session]; v != nil && counts && limit > 0 && v.InvalidRuns >= limit {
		w.flow = append(w.flow, core.StallWrite{Kind: flow.StallNoValidResult, Object: projectRef, Run: r.Run})
	}
	w.flow = append(w.flow, sessionMarked(s, r, entryOfRun(s, r))...)
	return w.plan(row)
}

// during is the rule of the dispatcher queue's row 对照期间批里的单元撤销、
// 计划收回，或写明按原计划继续: the collation goes on, and its conclusions
// on those units are not adopted when they arrive.
func during(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
	return core.Plan{Row: rowDispatcher + string(inputDuring), Verdict: core.VerdictApply}
}

// ConcludeMatter returns the writes of an architect's conclusion on an entry
// of origin plan-check-failed or definition-conflict: the notes of the
// entry's units in their failed batches handled, so the batches are formed
// again and validated, and the units the result keeps on their current plan
// continuing as planned. A batch is written once, without every kept unit
// it held. It returns false for an entry of another origin.
func ConcludeMatter(s *core.Snapshot, in core.Input, entry core.QueueEntry) ([]port.LedgerWrite, []core.FlowWrite, bool) {
	if entry.Origin != flow.OriginPlanCheckFailed && entry.Origin != flow.OriginDefinitionConflict {
		return nil, nil, false
	}
	var kept []ids.ItemID
	if a, _, ok := architectResult(in); ok {
		for _, u := range entry.Units {
			if slices.Contains(a.KeepPlans, u) {
				kept = append(kept, u)
			}
		}
	}
	var w writes
	written := make(map[int64]int)
	for _, b := range handled(s, entry.Units, kept) {
		written[b.Batch.No] = len(w.flow)
		w.flow = append(w.flow, b)
	}
	for _, u := range kept {
		ledger, flows := ContinueAsPlanned(s, u)
		w.ledger = append(w.ledger, ledger...)
		for _, f := range flows {
			b, ok := f.(core.BatchWrite)
			if !ok {
				w.flow = append(w.flow, f)
				continue
			}
			if i, ok := written[b.Batch.No]; ok {
				if prev, ok := w.flow[i].(core.BatchWrite); ok {
					prev.Batch = without(prev.Batch, u)
					w.flow[i] = prev
				}
				continue
			}
			written[b.Batch.No] = len(w.flow)
			w.flow = append(w.flow, b)
		}
	}
	return w.ledger, w.flow, true
}

// handled returns the writes of the failed batches holding any of units,
// with the notes of units marked handled and the units in drop taken out.
func handled(s *core.Snapshot, units, drop []ids.ItemID) []core.BatchWrite {
	var out []core.BatchWrite
	for _, b := range s.ProjectView.Batches {
		if b.Stage != flow.BatchFailed {
			continue
		}
		changed := false
		b.Notes = slices.Clone(b.Notes)
		for _, u := range units {
			switch i := slices.IndexFunc(b.Notes, func(n core.MemberNote) bool { return n.Unit == u }); {
			case !slices.ContainsFunc(b.Members, func(m flow.BatchUnit) bool { return m.Unit == u }):
				continue
			case slices.Contains(drop, u):
				b = without(b, u)
			case i >= 0:
				b.Notes[i].Handled = true
			default:
				b.Notes = append(b.Notes, core.MemberNote{Unit: u, Handled: true})
			}
			changed = true
		}
		if changed {
			out = append(out, core.BatchWrite{Batch: b})
		}
	}
	return out
}
