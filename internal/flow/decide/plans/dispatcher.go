package plans

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var projectRef = core.ObjectRef{Kind: core.ObjectProject}

// dispatcherNext is the next step of the project's dispatcher queue: it
// validates the batches waiting for it, forms again each failed batch whose
// reasons are all handled or moot, settles the plan changes that are, drops
// the emptied batches waiting for collation, and then starts a dispatcher
// session on the front entry or resumes the one working on it. The writes of
// the batches stand whether or not allowed lets the start go ahead.
func dispatcherNext(s *core.Snapshot, allowed func(core.ActionKind) bool) (core.Next, bool) {
	q := &queue{entries: slices.Clone(s.ProjectView.DispatcherQueue)}
	var w writes
	for _, b := range s.ProjectView.Batches {
		switch {
		case b.Stage == flow.BatchValidating:
			validate(s, b, q, &w)
		case b.Stage == flow.BatchFailed && reformable(s, b):
			validate(s, reform(s, b), q, &w)
		}
	}
	settle(s, "", &w)
	q.dropEmptied(s, &w)
	n := core.Next{Object: projectRef, Row: rowQueue, Ledger: w.ledger, Flow: w.flow}
	start, started, wait := q.start(s)
	switch {
	case start != nil && allowed(core.ActionStartDispatcher):
		n.Action, q = start, started
	case start != nil:
		wait = "dispatch-held-back"
	}
	n.Wait = wait
	n.Flow = append(n.Flow, q.writes()...)
	return n, n.Action != nil || n.Wait != "" || len(n.Ledger)+len(n.Flow) > 0
}

// validate decides the batch b, at stage validating: it fails when it
// breaks a rule of design-flow "计划的生效", takes effect at once when there
// is nothing to collate it with, and otherwise waits for collation in q. A
// batch that holds no version and no reason is settled; one that holds only
// reasons fails.
func validate(s *core.Snapshot, b core.Batch, q *queue, w *writes) {
	if len(b.Members) == 0 && b.Interfaces == 0 && len(b.Reasons) == 0 {
		w.flow = append(w.flow, core.BatchWrite{Batch: b, Settled: true})
		return
	}
	if slices.ContainsFunc(b.Members, func(m flow.BatchUnit) bool { return s.Units[m.Unit] == nil }) {
		return
	}
	if reasons := breaks(s, b); len(reasons) > 0 {
		b.Reasons, b.Failed = reasons, memberUnits(b)
		inline(withBatch(s, b), inputFailed, b.Failed, w)
		if v, ok := listVersion(s, b); ok {
			w.ledger = append(w.ledger, port.RecordEvent{Item: b.Task, Payload: port.PlanFailed{
				Version: v, Failure: port.PlanFailureValidation, Reason: strings.Join(reasons, "; "),
			}, By: engine(reasonFailed)})
		}
		b.Stage = flow.BatchFailed
		if len(b.Members) == 0 {
			w.flow = append(w.flow, core.QueueWrite{Task: b.Task, Entry: core.QueueEntry{Origin: flow.OriginPlanCheckFailed, Since: s.Now}})
		}
		w.flow = append(w.flow, core.BatchWrite{Batch: b, Settled: len(b.Members) == 0})
		return
	}
	if !alone(s, b) {
		b.Stage = flow.BatchCollating
		w.flow = append(w.flow, core.BatchWrite{Batch: b})
		q.collate(b.No, s.Now)
		return
	}
	b.Stage = flow.BatchPassed
	takeEffect(s, b, memberUnits(b), w)
}

// takeEffect adds the writes of batch b taking effect: units through
// 新版本成为当前版本, the interface list made current, the batch settled.
func takeEffect(s *core.Snapshot, b core.Batch, units []ids.ItemID, w *writes) {
	inline(withBatch(s, b), inputActivated, units, w)
	if v, ok := listVersion(s, b); ok {
		w.ledger = append(w.ledger, port.RecordEvent{Item: b.Task, Payload: port.PlanActivated{Version: v}, By: engine(reasonActivated)})
	}
	w.flow = append(w.flow, core.BatchWrite{Batch: b, Settled: true})
}

// breaks returns why b does not pass validation: its reasons, a member with
// more open work items or a longer dependency chain than the policy allows,
// and a task of several units without an interface list.
func breaks(s *core.Snapshot, b core.Batch) []string {
	rs := slices.Clone(b.Reasons)
	sizes := s.ProjectView.Policy.Sizes
	for _, m := range b.Members {
		if n := len(s.Units[m.Unit].Ledger.OpenWorkItems); sizes.WorkItemsPerUnit > 0 && n > sizes.WorkItemsPerUnit {
			rs = append(rs, fmt.Sprintf("unit %s has %d open work items, more than the limit %d", m.Unit, n, sizes.WorkItemsPerUnit))
		}
	}
	for _, n := range b.Notes {
		if sizes.DependencyDepth > 0 && n.Depth > sizes.DependencyDepth {
			rs = append(rs, fmt.Sprintf("the dependency chain of unit %s has %d levels, more than the limit %d", n.Unit, n.Depth, sizes.DependencyDepth))
		}
	}
	if t := s.Tasks[b.Task]; t != nil && b.Interfaces == 0 && t.Ledger.Current == 0 {
		open := 0
		for _, u := range t.Ledger.Units {
			if !u.Status.Ended() {
				open++
			}
		}
		if open > 1 {
			rs = append(rs, fmt.Sprintf("the task has %d units and no interface list", open))
		}
	}
	return rs
}

// alone reports whether b has nothing to be collated with: it holds only an
// interface list, or one unit and the project no other unit that has not
// ended.
func alone(s *core.Snapshot, b core.Batch) bool {
	switch len(b.Members) {
	case 0:
		return true
	case 1:
		for id, u := range s.Units {
			if id != b.Members[0].Unit && u.Ledger.Project == s.Project && !u.Ledger.Status.Ended() {
				return false
			}
		}
		return true
	}
	return false
}

// reformable reports whether each reason the failed batch b did not pass
// for is handled or moot: every member in Failed has a handled note or an
// ended unit. A failed member that took a newer version or was withdrawn
// or kept on its plan has left b and Failed, so when none is left the
// members that passed are formed again. A member s does not hold counts as
// ended, as in reform: the snapshot of the queue holds the open units.
func reformable(s *core.Snapshot, b core.Batch) bool {
	for _, unit := range b.Failed {
		u := s.Units[unit]
		if u == nil {
			continue
		}
		i := slices.IndexFunc(b.Notes, func(n core.MemberNote) bool { return n.Unit == unit })
		if !u.Ledger.Status.Ended() && (i < 0 || !b.Notes[i].Handled) {
			return false
		}
	}
	return true
}

// reform returns the batch formed again from b under its number: each
// member's and the interface list's latest version when that is pending or
// failed and in no other batch, with the members' depths.
func reform(s *core.Snapshot, b core.Batch) core.Batch {
	nb := core.Batch{No: b.No, Task: b.Task, Stage: flow.BatchValidating, Since: b.Since, Run: b.Run}
	for _, m := range b.Members {
		u := s.Units[m.Unit]
		if u == nil || u.Ledger.Status.Ended() || slices.ContainsFunc(s.ProjectView.Batches, func(o core.Batch) bool {
			return o.No != b.No && slices.ContainsFunc(o.Members, func(x flow.BatchUnit) bool { return x.Unit == m.Unit })
		}) {
			continue
		}
		v, ok := latestOpen(u.Ledger.Versions)
		if !ok {
			continue
		}
		nb.Members = append(nb.Members, flow.BatchUnit{Unit: m.Unit, Version: v})
		d := 0
		if i := slices.IndexFunc(b.Notes, func(n core.MemberNote) bool { return n.Unit == m.Unit }); i >= 0 {
			d = b.Notes[i].Depth
		}
		nb.Notes = append(nb.Notes, core.MemberNote{Unit: m.Unit, Depth: d})
	}
	if t := s.Tasks[b.Task]; t != nil && b.Interfaces > 0 {
		if v, ok := latestOpen(t.Ledger.Versions); ok && !slices.ContainsFunc(s.ProjectView.Batches, func(o core.Batch) bool {
			return o.No != b.No && o.Interfaces == v
		}) {
			nb.Interfaces = v
		}
	}
	return nb
}

// latestOpen returns the latest of versions when it is pending or failed.
func latestOpen(versions []port.PlanVersion) (int, bool) {
	l, ok := latest(versions)
	return l.Version, ok && (l.State == port.PlanVersionStatePending || l.State == port.PlanVersionStateFailed)
}

// listVersion returns the interface list's version in b when it is still
// pending or failed.
func listVersion(s *core.Snapshot, b core.Batch) (int, bool) {
	t := s.Tasks[b.Task]
	if t == nil || b.Interfaces == 0 {
		return 0, false
	}
	return b.Interfaces, slices.ContainsFunc(t.Ledger.Versions, func(v port.PlanVersion) bool {
		return v.Version == b.Interfaces && (v.State == port.PlanVersionStatePending || v.State == port.PlanVersionStateFailed)
	})
}

// inline applies the rule of the cell of input, 新版本成为当前版本 or
// 新版本没有通过, to each unit on s, whose batch holds the unit and its note,
// and adds the writes to w. The input is not one that arrives: the rule that
// decides the batch applies it. An ended unit's cell is the late one, which
// takes nothing.
func inline(s *core.Snapshot, input core.TableInput, units []ids.ItemID, w *writes) {
	rule := activated
	if input == inputFailed {
		rule = failed
	}
	for _, unit := range units {
		state, err := s.UnitState(unit)
		if err != nil || (state != flow.UnitPlanPending && !slices.Contains(startedStates, state)) {
			continue
		}
		p := rule(s, core.Input{}, core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)})
		for _, l := range p.Ledger {
			if r, ok := l.(port.ReleaseHold); ok {
				w.release(r.Hold, r.By.Reason)
				continue
			}
			w.ledger = append(w.ledger, l)
		}
		for _, f := range p.Flow {
			if e, ok := f.(core.EngineerItemWrite); ok && slices.ContainsFunc(w.flow, func(g core.FlowWrite) bool {
				x, ok := g.(core.EngineerItemWrite)
				return ok && x == e
			}) {
				continue
			}
			w.flow = append(w.flow, f)
		}
	}
}

// withBatch returns a copy of s whose batch of b's number is b.
func withBatch(s *core.Snapshot, b core.Batch) *core.Snapshot {
	c := *s
	c.ProjectView.Batches = slices.Clone(s.ProjectView.Batches)
	if i := slices.IndexFunc(c.ProjectView.Batches, func(x core.Batch) bool { return x.No == b.No }); i >= 0 {
		c.ProjectView.Batches[i] = b
	} else {
		c.ProjectView.Batches = append(c.ProjectView.Batches, b)
	}
	return &c
}

func memberUnits(b core.Batch) []ids.ItemID {
	var units []ids.ItemID
	for _, m := range b.Members {
		units = append(units, m.Unit)
	}
	return units
}

// queue is the dispatcher queue as the next step changes it, with the
// entries it writes and those it settles.
type queue struct {
	entries []core.DispatcherEntry
	changed map[int]bool
}

// mark records that entry i is written, settled when settled is true.
func (q *queue) mark(i int, settled bool) {
	if q.changed == nil {
		q.changed = make(map[int]bool)
	}
	q.changed[i] = q.changed[i] || settled
}

func (q *queue) clone() *queue {
	c := &queue{entries: slices.Clone(q.entries), changed: make(map[int]bool, len(q.changed))}
	for i, settled := range q.changed {
		c.changed[i] = settled
	}
	return c
}

// collate puts batch no into the waiting collation entry, or into a new one.
func (q *queue) collate(no int64, now time.Time) {
	if slices.ContainsFunc(q.entries, func(e core.DispatcherEntry) bool { return slices.Contains(e.Batches, no) }) {
		return
	}
	i := slices.IndexFunc(q.entries, func(e core.DispatcherEntry) bool {
		return e.Kind == flow.DispatcherCollation && !e.Running && e.Session == ""
	})
	if i < 0 {
		q.entries = append(q.entries, core.DispatcherEntry{Kind: flow.DispatcherCollation, Since: now})
		i = len(q.entries) - 1
	}
	q.entries[i].Batches = append(slices.Clone(q.entries[i].Batches), no)
	q.mark(i, false)
}

// dropEmptied drops each batch of a collation no session works on that holds
// no unit and no interface list any more, its members having left it, and
// the entry left with no batch: there is nothing to collate, so no session
// is started for it (design-flow "计划的生效"). An entry whose start or run
// is in flight keeps its batches.
func (q *queue) dropEmptied(s *core.Snapshot, w *writes) {
	inFlight := s.ProjectView.Advancing != nil || dispatcherRunning(s)
	for i, e := range q.entries {
		if e.Kind != flow.DispatcherCollation || e.Session != "" || (e.Running && inFlight) {
			continue
		}
		var left []int64
		for _, no := range e.Batches {
			j := slices.IndexFunc(s.ProjectView.Batches, func(b core.Batch) bool { return b.No == no })
			if b := s.ProjectView.Batches; j >= 0 && len(b[j].Members) == 0 && b[j].Interfaces == 0 {
				w.flow = append(w.flow, core.BatchWrite{Batch: b[j], Settled: true})
				continue
			}
			left = append(left, no)
		}
		switch {
		case len(left) == len(e.Batches):
		case len(left) == 0:
			q.mark(i, true)
		default:
			q.entries[i].Batches = left
			q.mark(i, false)
		}
	}
}

// dispatcherRunning reports whether a dispatcher run is in flight: agent
// shows it running or its outcome is still to be processed.
func dispatcherRunning(s *core.Snapshot) bool {
	return s.ProjectView.DispatcherRun != "" || slices.ContainsFunc(s.RunsOf(projectRef), func(r core.RunView) bool {
		v := s.Sessions[r.Session]
		return v != nil && v.Role == port.SessionKindDispatcher
	})
}

// front returns the index of the entry the dispatcher works on next, among
// those this step does not settle: the running one, else the earliest fault
// investigation, else the earliest collation; an entry this step adds has no
// number yet and comes after the numbered entries of its kind.
func (q *queue) front() int {
	best := -1
	for i, e := range q.entries {
		switch {
		case q.changed[i]:
		case e.Running:
			return i
		case best < 0, e.Kind != q.entries[best].Kind && e.Kind == flow.DispatcherFaultInvestigation,
			e.Kind == q.entries[best].Kind && e.No != 0 && (q.entries[best].No == 0 || e.No < q.entries[best].No):
			best = i
		}
	}
	return best
}

// start returns the action that starts a dispatcher session on the front
// entry, merging the waiting collations into a collation, or resumes the
// session working on it, with the queue as the start leaves it; or, with no
// action, why the queue waits. The front entry may be one this step formed,
// which the start names by its batches, as it has no number yet.
func (q *queue) start(s *core.Snapshot) (*core.Action, *queue, core.WaitReason) {
	i := q.front()
	switch {
	case i < 0:
		return nil, nil, ""
	case s.ProjectView.Advancing != nil:
		return nil, nil, "dispatcher-starting"
	case dispatcherRunning(s):
		return nil, nil, "dispatcher-running"
	}
	c := q.clone()
	e := c.entries[i]
	b := core.SessionBrief{DispatcherKind: e.Kind}
	if v := s.Sessions[e.Session]; e.Running && v != nil && !v.Ended {
		if core.SessionAtLimit(s, projectRef, port.SessionKindDispatcher) {
			return nil, nil, "dispatcher-at-limit"
		}
		b.Session, b.Reason = e.Session, resumeReason(s, e)
	} else {
		if e.Kind == flow.DispatcherCollation {
			for j, o := range c.entries {
				if j != i && !c.changed[j] && o.No != 0 && o.Kind == flow.DispatcherCollation && !o.Running && o.Session == "" {
					e.Batches = append(slices.Clone(e.Batches), o.Batches...)
					c.mark(j, true)
				}
			}
			slices.Sort(e.Batches)
		}
		e.Running = true
		c.entries[i] = e
		c.mark(i, false)
	}
	if e.Kind == flow.DispatcherCollation {
		b.Purpose, b.Batches = core.PurposeDispatcherCollate, slices.Clone(e.Batches)
	} else {
		b.Purpose, b.Checkout = core.PurposeDispatcherInvestigate, true
	}
	item, name := core.CarriedItem{Kind: core.CarriedDispatcherEntry, No: e.No}, "entry/"+strconv.FormatInt(e.No, 10)
	if e.No == 0 {
		nos := make([]string, len(e.Batches))
		for k, no := range e.Batches {
			nos[k] = strconv.FormatInt(no, 10)
		}
		item.Ref = "batches/" + strings.Join(nos, ",")
		name = item.Ref
	}
	b.Carried = []core.CarriedItem{item}
	payload, err := core.EncodeSessionBrief(b)
	if err != nil {
		return nil, nil, ""
	}
	return &core.Action{
		Kind: core.ActionStartDispatcher, Project: s.Project, Object: projectRef,
		Key: s.NextAdvanceKey(core.ActionStartDispatcher, projectRef), For: name, Payload: payload,
	}, c, ""
}

// writes returns the writes of the entries q changed, in queue order.
func (q *queue) writes() []core.FlowWrite {
	var out []core.FlowWrite
	for i, e := range q.entries {
		if settled, ok := q.changed[i]; ok {
			out = append(out, core.DispatcherWrite{Entry: e, Settled: settled})
		}
	}
	return out
}

// resumeReason says what went wrong in the last run of the session working
// on entry e: an outcome without a valid result, or the members of a
// collation left without a conclusion.
func resumeReason(s *core.Snapshot, e core.DispatcherEntry) string {
	v := s.Sessions[e.Session]
	r := s.Runs[v.Latest]
	switch {
	case r == nil || r.Outcome == nil:
		return ""
	case r.Outcome.Kind != port.OutcomeValidResult:
		reason := fmt.Sprintf("the last run ended without a valid result (%s)", r.Outcome.Kind)
		if len(r.Outcome.Problems) > 0 {
			reason += ": " + strings.Join(r.Outcome.Problems, "; ")
		}
		return reason
	}
	var missing []string
	for _, b := range entryBatches(s, e) {
		for _, m := range adopted(s, b) {
			if _, ok := noteOf(b, m.Unit); !ok {
				missing = append(missing, string(m.Unit))
			}
		}
	}
	if len(missing) == 0 {
		return ""
	}
	return "the result gave no conclusion on units " + strings.Join(missing, ", ")
}

// nextQueued is row 3 of "计划待生效" in design-flow "单元的下一步": a unit
// whose batch is not collated yet waits for the dispatcher queue, whose next
// step validates and collates the batch.
func nextQueued(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
	b, ok := batchHolding(s, ids.ItemID(o.ID))
	if !ok || (b.Stage != flow.BatchValidating && b.Stage != flow.BatchCollating) {
		return core.Next{}, false
	}
	return core.Next{Object: o, Wait: "dispatcher-queue", Row: rowNext + "所在的一批还没有对照"}, true
}

// nextFailed is row 4 of "计划待生效": the unit waits until the reasons its
// batch failed for are handled and the batch is formed again.
func nextFailed(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
	wait := "failed-batch"
	if b, ok := batchHolding(s, ids.ItemID(o.ID)); ok {
		wait += "/" + strconv.FormatInt(b.No, 10)
	}
	return core.Next{Object: o, Wait: core.WaitReason(wait), Row: rowNext + "所在的一批没有通过"}, true
}

func batchHolding(s *core.Snapshot, unit ids.ItemID) (core.Batch, bool) {
	for _, b := range s.ProjectView.Batches {
		if slices.ContainsFunc(b.Members, func(m flow.BatchUnit) bool { return m.Unit == unit }) {
			return b, true
		}
	}
	return core.Batch{}, false
}
