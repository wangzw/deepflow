package modelcheck

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Applied is what applying plans and next steps did, in the order applied,
// as the decided set reads it (core.Registered).
type Applied struct {
	// Flow are the flow writes applied, bound writes resolved.
	Flow []core.FlowWrite
	// Actions are the actions recorded and those finished.
	Actions []core.ActionRef
	// Changed are the items the ledger writes changed, each once.
	Changed []ids.ItemID
}

// ApplyPlan applies the registration plan p about object as the processing
// line does (design-flow "处理一条输入"): for VerdictApply its ledger writes
// in order, each followed by the bound writes after it, then its flow writes
// and its actions; for VerdictStall a stall record about object
// ("不会出现的输入"); for VerdictDiscard nothing. It then reads the ledger's
// values into the snapshot again. It returns an error for a plan that fails
// core.Plan.Validate and for a write the world cannot apply; the world is
// then not to be used.
func (w *World) ApplyPlan(p core.Plan, object core.ObjectRef, out *Applied) error {
	if err := p.Validate(); err != nil {
		return err
	}
	switch p.Verdict {
	case core.VerdictApply:
		if err := w.writes(p.Ledger, p.Bound, p.Flow, out); err != nil {
			return err
		}
		if err := w.record(p.Actions, out); err != nil {
			return err
		}
	case core.VerdictStall:
		stall := core.StallWrite{Kind: flow.StallImpossible, Object: object, Detail: p.Stall.Detail}
		if err := w.flow(stall, out); err != nil {
			return err
		}
	}
	return w.Refresh()
}

// ApplyNext applies the next step n as the processing line does: its ledger
// writes in order, each followed by the bound writes after it, its flow
// writes, its queue writes, then n.Action and n.Actions. The caller passes
// what core.Next.Applied leaves of the step. n.Start is not applied: the
// rule that returns it puts it in the action's payload. It then reads the
// ledger's values again. Errors are as for ApplyPlan.
func (w *World) ApplyNext(n core.Next, out *Applied) error {
	if err := n.Validate(); err != nil {
		return err
	}
	flows := slices.Clip(n.Flow)
	for _, q := range n.Queue {
		flows = append(flows, q)
	}
	if err := w.writes(n.Ledger, n.Bound, flows, out); err != nil {
		return err
	}
	actions := n.Actions
	if n.Action != nil {
		actions = append([]core.Action{*n.Action}, n.Actions...)
	}
	if err := w.record(actions, out); err != nil {
		return err
	}
	return w.Refresh()
}

// writes applies the ledger writes in order, each followed by the bound
// writes after it, and then the flow writes. A bound write gets the results
// of every ledger write applied before it (core.BoundWrite).
func (w *World) writes(ledger []port.LedgerWrite, bound []core.BoundWrite, flows []core.FlowWrite, out *Applied) error {
	var results []port.WriteResult
	write := func(lw port.LedgerWrite) error {
		if lw == nil {
			return fmt.Errorf("nil ledger write")
		}
		r, changes, err := w.Ledger.Apply(lw, w.Snapshot.Now)
		if err != nil {
			return fmt.Errorf("ledger write %s: %w", lw.Op(), err)
		}
		results = append(results, r)
		w.Changes = append(w.Changes, changes...)
		for _, id := range r.Changed {
			if !slices.Contains(out.Changed, id) {
				out.Changed = append(out.Changed, id)
			}
		}
		return nil
	}
	next := 0
	for i, lw := range ledger {
		if err := write(lw); err != nil {
			return err
		}
		for ; next < len(bound) && bound[next].After == i; next++ {
			if err := w.bound(bound[next], slices.Clip(results), write, out); err != nil {
				return fmt.Errorf("bound write %d: %w", next, err)
			}
		}
	}
	for _, fw := range flows {
		if err := w.flow(fw, out); err != nil {
			return err
		}
	}
	return nil
}

// bound builds the write b from results and applies it.
func (w *World) bound(b core.BoundWrite, results []port.WriteResult, write func(port.LedgerWrite) error, out *Applied) error {
	if b.Ledger != nil {
		lw, err := b.Ledger(results)
		if err != nil {
			return err
		}
		return write(lw)
	}
	fw, err := b.Flow(results)
	if err != nil {
		return err
	}
	return w.flow(fw, out)
}

func (w *World) flow(fw core.FlowWrite, out *Applied) error {
	fw = cloneOf(fw)
	if err := w.applyFlow(fw); err != nil {
		return fmt.Errorf("flow write %T: %w", fw, err)
	}
	out.Flow = append(out.Flow, fw)
	return nil
}

// applyFlow applies fw to the snapshot field or the record holding its
// record (design-flow "核心数据结构").
func (w *World) applyFlow(fw core.FlowWrite) error {
	s, r := w.Snapshot, &w.Records
	switch x := fw.(type) {
	case core.ControlResultWrite:
		put(&r.Controls, x.Control, x.Reply)
	case core.RequirementWrite:
		req := r.Requirements[x.Requirement]
		if x.Spec != nil {
			req.Spec, req.Words = x.Spec, x.Words
		}
		req.Requirement, req.Withdrawn = x.Requirement, req.Withdrawn || x.Withdrawn
		put(&r.Requirements, x.Requirement, req)
	case core.ReportWrite:
		rec := x.Record
		rec.Tasks, rec.Run, rec.Advancing = nil, "", nil
		if old, ok := s.Reports[rec.ID]; ok {
			rec.Tasks, rec.Run, rec.Advancing = old.Tasks, old.Run, old.Advancing
		}
		put(&s.Reports, rec.ID, &rec)
	case core.GrantWrite:
		g := r.Grants[x.Grant]
		if x.Terms != nil {
			g.Terms, g.Words, g.Pending = x.Terms, x.Words, x.Pending
		}
		g.Grant, g.Revoked = x.Grant, g.Revoked || x.Revoked
		put(&r.Grants, x.Grant, g)
	case core.InstructionWrite:
		in := r.Instructions[x.Instruction]
		if !x.Deleted {
			in.Words = x.Words
		}
		in.Instruction, in.Deleted = x.Instruction, in.Deleted || x.Deleted
		put(&r.Instructions, x.Instruction, in)
	case core.PolicyWrite:
		s.ProjectView.Policy = x.Policy
	case core.PauseWrite:
		s.ProjectView.PausedSince = nil
		if !x.Resumed {
			s.ProjectView.PausedSince = &x.At
		}
	case core.DispatchStopWrite:
		p := &s.ProjectView
		i := slices.IndexFunc(p.DispatchStops, func(d core.DispatchStop) bool { return d.Reason == x.Stop.Reason })
		switch {
		case x.End != nil && i >= 0:
			p.DispatchStops = slices.Delete(p.DispatchStops, i, i+1)
		case x.End != nil:
		case i >= 0:
			p.DispatchStops[i].RetryAt = x.Stop.RetryAt
		default:
			p.DispatchStops = append(p.DispatchStops, x.Stop)
		}
	case core.QueueWrite:
		return w.onTask(x.Task, func(t *core.TaskView) {
			t.Queue = upsert(t.Queue, x.Entry, x.Removed, func(e core.QueueEntry) bool { return e.No == x.Entry.No })
		})
	case core.MailboxWrite:
		return w.onTask(x.Task, func(t *core.TaskView) {
			t.Mailbox = upsert(t.Mailbox, x.Entry, x.Removed, func(e core.MailboxEntry) bool {
				return e.Kind == x.Entry.Kind && e.Since.Equal(x.Entry.Since)
			})
		})
	case core.EngineerItemWrite:
		return w.onUnit(x.Unit, func(u *core.UnitView) {
			u.Flow.ForEngineer = upsert(u.Flow.ForEngineer, x.Item, x.Removed, func(e core.EngineerItem) bool {
				return e.Kind == x.Item.Kind && e.Since.Equal(x.Item.Since)
			})
		})
	case core.DeliveryWrite:
		return w.deliver(x)
	case core.WorktreeWrite:
		return w.onUnit(x.Unit, func(u *core.UnitView) { u.Flow.Worktree = &x.Record })
	case core.EngineRecordWrite:
		return w.onUnit(x.Unit, func(u *core.UnitView) {
			u.Flow.Engine = x.Record
			if x.Ended {
				u.Flow.Engine, u.Flow.Worktree, u.Flow.Train = core.EngineRecord{}, nil, nil
			}
			w.markUrgent(x.Unit, u)
		})
	case core.TaskRecordWrite:
		return w.onTask(x.Task, func(t *core.TaskView) { t.ArchitectReturned = x.ArchitectReturned && !x.Ended })
	case core.TrainRecordWrite:
		return w.onUnit(x.Unit, func(u *core.UnitView) { u.Flow.Train = &x.Record })
	case core.ActionWrite:
		return w.updateAction(x)
	case core.TimerWrite:
		w.dropTimer(x.Key)
		if x.Cancelled {
			return nil
		}
		put(&w.Timers, x.Key, x)
		if x.Kind == core.InputTimerRevisit && x.Object.Kind == core.ObjectUnit {
			return w.onUnit(ids.ItemID(x.Object.ID), func(u *core.UnitView) { u.Flow.NextLook = &x.At })
		}
	case core.StallWrite:
		if x.Cleared {
			delete(r.Stalls, stallKey(x))
			return nil
		}
		put(&r.Stalls, stallKey(x), x)
	case core.BatchWrite:
		s.ProjectView.Batches = upsert(s.ProjectView.Batches, x.Batch, x.Settled, func(b core.Batch) bool { return b.No == x.Batch.No })
	case core.DispatcherWrite:
		s.ProjectView.DispatcherQueue = upsert(s.ProjectView.DispatcherQueue, x.Entry, x.Settled,
			func(e core.DispatcherEntry) bool { return e.No == x.Entry.No })
	case core.FaultWrite:
		if x.Ended {
			delete(s.ProjectView.Faults, x.Branch)
			return nil
		}
		put(&s.ProjectView.Faults, x.Branch, x.Record)
	default:
		return fmt.Errorf("a flow write of an unknown type")
	}
	return nil
}

func put[K comparable, V any](m *map[K]V, k K, v V) {
	if *m == nil {
		*m = make(map[K]V)
	}
	(*m)[k] = v
}

// upsert puts v in place of the element of list that match finds, or
// appends it; with remove it takes that element out instead.
func upsert[T any](list []T, v T, remove bool, match func(T) bool) []T {
	i := slices.IndexFunc(list, match)
	switch {
	case remove && i >= 0:
		return slices.Delete(list, i, i+1)
	case remove:
		return list
	case i >= 0:
		list[i] = v
		return list
	}
	return append(list, v)
}

func (w *World) onUnit(id ids.ItemID, f func(*core.UnitView)) error {
	u, ok := w.Snapshot.Units[id]
	if !ok {
		return fmt.Errorf("unit %s is not in the snapshot", id)
	}
	f(u)
	return nil
}

func (w *World) onTask(id ids.ItemID, f func(*core.TaskView)) error {
	t, ok := w.Snapshot.Tasks[id]
	if !ok {
		return fmt.Errorf("task %s is not in the snapshot", id)
	}
	f(t)
	return nil
}

// markUrgent lists the unit of the project under the target branch its
// engine record names for urgent boarding, and under no other, as the
// project's unfinished urgent units (design-flow "核心数据结构", row
// 单元的引擎记录).
func (w *World) markUrgent(id ids.ItemID, u *core.UnitView) {
	p := &w.Snapshot.ProjectView
	for b, units := range p.Urgent {
		if i := slices.Index(units, id); i >= 0 {
			if p.Urgent[b] = slices.Delete(units, i, i+1); len(p.Urgent[b]) == 0 {
				delete(p.Urgent, b)
			}
		}
	}
	if b := u.Flow.Engine.UrgentBranch; b != "" && u.Ledger.Project == w.Snapshot.Project {
		put(&p.Urgent, b, append(p.Urgent[b], id))
		slices.Sort(p.Urgent[b])
	}
}

// deliver puts the delivery state of x in place of the one with its kind and
// reference, or adds it to the unit or task whose session it is for. The
// delivery states of other sessions are kept in the records only.
func (w *World) deliver(x core.DeliveryWrite) error {
	d := x.State
	put(&w.Records.Deliveries, DeliveryRef{Kind: d.Kind, Ref: d.Ref}, x)
	same := func(e core.Delivery) bool { return e.Kind == d.Kind && e.Ref == d.Ref }
	for _, u := range w.Snapshot.Units {
		if i := slices.IndexFunc(u.Flow.Deliveries, same); i >= 0 {
			u.Flow.Deliveries[i] = d
			return nil
		}
	}
	for _, t := range w.Snapshot.Tasks {
		if i := slices.IndexFunc(t.Deliveries, same); i >= 0 {
			t.Deliveries[i] = d
			return nil
		}
	}
	owner, ok := w.Sessions[d.Session]
	if !ok {
		return fmt.Errorf("delivery %s %s for session %s, which the world did not start", d.Kind, d.Ref, d.Session)
	}
	switch owner.Object.Kind {
	case core.ObjectUnit:
		return w.onUnit(ids.ItemID(owner.Object.ID), func(u *core.UnitView) { u.Flow.Deliveries = append(u.Flow.Deliveries, d) })
	case core.ObjectTask:
		return w.onTask(ids.ItemID(owner.Object.ID), func(t *core.TaskView) { t.Deliveries = append(t.Deliveries, d) })
	}
	return nil
}

// dropTimer removes the timer key; a revisit timer no longer gives its unit
// a next look.
func (w *World) dropTimer(key string) {
	e, ok := w.Timers[key]
	if !ok {
		return
	}
	delete(w.Timers, key)
	if u := w.Snapshot.Units[ids.ItemID(e.Object.ID)]; u != nil && e.Kind == core.InputTimerRevisit && e.Object.Kind == core.ObjectUnit {
		u.Flow.NextLook = nil
	}
}

// stallKey is the key of w's record, the one the processing line stores it
// under: its kind, object kind and id, then the run, the dispatch-stop reason
// and a deferred input's source and position when set, joined by "/".
func stallKey(w core.StallWrite) string {
	parts := []string{string(w.Kind), string(w.Object.Kind), w.Object.ID}
	if w.Run != "" {
		parts = append(parts, string(w.Run))
	}
	if w.Reason != "" {
		parts = append(parts, string(w.Reason))
	}
	if w.Deferred != nil {
		parts = append(parts, string(w.Deferred.Source), w.Deferred.Input)
	}
	return strings.Join(parts, "/")
}

// record records actions as the engine does: an action already recorded
// with equal content keeps its record; another content under its key, or a
// second unfinished advancing action about one object of one project, is an
// error. A new advancing action becomes its object's unfinished advancing
// action and adds one to the object's Advanced, as the executor adds to its
// sequence; a requirement has no field for either.
func (w *World) record(actions []core.Action, out *Applied) error {
	for _, a := range actions {
		if err := w.recordOne(cloneOf(a)); err != nil {
			return fmt.Errorf("recording action %s: %w", a.Key, err)
		}
		out.Actions = append(out.Actions, a.Ref())
	}
	return nil
}

func (w *World) recordOne(a core.Action) error {
	if err := a.Validate(); err != nil {
		return err
	}
	if i := w.action(a.Key); i >= 0 {
		if !sameAction(w.Actions[i].Action, a) {
			return fmt.Errorf("the key is recorded with other content")
		}
		return nil
	}
	if a.Kind.Props().Advancing {
		for _, r := range w.Actions {
			if r.Phase != PhaseFinished && r.Action.Kind.Props().Advancing && r.Action.Project == a.Project && r.Action.Object == a.Object {
				return fmt.Errorf("a second unfinished advancing action about %s %s", a.Object.Kind, a.Object.ID)
			}
		}
		slot, advanced, err := w.advancing(a.Object)
		if err != nil {
			return err
		}
		if slot != nil {
			if *slot != nil {
				return fmt.Errorf("%s %s has the unfinished advancing action %s", a.Object.Kind, a.Object.ID, (*slot).Key)
			}
			ref := a.Ref()
			*slot = &ref
			*advanced++
		}
	}
	w.Actions = append(w.Actions, ActionRecord{Action: a, Phase: PhaseRecorded})
	return nil
}

func sameAction(a, b core.Action) bool {
	return a.Kind == b.Kind && a.Project == b.Project && a.Object == b.Object && a.Key == b.Key &&
		a.For == b.For && bytes.Equal(a.Payload, b.Payload)
}

// action returns the index of the record of key, or -1.
func (w *World) action(key ids.IdempotencyKey) int {
	return slices.IndexFunc(w.Actions, func(r ActionRecord) bool { return r.Action.Key == key })
}

// advancing returns the snapshot fields holding the unfinished advancing
// action of o and the number of advancing actions recorded about it, nil for
// an object without them.
func (w *World) advancing(o core.ObjectRef) (**core.ActionRef, *int, error) {
	s := w.Snapshot
	switch o.Kind {
	case core.ObjectUnit:
		if u := s.Units[ids.ItemID(o.ID)]; u != nil {
			return &u.Flow.Advancing, &u.Flow.Advanced, nil
		}
	case core.ObjectTask:
		if t := s.Tasks[ids.ItemID(o.ID)]; t != nil {
			return &t.Advancing, &t.Advanced, nil
		}
	case core.ObjectReport:
		if r := s.Reports[ids.ReportID(o.ID)]; r != nil {
			return &r.Advancing, &r.Advanced, nil
		}
	case core.ObjectProject:
		return &s.ProjectView.Advancing, &s.ProjectView.Advanced, nil
	default:
		return nil, nil, nil
	}
	return nil, nil, fmt.Errorf("%s %s is not in the snapshot", o.Kind, o.ID)
}

// finish finishes the record at i: it no longer counts as unfinished and
// no longer advances its object.
func (w *World) finish(i int) {
	r := &w.Actions[i]
	r.Phase = PhaseFinished
	if slot, _, err := w.advancing(r.Action.Object); err == nil && slot != nil && *slot != nil && **slot == r.Action.Ref() {
		*slot = nil
	}
}

// updateAction finishes the recorded action x names or, with x.Restart,
// starts its count toward the retry limit over, as the executor does: its
// status and next execution time are cleared, its failures kept.
func (w *World) updateAction(x core.ActionWrite) error {
	i := w.action(x.Action.Key)
	if i < 0 {
		return fmt.Errorf("action %s is not recorded", x.Action.Key)
	}
	if !x.Restart {
		w.finish(i)
		return nil
	}
	r := &w.Actions[i]
	r.Counted, r.Status, r.NextTryAt = 0, "", time.Time{}
	return nil
}
