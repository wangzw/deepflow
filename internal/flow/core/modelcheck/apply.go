package modelcheck

import (
	"bytes"
	"cmp"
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
			req.Spec, req.Words, req.Control, req.Conversation = x.Spec, x.Words, x.Control, x.Conversation
		}
		req.Requirement, req.Withdrawn = x.Requirement, req.Withdrawn || x.Withdrawn
		put(&r.Requirements, x.Requirement, req)
	case core.ReportWrite:
		rec := x.Record
		rec.Tasks, rec.Run, rec.RunRecords, rec.Advancing = nil, flow.RunNone, nil, nil
		if old, ok := s.Reports[rec.ID]; ok {
			rec.Tasks, rec.Run, rec.RunRecords, rec.Advancing = old.Tasks, old.Run, old.RunRecords, old.Advancing
		}
		put(&s.Reports, rec.ID, &rec)
	case core.GrantWrite:
		if err := w.grant(x); err != nil {
			return err
		}
		g := r.Grants[x.Grant]
		if x.Terms != nil {
			g.Terms, g.Words, g.Pending = x.Terms, x.Words, x.Pending
		}
		g.Grant, g.Revoked = x.Grant, g.Revoked || x.Revoked
		put(&r.Grants, x.Grant, g)
	case core.InstructionWrite:
		if err := w.instruction(x); err != nil {
			return err
		}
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
			d := &p.DispatchStops[i]
			d.RetryAt, d.ResetAt, d.Detail, d.Trial, d.TrialAt = x.Stop.RetryAt, x.Stop.ResetAt, x.Stop.Detail, x.Stop.Trial, x.Stop.TrialAt
		default:
			p.DispatchStops = append(p.DispatchStops, x.Stop)
		}
	case core.QueueWrite:
		numbered(&x.Entry.No, &w.Numbers.QueueItems)
		return w.onTask(x.Task, func(t *core.TaskView) {
			t.Queue = upsert(t.Queue, x.Entry, x.Removed, func(e core.QueueEntry) bool { return e.No == x.Entry.No })
		})
	case core.MailboxWrite:
		if !x.Removed {
			w.Numbers.QueueItems++
		}
		return w.onTask(x.Task, func(t *core.TaskView) {
			t.Mailbox = upsert(t.Mailbox, x.Entry, x.Removed, func(e core.MailboxEntry) bool {
				return e.Kind == x.Entry.Kind && e.Since.Equal(x.Entry.Since)
			})
		})
	case core.EngineerItemWrite:
		if !x.Removed {
			w.Numbers.QueueItems++
		}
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
		var marked []ids.RunID
		err := w.onTask(x.Task, func(t *core.TaskView) {
			t.ArchitectReturned, t.Recorded = x.ArchitectReturned && !x.Ended, !x.Ended
			if !x.Ended {
				marked = slices.DeleteFunc(slices.Clone(x.Unconcluded), func(r ids.RunID) bool { return slices.Contains(t.Unconcluded, r) })
			}
			t.Unconcluded, t.Missing = slices.Clone(x.Unconcluded), x.Missing
			if x.Ended {
				t.Unconcluded, t.Missing = nil, ""
			}
		})
		if err == nil {
			w.recount(core.ObjectRef{Kind: core.ObjectTask, ID: string(x.Task)}, marked)
		}
		return err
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
		return w.stall(x)
	case core.BatchWrite:
		numbered(&x.Batch.No, &w.Numbers.Batches)
		s.ProjectView.Batches = upsert(s.ProjectView.Batches, x.Batch, x.Settled, func(b core.Batch) bool { return b.No == x.Batch.No })
	case core.DispatcherWrite:
		numbered(&x.Entry.No, &w.Numbers.DispatcherEntries)
		s.ProjectView.DispatcherQueue = upsert(s.ProjectView.DispatcherQueue, x.Entry, x.Settled,
			func(e core.DispatcherEntry) bool { return e.No == x.Entry.No })
	case core.DispatcherRunWrite:
		p := &s.ProjectView
		switch {
		case !x.Processed:
			p.DispatcherRun = x.Run
		case p.DispatcherRun == x.Run:
			p.DispatcherRun, p.ProcessedDispatcherRun = "", x.Run
		default:
			p.ProcessedDispatcherRun = x.Run
		}
	case core.RunWrite:
		return w.runRecord(x)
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

// numbered gives an entry written with the number 0 the next number of its
// scope, as flow's store numbers an entry it adds, settled or not, and keeps
// the scope at least the number of an entry written with one, so no number
// is given twice.
func numbered(no, scope *int64) {
	if *no == 0 {
		*scope++
		*no = *scope
		return
	}
	*scope = max(*scope, *no)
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

// grant applies x to the project's grants as the store does: Terms add the
// grant unless its id is already stored; Revoked then marks it, and revoking
// a grant never stored is an error (design-flow "核心数据结构", row 授权).
func (w *World) grant(x core.GrantWrite) error {
	p := &w.Snapshot.ProjectView
	same := func(g core.GrantRecord) bool { return g.ID == x.Grant }
	if t := x.Terms; t != nil && !slices.ContainsFunc(p.Grants, same) {
		p.Grants = append(p.Grants, core.GrantRecord{ID: x.Grant, Until: t.Until, Credentials: slices.Clone(t.Credentials)})
	}
	if !x.Revoked {
		return nil
	}
	i := slices.IndexFunc(p.Grants, same)
	if i < 0 {
		return fmt.Errorf("grant %s is not stored", x.Grant)
	}
	p.Grants[i].Revoked = true
	return nil
}

// instruction applies x to the project's instructions as the store does:
// Words add the instruction unless its id is already stored; Deleted then
// marks it, and deleting an instruction never stored is an error
// (design-flow "核心数据结构", row 项目的指示).
func (w *World) instruction(x core.InstructionWrite) error {
	p := &w.Snapshot.ProjectView
	same := func(in core.InstructionRecord) bool { return in.ID == x.Instruction }
	if x.Words != "" && !slices.ContainsFunc(p.Instructions, same) {
		p.Instructions = append(p.Instructions, core.InstructionRecord{ID: x.Instruction})
	}
	if !x.Deleted {
		return nil
	}
	i := slices.IndexFunc(p.Instructions, same)
	if i < 0 {
		return fmt.Errorf("instruction %s is not stored", x.Instruction)
	}
	p.Instructions[i].Deleted = true
	return nil
}

// deliver puts the delivery state of x in place of the one with its kind and
// reference, or adds it to the unit or task whose session it is for. The
// delivery states of other sessions are kept in the records only. The
// project view's held deliveries follow (hold).
func (w *World) deliver(x core.DeliveryWrite) error {
	d, ref := x.State, DeliveryRef{Kind: x.State.Kind, Ref: x.State.Ref}
	same := func(e core.Delivery) bool { return e.Kind == d.Kind && e.Ref == d.Ref }
	if _, written := w.Records.Deliveries[ref]; !written && !w.shown(same) {
		put(&w.Records.DeliveriesSince, ref, w.Snapshot.Now)
	}
	if err := w.hold(x); err != nil {
		return err
	}
	put(&w.Records.Deliveries, ref, x)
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

// shown reports whether a delivery that same matches is in the snapshot: in
// a unit's or a task's deliveries or among the held ones.
func (w *World) shown(same func(core.Delivery) bool) bool {
	for _, u := range w.Snapshot.Units {
		if slices.ContainsFunc(u.Flow.Deliveries, same) {
			return true
		}
	}
	for _, t := range w.Snapshot.Tasks {
		if slices.ContainsFunc(t.Deliveries, same) {
			return true
		}
	}
	return slices.ContainsFunc(w.Snapshot.ProjectView.Held, func(h core.HeldDelivery) bool { return same(h.Delivery) })
}

// hold keeps the project view's held deliveries as the loader reads them
// (design-flow "核心数据结构", row 投递状态): each with the unit or task it is
// stored under, ordered as the store orders deliveries (deliveryOrder). A
// held x takes the place of the held delivery with its kind and reference,
// or is added in that order; x not held takes that one out. A held delivery
// stored under no item, or under one the snapshot lacks, is an error, as the
// loader refuses it.
func (w *World) hold(x core.DeliveryWrite) error {
	p, d := &w.Snapshot.ProjectView, x.State
	i := slices.IndexFunc(p.Held, func(h core.HeldDelivery) bool { return h.Delivery.Kind == d.Kind && h.Delivery.Ref == d.Ref })
	if !d.Held {
		if i >= 0 {
			if p.Held = slices.Delete(p.Held, i, i+1); len(p.Held) == 0 {
				p.Held = nil
			}
		}
		return nil
	}
	h := core.HeldDelivery{Owner: core.ObjectRef{Kind: core.ObjectUnit, ID: string(x.Item)}, Delivery: d}
	switch {
	case x.Item == "":
		return fmt.Errorf("held delivery %s %s is stored under no item", d.Kind, d.Ref)
	case w.Snapshot.Units[x.Item] != nil:
	case w.Snapshot.Tasks[x.Item] != nil:
		h.Owner.Kind = core.ObjectTask
	default:
		return fmt.Errorf("held delivery %s %s is stored under item %s, which the snapshot lacks", d.Kind, d.Ref, x.Item)
	}
	if i >= 0 {
		p.Held[i] = h
		return nil
	}
	j := slices.IndexFunc(p.Held, func(e core.HeldDelivery) bool { return w.deliveryOrder(e.Delivery, d) > 0 })
	if j < 0 {
		j = len(p.Held)
	}
	p.Held = slices.Insert(p.Held, j, h)
	return nil
}

// deliveryOrder compares the deliveries a and b as flow's store orders them:
// by when each was first written, one the starting snapshot shows first, then
// by kind and reference.
func (w *World) deliveryOrder(a, b core.Delivery) int {
	since := func(d core.Delivery) time.Time {
		return w.Records.DeliveriesSince[DeliveryRef{Kind: d.Kind, Ref: d.Ref}]
	}
	return cmp.Or(since(a).Compare(since(b)), strings.Compare(string(a.Kind), string(b.Kind)), strings.Compare(a.Ref, b.Ref))
}

// stall applies the stall write x to the records and to the project view's
// open stall records, which list them in the order written, as the loader
// reads them. A record already open under x's key stays as the store keeps
// it, its view unchanged; a new one shows with the world's time and, when it
// names a run the world holds, that run's session. A clearing takes the
// record and its view out, and clearing a no-valid-result record starts the
// count of its session again.
func (w *World) stall(x core.StallWrite) error {
	r, p, key := &w.Records, &w.Snapshot.ProjectView, stallKey(x)
	if len(r.StallKeys) != len(p.Stalls) {
		return fmt.Errorf("the project view shows %d stall records, the world holds %d", len(p.Stalls), len(r.StallKeys))
	}
	i := slices.Index(r.StallKeys, key)
	if !x.Cleared {
		if i < 0 {
			put(&r.Stalls, key, x)
			v := core.StallView{Kind: x.Kind, Object: x.Object, Run: x.Run, Since: w.Snapshot.Now}
			if run, ok := w.Agent.Runs[x.Run]; ok && x.Run != "" {
				v.Session = run.Session
			}
			r.StallKeys, p.Stalls = append(r.StallKeys, key), append(p.Stalls, v)
		}
		return nil
	}
	delete(r.Stalls, key)
	if i < 0 {
		return nil
	}
	v := p.Stalls[i]
	r.StallKeys, p.Stalls = slices.Delete(r.StallKeys, i, i+1), slices.Delete(p.Stalls, i, i+1)
	if len(p.Stalls) == 0 {
		r.StallKeys, p.Stalls = nil, nil
	}
	if v.Kind == flow.StallNoValidResult {
		w.restartCount(v.Session)
	}
	return nil
}

// runRecord applies x to its object's run records as flow's store keeps
// them and shows the object's run again (showRun). An object the snapshot
// lacks is an error.
func (w *World) runRecord(x core.RunWrite) error {
	m := w.runRecords(x.Object)
	if m == nil {
		return fmt.Errorf("%s %s is not in the snapshot", x.Object.Kind, x.Object.ID)
	}
	r := (*m)[x.Role]
	switch {
	case !x.Processed:
		r.Current = x.Run
	case r.Current == x.Run:
		r.Current, r.Processed = "", x.Run
	default:
		r.Processed = x.Run
	}
	put(m, x.Role, r)
	w.showRun(x.Object)
	return nil
}

// runRecords returns the snapshot field holding o's run records, nil for an
// object the snapshot lacks or one of a kind without them.
func (w *World) runRecords(o core.ObjectRef) *map[port.SessionKind]core.RunRecord {
	switch s := w.Snapshot; o.Kind {
	case core.ObjectUnit:
		if u := s.Units[ids.ItemID(o.ID)]; u != nil {
			return &u.Flow.RunRecords
		}
	case core.ObjectTask:
		if t := s.Tasks[ids.ItemID(o.ID)]; t != nil {
			return &t.RunRecords
		}
	case core.ObjectReport:
		if r := s.Reports[ids.ReportID(o.ID)]; r != nil {
			return &r.RunRecords
		}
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
// sequence; a requirement has no field for either. Another new action about
// the project joins the project's Unfinished until it is finished.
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
	} else if w.aboutProject(a) {
		p := &w.Snapshot.ProjectView
		p.Unfinished = append(p.Unfinished, a.Ref())
	}
	w.Actions = append(w.Actions, ActionRecord{Action: a, Phase: PhaseRecorded})
	return nil
}

// aboutProject reports whether a is an action about the world's project, not
// one about a session or the service (ProjectView.Unfinished).
func (w *World) aboutProject(a core.Action) bool {
	return a.Object.Kind == core.ObjectProject && a.Project == w.Snapshot.Project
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

// finish finishes the record at i: it no longer counts as unfinished, no
// longer advances its object and, a session start, no longer gives a plan
// version to the sessions it starts (startFinished).
func (w *World) finish(i int) {
	r := &w.Actions[i]
	r.Phase = PhaseFinished
	if slot, _, err := w.advancing(r.Action.Object); err == nil && slot != nil && *slot != nil && **slot == r.Action.Ref() {
		*slot = nil
	}
	if p := &w.Snapshot.ProjectView; !r.Action.Kind.Props().Advancing && w.aboutProject(r.Action) {
		p.Unfinished = slices.DeleteFunc(p.Unfinished, func(ref core.ActionRef) bool { return ref == r.Action.Ref() })
	}
	w.startFinished(r.Action)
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
