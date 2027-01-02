package records

import (
	"encoding/json"
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// unitRecords fills the worktree, the engine record with its hold marks and
// the look-at time of each unit held; the look-at time is the earliest
// revisit timer of the unit.
func (r *reading) unitRecords() error {
	f := store.UnitFilter{Units: r.units}
	trees, err := r.repo.Worktrees(r.ctx, r.tx, f)
	if err != nil {
		return err
	}
	for _, t := range trees {
		r.s.Units[t.Unit].Flow.Worktree = &core.WorktreeRecord{
			Needed: t.Needed, ChangesCode: t.ChangesCode, Ready: t.Ready, Rebuild: t.Rebuild,
			StartCommit: port.Commit(t.StartCommit), StartUnit: t.StartUnit, Path: t.Path, Branch: t.Branch,
			RequestedBy: core.WorktreeRequester(t.RequestedBy), PreparedAt: t.PreparedAt,
		}
	}
	recs, err := r.repo.UnitRecords(r.ctx, r.tx, f)
	if err != nil {
		return err
	}
	for _, rec := range recs {
		e := &r.s.Units[rec.Unit].Flow.Engine
		e.HandedPlanVersion, e.UrgentBranch, e.Concluded = rec.HandedPlanVersion, rec.UrgentBranch, rec.Concluded
		if p := rec.PendingReturn; p != nil {
			e.PendingReturn = &core.PendingReturn{Kind: kinds.Name(p.Kind), Run: p.Run, At: p.At}
		}
		if c := rec.EngineCheck; c != nil {
			e.EngineCheck = &core.EngineCheck{Submission: c.Submission, At: c.At}
		}
		if v := rec.Revisit; v != nil {
			e.Revisit = &core.Revisit{
				Key: v.Key, At: v.At, Run: v.Run, Submission: v.Submission,
				Resumes: v.Resumes, First: v.First, Pending: v.Pending,
			}
		}
		for _, c := range rec.CheckFailures {
			e.CheckFailures = append(e.CheckFailures, core.CheckFailure{At: c.At, Reason: c.Reason})
		}
		if wh := rec.WithheldCredentials; wh != nil {
			e.Withheld = core.WithheldCredentials{Version: wh.Version, Names: wh.Names}
		}
	}
	marks, err := r.repo.HoldMarks(r.ctx, r.tx, store.HoldMarkFilter{UnitFilter: f})
	if err != nil {
		return err
	}
	for _, m := range marks {
		e := &r.s.Units[m.Unit].Flow.Engine
		if e.Holds == nil {
			e.Holds = map[port.HoldID]core.HoldMark{}
		}
		e.Holds[port.HoldID(m.Hold)] = core.HoldMark{Report: m.Report, ReReview: m.ReReview, Loop: core.LoopKind(m.Loop), Credentials: m.Credentials}
	}
	timers, err := r.repo.Timers(r.ctx, r.tx, store.TimerFilter{
		Objects: r.objects[:len(r.units)], Kinds: []string{string(core.InputTimerRevisit)},
	})
	if err != nil {
		return err
	}
	for _, t := range timers {
		if u := r.s.Units[ids.ItemID(t.Object.ID)]; u.Flow.NextLook == nil {
			u.Flow.NextLook = ptr(t.DueAt)
		}
	}
	return nil
}

// trainRecords fills the train side of each unit held that has one, with its
// reports in number order: a report with an answer, stored as the JSON text
// of its kind, is answered, and one without is the open report.
func (r *reading) trainRecords() error {
	f := store.UnitFilter{Units: r.units}
	trains, err := r.repo.TrainUnits(r.ctx, r.tx, f)
	if err != nil || len(trains) == 0 {
		return err
	}
	for _, t := range trains {
		rec := &core.TrainRecord{
			Approval: t.Approval, Priority: port.Priority(t.HandedPriority), Urgent: t.HandedUrgent,
			Hold: core.TrainHold(t.Hold), Unboard: core.UnboardStep(t.Unboard), UnboardFor: port.UnboardReason(t.UnboardFor),
			Rework: t.Rework, Worktree: core.WorktreeOwner(t.WorktreeOwner),
		}
		for _, d := range t.HandedDependencies {
			rec.Dependencies = append(rec.Dependencies, dependency(d))
		}
		for _, by := range t.UnboardBy {
			rec.UnboardBy = append(rec.UnboardBy, core.Requester(by))
		}
		r.s.Units[t.Unit].Flow.Train = rec
	}
	reports, err := r.repo.TrainReports(r.ctx, r.tx, f)
	if err != nil {
		return err
	}
	for _, s := range reports {
		rec := r.s.Units[s.Unit].Flow.Train
		if rec == nil {
			continue
		}
		rep := core.TrainReport{
			No: s.No, Kind: port.ReportKind(s.Kind), Reason: port.ReportReason(s.Reason), Step: core.ReportStep(s.Step),
			Related: s.Related, Counted: s.Counted, At: s.ReceivedAt,
		}
		for _, in := range s.Inapplicable {
			rep.Inapplicable = append(rep.Inapplicable, core.InapplicableAnswer{At: in.At, Reason: in.Reason})
		}
		if len(s.Answer) == 0 {
			rec.Open = &rep
			continue
		}
		if err := json.Unmarshal(s.Answer, &rep.Answer); err != nil {
			return fmt.Errorf("answer of train report %d: %w", s.No, err)
		}
		rec.Answered = append(rec.Answered, rep)
	}
	return nil
}

// taskRecords fills whether the architect of each task held returned and
// whether the requirement the task comes from is withdrawn.
func (r *reading) taskRecords() error {
	recs, err := r.repo.TaskRecords(r.ctx, r.tx, store.TaskFilter{Tasks: r.tasks})
	if err != nil {
		return err
	}
	for _, rec := range recs {
		t := r.s.Tasks[rec.Task]
		t.ArchitectReturned, t.Recorded = rec.ArchitectReturned, true
		t.Unconcluded, t.Missing = slices.Clone(rec.UnconcludedRuns), rec.UnconcludedMissing
	}
	reqs := []ids.RequirementID{}
	for _, t := range r.s.Tasks {
		if q := t.Ledger.Origin.Requirement; q != "" {
			reqs = append(reqs, q)
		}
	}
	if len(reqs) == 0 {
		return nil
	}
	stored, err := r.repo.Requirements(r.ctx, r.tx, store.RequirementFilter{IDs: reqs})
	if err != nil {
		return err
	}
	for _, t := range r.s.Tasks {
		t.RequirementWithdrawn = slices.ContainsFunc(stored, func(q store.Requirement) bool {
			return q.ID == t.Ledger.Origin.Requirement && q.WithdrawnAt != nil
		})
	}
	return nil
}

// queues fills the items not settled of each unit's things for its engineer
// and of each task's architect queue and mailbox, in the order they were
// recorded.
func (r *reading) queues() error {
	items, err := r.repo.QueueItems(r.ctx, r.tx, store.QueueFilter{Owners: r.objects, OpenOnly: true})
	if err != nil {
		return err
	}
	for _, q := range items {
		id := ids.ItemID(q.Owner.ID)
		switch {
		case q.Owner.Kind == string(flow.ObjectUnit) && q.Box == BoxHandover:
			it := core.EngineerItem{Kind: flow.EngineerItemKind(q.Kind), Since: q.CreatedAt}
			if len(q.Payload) > 0 {
				if err := json.Unmarshal(q.Payload, &it.Text); err != nil {
					return fmt.Errorf("text of %s item %d: %w", q.Kind, q.No, err)
				}
			}
			u := &r.s.Units[id].Flow
			u.ForEngineer = append(u.ForEngineer, it)
		case q.Owner.Kind == string(flow.ObjectTask) && q.Box == BoxArchitect:
			t := r.s.Tasks[id]
			e, err := queueEntry(q)
			if err != nil {
				return err
			}
			t.Queue = append(t.Queue, e)
		case q.Owner.Kind == string(flow.ObjectTask) && q.Box == BoxMailbox:
			t := r.s.Tasks[id]
			t.Mailbox = append(t.Mailbox, core.MailboxEntry{Kind: flow.MailboxKind(q.Kind), Units: q.Units, Since: q.CreatedAt})
		}
	}
	return nil
}

// queueEntry is the inverse of the writer's queue: a held-back entry waits
// for the question or the pending item it stores, and the payload holds what
// the entry is about.
func queueEntry(q store.QueueItem) (core.QueueEntry, error) {
	e := core.QueueEntry{No: q.No, Origin: flow.QueueOrigin(q.Kind), Units: q.Units, Since: q.CreatedAt, Taken: q.TakenRun}
	if q.HeldReason != "" {
		e.HeldBack = &flow.HeldBack{Kind: flow.HeldBackKind(q.HeldReason)}
		switch {
		case len(q.AwaitQuestions) > 0:
			e.HeldBack.Ref = q.AwaitQuestions[0]
		case len(q.AwaitPendings) > 0:
			e.HeldBack.Ref = string(q.AwaitPendings[0])
		}
	}
	if d := q.Dependency; d != nil {
		e.Dependency = ptr(dependency(*d))
	}
	if len(q.Payload) > 0 {
		var p queuePayload
		if err := json.Unmarshal(q.Payload, &p); err != nil {
			return e, fmt.Errorf("payload of queue entry %d: %w", q.No, err)
		}
		e.Ref = p.Ref
	}
	return e, nil
}

// deliveries fills the deliveries of each item held in the order they were
// created: an answer is held while its status is DeliveryHeld.
func (r *reading) deliveries() error {
	stored, err := r.repo.Deliveries(r.ctx, r.tx, store.DeliveryFilter{Items: r.items})
	if err != nil {
		return err
	}
	for _, d := range stored {
		v, err := deliveryView(d)
		if err != nil {
			return err
		}
		if u := r.s.Units[d.Item]; u != nil {
			u.Flow.Deliveries = append(u.Flow.Deliveries, v)
		} else if t := r.s.Tasks[d.Item]; t != nil {
			t.Deliveries = append(t.Deliveries, v)
		}
	}
	return nil
}

// deliveryView returns the delivery d stores, with the plan change a held
// answer waits for.
func deliveryView(d store.Delivery) (core.Delivery, error) {
	v := core.Delivery{
		Kind: core.DeliveryKind(d.Kind), Ref: d.Ref, Session: d.Session, Held: d.Status == DeliveryHeld,
		Delivered: d.DeliveredAt != nil, DeliveredRun: d.DeliveredRun, Answered: d.Reply != nil,
	}
	if len(d.HeldFor) > 0 {
		if err := json.Unmarshal(d.HeldFor, &v.HeldFor); err != nil {
			return v, fmt.Errorf("plan change of delivery %s %s: %w", d.Kind, d.Ref, err)
		}
	}
	return v, nil
}

// advancing fills the unfinished advancing action of each item and report
// held and of the project, and the project's other unfinished actions about
// the project in the order they were recorded.
func (r *reading) advancing() error {
	actions, err := r.repo.Actions(r.ctx, r.tx, store.ActionFilter{Objects: r.advanceObjects(), Unfinished: true})
	if err != nil {
		return err
	}
	for _, a := range actions {
		ref := &core.ActionRef{
			Kind: core.ActionKind(a.Kind), Key: a.Key, Object: core.ObjectRef{Kind: core.ObjectKind(a.Object.Kind), ID: a.Object.ID},
		}
		if !a.Advancing {
			if ref.Object.Kind == core.ObjectProject && a.Project == r.s.Project {
				r.s.ProjectView.Unfinished = append(r.s.ProjectView.Unfinished, *ref)
			}
			continue
		}
		if at, _ := r.advanceOf(a.Project, a.Object); at != nil {
			*at = ref
		}
	}
	return nil
}

// runRecords fills the run records of the items and the reports held from
// the engine's records and, from them, the state of each one's runs: stop
// requested while a stop-run action is recorded for one of its current runs
// (RunView.StopAsked), running while it has a current run, none otherwise.
func (r *reading) runRecords() error {
	objects := slices.Clone(r.objects)
	for id := range r.s.Reports {
		objects = append(objects, store.Object{Kind: string(flow.ObjectReport), ID: string(id)})
	}
	if len(objects) == 0 {
		return nil
	}
	stored, err := r.repo.RunRecords(r.ctx, r.tx, store.RunRecordFilter{Objects: objects})
	if err != nil {
		return err
	}
	for _, rec := range stored {
		records, state := r.runFields(core.ObjectRef{Kind: core.ObjectKind(rec.Object.Kind), ID: rec.Object.ID})
		if records == nil {
			continue
		}
		if *records == nil {
			*records = map[port.SessionKind]core.RunRecord{}
		}
		(*records)[port.SessionKind(rec.Role)] = core.RunRecord{Current: rec.Run, Processed: rec.Processed}
		switch v := r.s.Runs[rec.Run]; {
		case rec.Run == "":
		case v != nil && v.StopAsked:
			*state = flow.RunStopRequested
		case *state != flow.RunStopRequested:
			*state = flow.RunRunning
		}
	}
	return nil
}

// runFields returns where the run records and the run state of o go in the
// snapshot, nil for an object not held.
func (r *reading) runFields(o core.ObjectRef) (*map[port.SessionKind]core.RunRecord, *flow.RunState) {
	switch o.Kind {
	case core.ObjectUnit:
		if u := r.s.Units[ids.ItemID(o.ID)]; u != nil {
			return &u.Flow.RunRecords, &u.Flow.Run
		}
	case core.ObjectTask:
		if t := r.s.Tasks[ids.ItemID(o.ID)]; t != nil {
			return &t.RunRecords, &t.Run
		}
	case core.ObjectReport:
		if v := r.s.Reports[ids.ReportID(o.ID)]; v != nil {
			return &v.RunRecords, &v.Run
		}
	}
	return nil, nil
}

func dependency(d store.DependencyRef) port.Dependency {
	return port.Dependency{
		Kind: port.ConstraintKind(d.Kind), Waiting: d.Waiting, Counterpart: d.Counterpart,
		Until: port.Until(d.Until), Blocks: port.Blocks(d.Blocks),
	}
}
