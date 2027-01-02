package records

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// queuePayload is the payload of an architect queue item: what the entry is
// about.
type queuePayload struct {
	Ref string `json:"ref"`
}

// queue adds the entry when its No is 0, as the store numbers it, and
// otherwise changes the stored entry with that No.
func (a *applier) queue(w core.QueueWrite) error {
	e, owner := w.Entry, object(flow.ObjectTask, w.Task)
	q := store.QueueItem{Project: a.project, Owner: owner, Box: BoxArchitect}
	if e.No != 0 {
		items, err := a.repo.QueueItems(a.ctx, a.tx, store.QueueFilter{
			Projects: []ids.ProjectID{a.project}, Owners: []store.Object{owner}, Boxes: []string{BoxArchitect},
		})
		if err != nil {
			return err
		}
		i := slices.IndexFunc(items, func(q store.QueueItem) bool { return q.No == e.No })
		if i < 0 {
			return fmt.Errorf("%w: entry %d of the queue of task %s", store.ErrNotFound, e.No, w.Task)
		}
		q = items[i]
	}
	q.Kind, q.Units, q.CreatedAt, q.Dependency = string(e.Origin), e.Units, e.Since, nil
	q.HeldReason, q.AwaitQuestions, q.AwaitPendings, q.Payload = "", nil, nil, nil
	if e.Ref != "" {
		var err error
		if q.Payload, err = json.Marshal(queuePayload{Ref: e.Ref}); err != nil {
			return err
		}
	}
	if h := e.HeldBack; h != nil {
		q.HeldReason = string(h.Kind)
		switch h.Kind {
		case flow.HeldBackQuestion:
			q.AwaitQuestions = []string{h.Ref}
		case flow.HeldBackPending:
			q.AwaitPendings = []ids.PendingID{ids.PendingID(h.Ref)}
		}
	}
	if d := e.Dependency; d != nil {
		q.Dependency = ptr(dependencyRef(*d))
	}
	if e.Taken != q.TakenRun {
		q.TakenRun, q.TakenAt = e.Taken, nil
		if e.Taken != "" {
			q.TakenAt = ptr(a.at)
		}
	}
	if w.Removed && q.SettledAt == nil {
		q.SettledAt, q.Settled = ptr(a.at), SettledWithdrawn
		if e.Taken != "" {
			q.Settled = SettledConcluded
		}
	}
	if e.No == 0 {
		_, err := a.repo.AddQueueItem(a.ctx, a.tx, q)
		return err
	}
	return a.repo.PutQueueItem(a.ctx, a.tx, q)
}

// item adds a mailbox or handover item, its text as the payload, or with
// removed settles the open item of owner with that box, kind and time as
// delivered.
func (a *applier) item(owner store.Object, box, kind string, units []ids.ItemID, text string, since time.Time, removed bool) error {
	if !removed {
		payload, err := encode(text, text == "")
		if err != nil {
			return err
		}
		_, err = a.repo.AddQueueItem(a.ctx, a.tx, store.QueueItem{
			Project: a.project, Owner: owner, Box: box, Kind: kind, Units: units, Payload: payload, CreatedAt: since,
		})
		return err
	}
	items, err := a.repo.QueueItems(a.ctx, a.tx, store.QueueFilter{
		Projects: []ids.ProjectID{a.project}, Owners: []store.Object{owner}, Boxes: []string{box}, OpenOnly: true,
	})
	if err != nil {
		return err
	}
	i := slices.IndexFunc(items, func(q store.QueueItem) bool { return q.Kind == kind && q.CreatedAt.Equal(since) })
	if i < 0 {
		return fmt.Errorf("%w: no open %s item %s of %s %s", store.ErrNotFound, box, kind, owner.Kind, owner.ID)
	}
	q := items[i]
	q.SettledAt, q.Settled = ptr(a.at), SettledDelivered
	return a.repo.PutQueueItem(a.ctx, a.tx, q)
}

func (a *applier) delivery(w core.DeliveryWrite) error {
	s := w.State
	stored, err := a.repo.Deliveries(a.ctx, a.tx, store.DeliveryFilter{
		Projects: []ids.ProjectID{a.project}, Kinds: []string{string(s.Kind)}, Refs: []string{s.Ref},
	})
	if err != nil {
		return err
	}
	d := store.Delivery{Project: a.project, Kind: string(s.Kind), Ref: s.Ref, CreatedAt: a.at}
	if len(stored) > 0 {
		d = stored[0]
	}
	if d.Status == DeliveryHeld && !s.Held {
		d.ReleasedAt = ptr(a.at)
	}
	d.Session, d.Item, d.UpdatedAt = s.Session, w.Item, a.at
	if d.HeldFor, err = encode(s.HeldFor, !s.Held || s.HeldFor == ""); err != nil {
		return err
	}
	switch {
	case s.Held:
		d.Status = DeliveryHeld
	case s.Delivered:
		d.Status = DeliveryDelivered
	default:
		d.Status = DeliveryPending
	}
	switch {
	case !s.Delivered:
		d.DeliveredAt = nil
	case d.DeliveredAt == nil || d.DeliveredRun != s.DeliveredRun:
		d.DeliveredAt = ptr(a.at)
	}
	d.DeliveredRun = s.DeliveredRun
	switch {
	case !s.Answered:
		d.Reply = nil
	case d.Reply == nil:
		by := ReplyBySession
		if w.ByEngine {
			by = ReplyByEngine
		}
		d.Reply = &store.Reply{Text: w.Answer, By: by, At: a.at}
	}
	_, err = a.repo.PutDelivery(a.ctx, a.tx, d)
	return err
}

func (a *applier) worktree(w core.WorktreeWrite) error {
	r := w.Record
	return a.repo.PutWorktree(a.ctx, a.tx, store.Worktree{
		Project: a.project, Unit: w.Unit, Needed: r.Needed, ChangesCode: r.ChangesCode,
		RequestedBy: string(r.RequestedBy), Ready: r.Ready, Rebuild: r.Rebuild, Path: r.Path, Branch: r.Branch,
		StartCommit: string(r.StartCommit), StartSource: startSource(r), StartUnit: r.StartUnit,
		PreparedAt: r.PreparedAt, UpdatedAt: a.at,
	})
}

// startSource says where r's start lies: on StartUnit's submission, on the
// target branch, or nowhere before the start is taken.
func startSource(r core.WorktreeRecord) string {
	switch {
	case r.StartUnit != "":
		return "unit"
	case r.StartCommit != "":
		return "target"
	}
	return ""
}

// engineRecord puts the unit record and its hold marks, removing the marks
// of holds r no longer has.
func (a *applier) engineRecord(w core.EngineRecordWrite) error {
	if w.Ended {
		return a.repo.DeleteUnitRecords(a.ctx, a.tx, a.project, w.Unit)
	}
	r := w.Record
	rec := store.UnitRecord{
		Project: a.project, Unit: w.Unit, HandedPlanVersion: r.HandedPlanVersion,
		UrgentBranch: r.UrgentBranch, Concluded: r.Concluded, UpdatedAt: a.at,
	}
	if p := r.PendingReturn; p != nil {
		rec.PendingReturn = &store.PendingReturn{Kind: string(p.Kind), Run: p.Run, At: p.At}
	}
	if c := r.EngineCheck; c != nil {
		rec.EngineCheck = &store.EngineCheck{Submission: c.Submission, At: c.At}
	}
	if v := r.Revisit; v != nil {
		rec.Revisit = &store.Revisit{
			Key: v.Key, At: v.At, Run: v.Run, Submission: v.Submission,
			Resumes: v.Resumes, First: v.First, Pending: v.Pending,
		}
	}
	for _, f := range r.CheckFailures {
		rec.CheckFailures = append(rec.CheckFailures, store.CheckFailure{At: f.At, Reason: f.Reason})
	}
	if wh := r.Withheld; wh.Version != 0 || len(wh.Names) > 0 {
		rec.WithheldCredentials = &store.WithheldCredentials{Version: wh.Version, Names: wh.Names}
	}
	if err := a.repo.PutUnitRecord(a.ctx, a.tx, rec); err != nil {
		return err
	}
	marks, err := a.repo.HoldMarks(a.ctx, a.tx, store.HoldMarkFilter{UnitFilter: a.unitFilter(w.Unit)})
	if err != nil {
		return err
	}
	for _, m := range marks {
		if _, kept := r.Holds[port.HoldID(m.Hold)]; !kept {
			if err := a.repo.DeleteHoldMark(a.ctx, a.tx, a.project, m.Hold); err != nil {
				return err
			}
		}
	}
	for _, hold := range slices.Sorted(maps.Keys(r.Holds)) {
		m := r.Holds[hold]
		err := a.repo.PutHoldMark(a.ctx, a.tx, store.HoldMark{
			Project: a.project, Unit: w.Unit, Hold: string(hold), Report: m.Report, ReReview: m.ReReview, Loop: string(m.Loop),
			Credentials: m.Credentials,
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (a *applier) taskRecord(w core.TaskRecordWrite) error {
	if w.Ended {
		return a.repo.DeleteTaskRecord(a.ctx, a.tx, a.project, w.Task)
	}
	return a.repo.PutTaskRecord(a.ctx, a.tx, store.TaskRecord{
		Project: a.project, Task: w.Task, ArchitectReturned: w.ArchitectReturned,
		UnconcludedRuns: slices.Clone(w.Unconcluded), UnconcludedMissing: w.Missing, UpdatedAt: a.at,
	})
}

// trainRecord puts the unit's train side and each of its reports over what
// is stored, keeping the fields the record does not carry.
func (a *applier) trainRecord(w core.TrainRecordWrite) error {
	filter := a.unitFilter(w.Unit)
	stored, err := a.repo.TrainUnits(a.ctx, a.tx, filter)
	if err != nil {
		return err
	}
	u := store.TrainUnit{Project: a.project, Unit: w.Unit, HandedAt: a.at}
	if len(stored) > 0 {
		u = stored[0]
	}
	r := w.Record
	u.Approval, u.HandedPriority, u.HandedUrgent, u.HandedDependencies = r.Approval, string(r.Priority), r.Urgent, nil
	for _, d := range r.Dependencies {
		u.HandedDependencies = append(u.HandedDependencies, dependencyRef(d))
	}
	u.Hold, u.Unboard, u.UnboardFor, u.UnboardBy = string(r.Hold), string(r.Unboard), string(r.UnboardFor), nil
	for _, by := range r.UnboardBy {
		u.UnboardBy = append(u.UnboardBy, string(by))
	}
	u.Rework, u.WorktreeOwner, u.UpdatedAt = r.Rework, string(r.Worktree), a.at
	if err = a.repo.PutTrainUnit(a.ctx, a.tx, u); err != nil {
		return err
	}
	reports := r.Answered
	if r.Open != nil {
		reports = append(slices.Clone(reports), *r.Open)
	}
	if len(reports) == 0 {
		return nil
	}
	sent, err := a.repo.TrainReports(a.ctx, a.tx, filter)
	if err != nil {
		return err
	}
	for _, rep := range reports {
		if err := a.trainReport(w.Unit, rep, sent); err != nil {
			return err
		}
	}
	return nil
}

// trainReport puts rep over the stored report with its number: the answer is
// stored as the JSON text of its kind and stamped when it first appears, and
// an inapplicable answer keeps the answer stored with it.
func (a *applier) trainReport(unit ids.ItemID, rep core.TrainReport, stored []store.TrainReport) error {
	s := store.TrainReport{Project: a.project, Unit: unit, No: rep.No}
	if i := slices.IndexFunc(stored, func(s store.TrainReport) bool { return s.No == rep.No }); i >= 0 {
		s = stored[i]
	}
	answer, err := encode(rep.Answer, rep.Answer == "")
	if err != nil {
		return err
	}
	switch {
	case answer == nil:
		s.AnsweredAt = nil
	case s.AnsweredAt == nil:
		s.AnsweredAt = ptr(a.at)
	}
	old := s.Inapplicable
	s.Inapplicable = nil
	for _, in := range rep.Inapplicable {
		kept := store.InapplicableAnswer{At: in.At, Reason: in.Reason}
		if i := slices.IndexFunc(old, func(o store.InapplicableAnswer) bool { return o.At.Equal(in.At) && o.Reason == in.Reason }); i >= 0 {
			kept.Answer = old[i].Answer
		}
		s.Inapplicable = append(s.Inapplicable, kept)
	}
	s.Kind, s.Reason, s.Step, s.Related, s.Answer = string(rep.Kind), string(rep.Reason), string(rep.Step), rep.Related, answer
	s.Counted, s.ReceivedAt = rep.Counted, rep.At
	return a.repo.PutTrainReport(a.ctx, a.tx, s)
}

// memberDetail is the stored detail of a batch member: the dispatcher's
// conclusion on its plan.
type memberDetail struct {
	Depth       int                  `json:"depth,omitempty"`
	Conclusion  kinds.PlanConclusion `json:"conclusion,omitempty"`
	On          []ids.ItemID         `json:"on,omitempty"`
	Explanation string               `json:"explanation,omitempty"`
	Missing     []string             `json:"missing,omitempty"`
	Handled     bool                 `json:"handled,omitempty"`
}

// batch adds the batch when its No is 0, as the store numbers it, and
// otherwise replaces the stored batch with that No, its members' notes whole;
// a failed member is one whose conclusion is MemberFailed, a member's note is
// its detail, and the version of the task's interface list in the batch is
// the version of a member row of its task.
func (a *applier) batch(w core.BatchWrite) error {
	b := w.Batch
	pb := store.PlanBatch{Project: a.project}
	if b.No != 0 {
		stored, err := a.repo.PlanBatches(a.ctx, a.tx, store.BatchFilter{Projects: []ids.ProjectID{a.project}})
		if err != nil {
			return err
		}
		i := slices.IndexFunc(stored, func(s store.PlanBatch) bool { return s.No == b.No })
		if i < 0 {
			return fmt.Errorf("%w: plan batch %d", store.ErrNotFound, b.No)
		}
		pb = stored[i]
	}
	pb.Members = make([]store.BatchMember, len(b.Members))
	for i, m := range b.Members {
		pb.Members[i] = store.BatchMember{Unit: m.Unit, Version: m.Version}
		if slices.Contains(b.Failed, m.Unit) {
			pb.Members[i].Conclusion = MemberFailed
		}
	}
	for _, f := range b.Failed {
		if !slices.ContainsFunc(b.Members, func(m flow.BatchUnit) bool { return m.Unit == f }) {
			return fmt.Errorf("%w: failed unit %s is not a member of batch %d", core.ErrInvalid, f, b.No)
		}
	}
	for _, n := range b.Notes {
		i := slices.IndexFunc(b.Members, func(m flow.BatchUnit) bool { return m.Unit == n.Unit })
		if i < 0 {
			return fmt.Errorf("%w: noted unit %s is not a member of batch %d", core.ErrInvalid, n.Unit, b.No)
		}
		d := memberDetail{Depth: n.Depth, Conclusion: n.Conclusion, On: n.On, Explanation: n.Explanation, Missing: n.Missing, Handled: n.Handled}
		detail, err := json.Marshal(d)
		if err != nil {
			return err
		}
		pb.Members[i].Detail = detail
	}
	if b.Interfaces > 0 {
		pb.Members = append(pb.Members, store.BatchMember{Unit: b.Task, Version: b.Interfaces})
	}
	reasons, err := encode(b.Reasons, len(b.Reasons) == 0)
	if err != nil {
		return err
	}
	pb.Task, pb.Run, pb.Reasons, pb.Step, pb.CreatedAt = b.Task, b.Run, reasons, string(b.Stage), b.Since
	if w.Settled && pb.SettledAt == nil {
		pb.SettledAt = ptr(a.at)
	}
	if b.No == 0 {
		_, err := a.repo.AddPlanBatch(a.ctx, a.tx, pb)
		return err
	}
	return a.repo.PutPlanBatch(a.ctx, a.tx, pb)
}

// dispatcher adds the entry when its No is 0 and otherwise changes the stored
// entry with that No; it starts when it first runs, with a session or not.
func (a *applier) dispatcher(w core.DispatcherWrite) error {
	e := w.Entry
	d := store.DispatchEntry{Project: a.project}
	if e.No != 0 {
		stored, err := a.repo.DispatchEntries(a.ctx, a.tx, store.DispatchFilter{Projects: []ids.ProjectID{a.project}})
		if err != nil {
			return err
		}
		i := slices.IndexFunc(stored, func(s store.DispatchEntry) bool { return s.No == e.No })
		if i < 0 {
			return fmt.Errorf("%w: dispatcher entry %d", store.ErrNotFound, e.No)
		}
		d = stored[i]
	}
	d.Kind, d.TargetBranch, d.Batches, d.Session, d.CreatedAt = string(e.Kind), e.Branch, e.Batches, e.Session, e.Since
	switch {
	case !e.Running:
		d.StartedAt = nil
	case d.StartedAt == nil:
		d.StartedAt = ptr(a.at)
	}
	if w.Settled && d.SettledAt == nil {
		d.SettledAt = ptr(a.at)
	}
	if e.No == 0 {
		_, err := a.repo.AddDispatchEntry(a.ctx, a.tx, d)
		return err
	}
	return a.repo.PutDispatchEntry(a.ctx, a.tx, d)
}

// dispatcherRun records the project's dispatcher run, or the last run whose
// outcome was processed and that run no longer as the dispatcher run, the
// record's other run kept, at the decision's instant.
func (a *applier) dispatcherRun(w core.DispatcherRunWrite) error {
	stored, err := a.repo.DispatcherRuns(a.ctx, a.tx, []ids.ProjectID{a.project})
	if err != nil {
		return err
	}
	r := store.DispatcherRun{Project: a.project}
	for _, s := range stored {
		r = s
	}
	switch {
	case !w.Processed:
		r.Run = w.Run
	case r.Run == w.Run:
		r.Run, r.Processed = "", w.Run
	default:
		r.Processed = w.Run
	}
	r.RecordedAt = a.at
	return a.repo.PutDispatcherRun(a.ctx, a.tx, r)
}

// runRecord records the current run of the sessions of w's role on w's
// object, or the last run whose outcome was processed and that run no longer
// as the current one, the record's other run kept, at the decision's
// instant.
func (a *applier) runRecord(w core.RunWrite) error {
	o := store.Object{Kind: string(w.Object.Kind), ID: w.Object.ID}
	stored, err := a.repo.RunRecords(a.ctx, a.tx, store.RunRecordFilter{
		Projects: []ids.ProjectID{a.project}, Objects: []store.Object{o}, Roles: []string{string(w.Role)},
	})
	if err != nil {
		return err
	}
	r := store.RunRecord{Project: a.project, Object: o, Role: string(w.Role)}
	for _, s := range stored {
		r = s
	}
	switch {
	case !w.Processed:
		r.Run = w.Run
	case r.Run == w.Run:
		r.Run, r.Processed = "", w.Run
	default:
		r.Processed = w.Run
	}
	r.RecordedAt = a.at
	return a.repo.PutRunRecord(a.ctx, a.tx, r)
}

func (a *applier) fault(w core.FaultWrite) error {
	if w.Ended {
		return a.repo.DeleteBranchFault(a.ctx, a.tx, a.project, w.Branch)
	}
	stored, err := a.repo.BranchFaults(a.ctx, a.tx, []ids.ProjectID{a.project})
	if err != nil {
		return err
	}
	f := store.BranchFault{Project: a.project, TargetBranch: w.Branch}
	if i := slices.IndexFunc(stored, func(s store.BranchFault) bool { return s.TargetBranch == w.Branch }); i >= 0 {
		f = stored[i]
	}
	r := w.Record
	if f.Evidence, err = json.Marshal(r.Evidence); err != nil {
		return err
	}
	f.Step, f.CauseAt, f.Task, f.RepairUnits, f.Pending = string(r.Step), r.InvestigatedAt, r.Task, r.RepairUnits, r.Pending
	f.OpenedAt, f.UpdatedAt = r.Since, a.at
	return a.repo.PutBranchFault(a.ctx, a.tx, f)
}

func (a *applier) unitFilter(unit ids.ItemID) store.UnitFilter {
	return store.UnitFilter{Projects: []ids.ProjectID{a.project}, Units: []ids.ItemID{unit}}
}

func dependencyRef(d port.Dependency) store.DependencyRef {
	return store.DependencyRef{
		Kind: string(d.Kind), Waiting: d.Waiting, Counterpart: d.Counterpart, Until: string(d.Until), Blocks: string(d.Blocks),
	}
}

func ptr[T any](v T) *T { return &v }
