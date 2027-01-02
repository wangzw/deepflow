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

// policy fills the policy of the project, or of the service level when the
// project is empty; it stays zero while none is stored.
func (r *reading) policy() error {
	stored, err := r.repo.Policies(r.ctx, r.tx, []ids.ProjectID{r.s.Project})
	if err != nil || len(stored) == 0 {
		return err
	}
	if err := json.Unmarshal(stored[0].Document, &r.s.ProjectView.Policy); err != nil {
		return fmt.Errorf("policy of project %q: %w", r.s.Project, err)
	}
	return nil
}

// whole sets scope to every open unit and task of the project, its ended
// units that still have a worktree, engine or train record and the tasks
// toAnswer gives; its reports stay nil, which stands for every report of the
// project.
func (r *reading) whole(scope *core.Scope) error {
	open, err := r.ledger.OpenItems(r.ctx, r.tx, r.s.Project)
	if err != nil {
		return err
	}
	w := core.Scope{Whole: true, Dispatcher: true}
	for _, in := range open {
		switch in.Kind {
		case port.ItemKindUnit:
			w.Units = append(w.Units, in.ID)
		case port.ItemKindTask:
			w.Tasks = append(w.Tasks, in.ID)
		}
	}
	f := store.UnitFilter{Projects: []ids.ProjectID{r.s.Project}}
	trees, err := r.repo.Worktrees(r.ctx, r.tx, f)
	if err != nil {
		return err
	}
	for _, t := range trees {
		w.Units = append(w.Units, t.Unit)
	}
	recs, err := r.repo.UnitRecords(r.ctx, r.tx, f)
	if err != nil {
		return err
	}
	for _, rec := range recs {
		w.Units = append(w.Units, rec.Unit)
	}
	trains, err := r.repo.TrainUnits(r.ctx, r.tx, f)
	if err != nil {
		return err
	}
	for _, t := range trains {
		w.Units = append(w.Units, t.Unit)
	}
	tasks, err := r.toAnswer()
	if err != nil {
		return err
	}
	w.Units, w.Tasks = unique(w.Units), unique(append(w.Tasks, tasks...))
	*scope = w
	return nil
}

// toAnswer returns the tasks, ended ones included, under which the project's
// questions and user's words neither delivered nor answered are stored, each
// item's kind read by id from the ledger: the architect of an ended one is
// resumed only to answer (design-flow "任务的判定表", row 已结束).
func (r *reading) toAnswer() ([]ids.ItemID, error) {
	stored, err := r.repo.Deliveries(r.ctx, r.tx, store.DeliveryFilter{
		Projects: []ids.ProjectID{r.s.Project}, Kinds: []string{string(core.DeliveryQuestion), string(core.DeliveryWords)}, UndeliveredOnly: true,
	})
	if err != nil {
		return nil, err
	}
	var items []ids.ItemID
	for _, d := range stored {
		if d.Reply == nil {
			items = append(items, d.Item)
		}
	}
	if items = missing(items, map[ids.ItemID]bool{}); len(items) == 0 {
		return nil, nil
	}
	infos, err := r.ledger.Items(r.ctx, r.tx, items)
	if err != nil {
		return nil, err
	}
	var tasks []ids.ItemID
	for _, in := range infos {
		if in.Kind == port.ItemKindTask {
			tasks = append(tasks, in.ID)
		}
	}
	return tasks, nil
}

// reports holds the reports of scope, every report the project received for
// a whole scope, each with every task registered for it (ledger Tasks, by
// origin), ended ones included, and holds those tasks.
func (r *reading) reports(scope core.Scope) error {
	if !scope.Whole && len(scope.Reports) == 0 {
		return nil
	}
	stored, err := r.repo.Reports(r.ctx, r.tx, store.ReportFilter{Projects: []ids.ProjectID{r.s.Project}, IDs: scope.Reports})
	if err != nil || len(stored) == 0 {
		return err
	}
	var tasks []ids.ItemID
	for _, rep := range stored {
		v, err := reportView(rep)
		if err != nil {
			return err
		}
		infos, err := r.ledger.OriginTasks(r.ctx, r.tx, port.Origin{Report: rep.ID})
		if err != nil {
			return err
		}
		for _, in := range infos {
			v.Tasks = append(v.Tasks, in.ID)
		}
		tasks = append(tasks, v.Tasks...)
		r.s.Reports[rep.ID] = v
	}
	return r.ledgerTasks(tasks)
}

// reportView is the inverse of the writer's report: the known items and the
// user's answer are stored as JSON, the conclusion as the result document.
func reportView(rep store.Report) (*core.ReportView, error) {
	v := &core.ReportView{
		ID: rep.ID, FromProject: rep.FromProject, FromTask: rep.FromTask, Follows: rep.Follows, Content: rep.Content,
		Basis: rep.Basis, Progress: flow.ReportProgress(rep.Progress), Completions: rep.Completions, Run: flow.RunNone,
	}
	var err error
	if len(rep.KnownItems) > 0 {
		err = json.Unmarshal(rep.KnownItems, &v.Known)
	}
	if len(rep.Conclusion) > 0 && err == nil {
		v.Conclusion, err = kinds.Decode(rep.Conclusion)
	}
	if len(rep.UserAnswer) > 0 && err == nil {
		v.UserAnswer = new(flow.AnswerPending)
		err = json.Unmarshal(rep.UserAnswer, v.UserAnswer)
	}
	if err != nil {
		return nil, fmt.Errorf("report %s: %w", rep.ID, err)
	}
	return v, nil
}

// urgentChain holds the items that the dependencies, the waits and the
// unreleased holds of each unfinished urgent unit of the project among units
// lead to, from one counterpart to the next: a work item stands for its unit
// and a task for its units that have not ended. The engine looks along them
// for the regular units an urgent unit waits for (design-flow "目标分支故障").
func (r *reading) urgentChain(units []ids.ItemID) error {
	var next []ids.ItemID
	for _, id := range units {
		if v := r.s.Units[id].Ledger; v.Project == r.s.Project && v.Urgent && !v.Status.Ended() {
			next = append(next, id)
		}
	}
	seen := map[ids.ItemID]bool{}
	for len(next) > 0 {
		for _, id := range next {
			seen[id] = true
		}
		cu, ct, err := r.counterparts(next, nil)
		if err != nil {
			return err
		}
		if err = r.ledgerTasks(ct); err != nil {
			return err
		}
		for _, id := range ct {
			for _, u := range r.s.Tasks[id].Ledger.Units {
				if !u.Status.Ended() {
					cu = append(cu, u.ID)
				}
			}
		}
		if err = r.ledgerUnits(cu); err != nil {
			return err
		}
		next = slices.DeleteFunc(unique(cu), func(id ids.ItemID) bool { return seen[id] })
	}
	return nil
}

// projectView fills the project's own state: the pause in force, the stops
// of dispatch in force, the pending items about the project itself, the
// dispatcher queue, the dispatcher run and the last one processed, the plan
// batches not settled, the current faults and the urgent units; a failed
// batch member is one whose conclusion is MemberFailed.
func (r *reading) projectView() error {
	p, projects := &r.s.ProjectView, []ids.ProjectID{r.s.Project}
	pauses, err := r.repo.Pauses(r.ctx, r.tx, store.PeriodFilter{Projects: projects, OpenOnly: true})
	if err != nil {
		return err
	}
	for _, pause := range pauses {
		p.PausedSince = ptr(pause.StartedAt)
	}
	stops, err := r.repo.DispatchStops(r.ctx, r.tx, store.PeriodFilter{Projects: projects, OpenOnly: true})
	if err != nil {
		return err
	}
	for _, d := range stops {
		v := core.DispatchStop{
			Reason: flow.DispatchStopReason(d.Reason), Since: d.StartedAt, RetryAt: d.NextTryAt, ResetAt: d.ResetAt, Detail: d.Detail,
			TrialAt: d.TrialAt,
		}
		if d.Trial.Kind != "" {
			v.Trial = &core.ObjectRef{Kind: core.ObjectKind(d.Trial.Kind), ID: d.Trial.ID}
		}
		p.DispatchStops = append(p.DispatchStops, v)
	}
	if p.Pendings, err = r.ledger.ProjectPendings(r.ctx, r.tx, r.s.Project); err != nil {
		return err
	}
	entries, err := r.repo.DispatchEntries(r.ctx, r.tx, store.DispatchFilter{Projects: projects, OpenOnly: true})
	if err != nil {
		return err
	}
	for _, e := range entries {
		p.DispatcherQueue = append(p.DispatcherQueue, core.DispatcherEntry{
			No: e.No, Kind: flow.DispatcherKind(e.Kind), Branch: e.TargetBranch, Batches: e.Batches, Since: e.CreatedAt, Session: e.Session,
			Running: e.StartedAt != nil,
		})
	}
	runs, err := r.repo.DispatcherRuns(r.ctx, r.tx, projects)
	if err != nil {
		return err
	}
	for _, run := range runs {
		p.DispatcherRun, p.ProcessedDispatcherRun = run.Run, run.Processed
	}
	batches, err := r.repo.PlanBatches(r.ctx, r.tx, store.BatchFilter{Projects: projects, OpenOnly: true})
	if err != nil {
		return err
	}
	for _, b := range batches {
		var v core.Batch
		if v, err = loadedBatch(b); err != nil {
			return err
		}
		p.Batches = append(p.Batches, v)
	}
	if err = r.held(); err != nil {
		return err
	}
	if err = r.grantsAndInstructions(); err != nil {
		return err
	}
	if err = r.faults(); err != nil {
		return err
	}
	return r.urgent()
}

// loadedBatch returns the batch b stores: the row of its task holds the version
// of its interface list, and a member's detail its note.
func loadedBatch(b store.PlanBatch) (core.Batch, error) {
	v := core.Batch{No: b.No, Task: b.Task, Stage: flow.BatchStage(b.Step), Since: b.CreatedAt, Run: b.Run}
	if len(b.Reasons) > 0 {
		if err := json.Unmarshal(b.Reasons, &v.Reasons); err != nil {
			return v, fmt.Errorf("reasons of plan batch %d: %w", b.No, err)
		}
	}
	for _, m := range b.Members {
		if m.Unit == b.Task {
			v.Interfaces = m.Version
			continue
		}
		v.Members = append(v.Members, flow.BatchUnit{Unit: m.Unit, Version: m.Version})
		if m.Conclusion == MemberFailed {
			v.Failed = append(v.Failed, m.Unit)
		}
		if len(m.Detail) == 0 {
			continue
		}
		var d memberDetail
		if err := json.Unmarshal(m.Detail, &d); err != nil {
			return v, fmt.Errorf("note on %s in plan batch %d: %w", m.Unit, b.No, err)
		}
		v.Notes = append(v.Notes, core.MemberNote{
			Unit: m.Unit, Depth: d.Depth, Conclusion: d.Conclusion, On: d.On, Explanation: d.Explanation, Missing: d.Missing, Handled: d.Handled,
		})
	}
	return v, nil
}

// held fills the held deliveries of the project, each with the unit or task
// it is stored under; a held delivery stored under no item is a defect, as no
// session asks a question without a unit or task.
func (r *reading) held() error {
	stored, err := r.repo.Deliveries(r.ctx, r.tx, store.DeliveryFilter{Projects: []ids.ProjectID{r.s.Project}})
	if err != nil {
		return err
	}
	stored = slices.DeleteFunc(stored, func(d store.Delivery) bool { return d.Status != DeliveryHeld })
	if len(stored) == 0 {
		return nil
	}
	var items []ids.ItemID
	for _, d := range stored {
		if d.Item == "" {
			return fmt.Errorf("%w: held delivery %s %s is stored under no item", core.ErrInvalid, d.Kind, d.Ref)
		}
		items = append(items, d.Item)
	}
	infos, err := r.ledger.Items(r.ctx, r.tx, missing(items, map[ids.ItemID]bool{}))
	if err != nil {
		return err
	}
	kindOf := make(map[ids.ItemID]core.ObjectKind, len(infos))
	for _, in := range infos {
		if in.Kind == port.ItemKindTask {
			kindOf[in.ID] = core.ObjectTask
		} else {
			kindOf[in.ID] = core.ObjectUnit
		}
	}
	for _, d := range stored {
		kind, ok := kindOf[d.Item]
		if !ok {
			return fmt.Errorf("%w: held delivery %s %s is for an item the ledger does not know", store.ErrNotFound, d.Kind, d.Ref)
		}
		owner := core.ObjectRef{Kind: kind, ID: string(d.Item)}
		v, err := deliveryView(d)
		if err != nil {
			return err
		}
		r.s.ProjectView.Held = append(r.s.ProjectView.Held, core.HeldDelivery{Owner: owner, Delivery: v})
	}
	return nil
}

// grantsAndInstructions fills the grants and the instructions of the project
// in the order of their numbers, revoked, expired and deleted ones included;
// a row stored before identifiers has none and is left out.
func (r *reading) grantsAndInstructions() error {
	projects := []ids.ProjectID{r.s.Project}
	grants, err := r.repo.Grants(r.ctx, r.tx, store.GrantFilter{Projects: projects})
	if err != nil {
		return err
	}
	p := &r.s.ProjectView
	for _, g := range grants {
		if g.ID != "" {
			p.Grants = append(p.Grants, core.GrantRecord{
				ID: flow.GrantID(g.ID), Until: g.ExpiresAt, Credentials: g.Credentials, Revoked: g.RevokedAt != nil,
			})
		}
	}
	directives, err := r.repo.Directives(r.ctx, r.tx, store.DirectiveFilter{Projects: projects, IncludeDeleted: true})
	if err != nil {
		return err
	}
	for _, d := range directives {
		if d.ID != "" {
			p.Instructions = append(p.Instructions, core.InstructionRecord{ID: flow.InstructionID(d.ID), Deleted: d.DeletedAt != nil})
		}
	}
	return nil
}

// faults fills the current fault of each target branch of the project, its
// evidence stored as JSON.
func (r *reading) faults() error {
	stored, err := r.repo.BranchFaults(r.ctx, r.tx, []ids.ProjectID{r.s.Project})
	if err != nil || len(stored) == 0 {
		return err
	}
	faults := make(map[string]core.FaultRecord, len(stored))
	for _, f := range stored {
		v := core.FaultRecord{
			Step: core.FaultStep(f.Step), InvestigatedAt: f.CauseAt, Task: f.Task, RepairUnits: f.RepairUnits,
			Pending: f.Pending, Since: f.OpenedAt,
		}
		if len(f.Evidence) > 0 {
			if err := json.Unmarshal(f.Evidence, &v.Evidence); err != nil {
				return fmt.Errorf("evidence of the fault of %s: %w", f.TargetBranch, err)
			}
		}
		faults[f.TargetBranch] = v
	}
	r.s.ProjectView.Faults = faults
	return nil
}

// urgent fills the urgent units of the project that have not ended by the
// target branch they board urgently on.
func (r *reading) urgent() error {
	stored, err := r.repo.UrgentUnits(r.ctx, r.tx, store.UrgentFilter{Projects: []ids.ProjectID{r.s.Project}})
	if err != nil || len(stored) == 0 {
		return err
	}
	list := make([]ids.ItemID, len(stored))
	for i, u := range stored {
		list[i] = u.Unit
	}
	infos, err := r.ledger.Items(r.ctx, r.tx, list)
	if err != nil {
		return err
	}
	open := map[ids.ItemID]bool{}
	for _, in := range infos {
		open[in.ID] = !in.Status.Ended()
	}
	for _, u := range stored {
		if !open[u.Unit] {
			continue
		}
		if r.s.ProjectView.Urgent == nil {
			r.s.ProjectView.Urgent = map[string][]ids.ItemID{}
		}
		r.s.ProjectView.Urgent[u.TargetBranch] = append(r.s.ProjectView.Urgent[u.TargetBranch], u.Unit)
	}
	return nil
}

// branches fills train's state of each target branch of the project.
func (r *reading) branches() error {
	states, err := r.train.TargetBranches(r.ctx, r.tx, r.s.Project)
	if err != nil {
		return err
	}
	for _, b := range states {
		r.s.Branches[b.Target] = b
	}
	return nil
}
