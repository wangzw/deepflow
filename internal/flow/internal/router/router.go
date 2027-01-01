// Package router finds the routes of an input, the rows that register it and
// the objects they are about, with core.RouteInput over flow's store and the
// reads of the lower modules, in the caller's transaction.
package router

import (
	"context"
	"fmt"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Router routes inputs.
type Router struct {
	repo     store.Repository
	ledger   port.LedgerReader
	agent    port.Agent
	external port.External
}

// New returns a Router over repo and the ports.
func New(repo store.Repository, ledger port.LedgerReader, agent port.Agent, external port.External) *Router {
	return &Router{repo: repo, ledger: ledger, agent: agent, external: external}
}

// Route returns the routes of in as core.RouteInput gives them, every read
// made in tx for the input's project.
func (r *Router) Route(ctx context.Context, tx *gorm.DB, in core.Input) ([]core.Route, error) {
	return core.RouteInput(in, resolver{Router: r, ctx: ctx, tx: tx, project: in.Project})
}

type resolver struct {
	*Router
	ctx     context.Context
	tx      *gorm.DB
	project ids.ProjectID
}

func (v resolver) Items(items []ids.ItemID) ([]port.ItemInfo, error) {
	return v.ledger.Items(v.ctx, v.tx, items)
}

func (v resolver) Origin(task ids.ItemID) (port.Origin, error) {
	tasks, err := v.ledger.Tasks(v.ctx, v.tx, []ids.ItemID{task})
	if err != nil || len(tasks) == 0 {
		return port.Origin{}, firstError(err, fmt.Errorf("%w: task %s", core.ErrUnknownItem, task))
	}
	return tasks[0].Origin, nil
}

func (v resolver) OriginTasks(o port.Origin) ([]ids.ItemID, error) {
	infos, err := v.ledger.OriginTasks(v.ctx, v.tx, o)
	out := make([]ids.ItemID, len(infos))
	for i, in := range infos {
		out[i] = in.ID
	}
	return out, err
}

func (v resolver) Pending(id ids.PendingID) (port.PendingValue, error) {
	return v.ledger.Pending(v.ctx, v.tx, id)
}

func (v resolver) Session(session ids.SessionID) (port.SessionKind, port.Owner, error) {
	s, err := v.agent.Session(v.ctx, v.tx, session)
	return s.Kind, s.Owner, err
}

func (v resolver) Run(run ids.RunID) (ids.SessionID, port.SessionKind, port.Owner, error) {
	r, err := v.agent.Run(v.ctx, v.tx, run)
	return r.Session, r.Kind, r.Owner, err
}

func (v resolver) Action(key ids.IdempotencyKey) (core.ObjectRef, error) {
	a, err := v.repo.Action(v.ctx, v.tx, key)
	return core.ObjectRef{Kind: core.ObjectKind(a.Object.Kind), ID: a.Object.ID}, err
}

func (v resolver) Issue(issue port.IssueRef) (ids.ItemID, bool, error) {
	states, err := v.external.IssueStates(v.ctx, v.tx, v.project)
	i := slices.IndexFunc(states, func(s port.IssueState) bool { return s.Issue == issue })
	if err != nil || i < 0 {
		return "", false, err
	}
	return states[i].Item, true, nil
}

// ReportTask reads the report from the receiving project's record, which
// keeps the sending task.
func (v resolver) ReportTask(report ids.ReportID) (ids.ItemID, error) {
	reports, err := v.repo.Reports(v.ctx, v.tx, store.ReportFilter{IDs: []ids.ReportID{report}})
	if err != nil || len(reports) == 0 {
		return "", firstError(err, fmt.Errorf("%w: report %s", core.ErrUnknownItem, report))
	}
	return reports[0].FromTask, nil
}

// Collating looks for an open entry of the dispatcher queue that a session
// works on and that compares a batch with unit as a member.
func (v resolver) Collating(unit ids.ItemID) (bool, error) {
	entries, err := v.repo.DispatchEntries(v.ctx, v.tx, store.DispatchFilter{Projects: []ids.ProjectID{v.project}, OpenOnly: true})
	if err != nil {
		return false, err
	}
	batches, err := v.repo.PlanBatches(v.ctx, v.tx, store.BatchFilter{Projects: []ids.ProjectID{v.project}, Units: []ids.ItemID{unit}})
	return slices.ContainsFunc(entries, func(e store.DispatchEntry) bool {
		return e.Session != "" && slices.ContainsFunc(batches, func(b store.PlanBatch) bool { return slices.Contains(e.Batches, b.No) })
	}), err
}

// Objects gives the units whose close-out is unfinished as those with a
// worktree, engine or train record, as the loader's whole scope does, and the
// tasks whose close-out is unfinished as those with a task record, which the
// loader shows as core.TaskView.Recorded.
func (v resolver) Objects() (units, tasks []ids.ItemID, err error) {
	open, err := v.ledger.OpenItems(v.ctx, v.tx, v.project)
	if err != nil {
		return nil, nil, err
	}
	for _, in := range open {
		switch in.Kind {
		case port.ItemKindUnit:
			units = append(units, in.ID)
		case port.ItemKindTask:
			tasks = append(tasks, in.ID)
		}
	}
	f := store.UnitFilter{Projects: []ids.ProjectID{v.project}}
	trees, err := v.repo.Worktrees(v.ctx, v.tx, f)
	if err != nil {
		return nil, nil, err
	}
	for _, t := range trees {
		units = append(units, t.Unit)
	}
	recs, err := v.repo.UnitRecords(v.ctx, v.tx, f)
	if err != nil {
		return nil, nil, err
	}
	for _, rec := range recs {
		units = append(units, rec.Unit)
	}
	trains, err := v.repo.TrainUnits(v.ctx, v.tx, f)
	if err != nil {
		return nil, nil, err
	}
	for _, t := range trains {
		units = append(units, t.Unit)
	}
	taskRecs, err := v.repo.TaskRecords(v.ctx, v.tx, store.TaskFilter{Projects: []ids.ProjectID{v.project}})
	if err != nil {
		return nil, nil, err
	}
	for _, rec := range taskRecs {
		tasks = append(tasks, rec.Task)
	}
	return slices.Compact(slices.Sorted(slices.Values(units))), slices.Compact(slices.Sorted(slices.Values(tasks))), nil
}

func (v resolver) Reports() ([]core.ReportRef, error) {
	stored, err := v.repo.Reports(v.ctx, v.tx, store.ReportFilter{Projects: []ids.ProjectID{v.project}})
	if err != nil {
		return nil, err
	}
	out := make([]core.ReportRef, len(stored))
	for i, rep := range stored {
		out[i] = core.ReportRef{ID: rep.ID, Progress: flow.ReportProgress(rep.Progress)}
		if out[i].Progress != flow.ReportExistingItem || len(rep.Conclusion) == 0 {
			continue
		}
		c, err := kinds.Decode(rep.Conclusion)
		if err != nil {
			return nil, fmt.Errorf("report %s: %w", rep.ID, err)
		}
		if e, ok := c.(*kinds.TriagerExisting); ok {
			out[i].Item = e.Item
		}
	}
	return out, nil
}

func (v resolver) Faults() ([]core.FaultRef, error) {
	stored, err := v.repo.BranchFaults(v.ctx, v.tx, []ids.ProjectID{v.project})
	out := make([]core.FaultRef, len(stored))
	for i, f := range stored {
		out[i] = core.FaultRef{Branch: f.TargetBranch, Task: f.Task, RepairUnits: f.RepairUnits}
	}
	return out, err
}

// Matter finds the open entry of task's architect queue that run took.
func (v resolver) Matter(task ids.ItemID, run ids.RunID) ([]ids.ItemID, error) {
	items, err := v.repo.QueueItems(v.ctx, v.tx, store.QueueFilter{
		Projects: []ids.ProjectID{v.project}, Owners: []store.Object{{Kind: string(flow.ObjectTask), ID: string(task)}},
		Boxes: []string{records.BoxArchitect}, OpenOnly: true,
	})
	i := slices.IndexFunc(items, func(q store.QueueItem) bool { return q.TakenRun == run })
	if err != nil || i < 0 {
		return nil, err
	}
	return items[i].Units, nil
}

func (v resolver) TrainReport(no int64) (ids.ItemID, error) {
	reports, err := v.repo.TrainReports(v.ctx, v.tx, store.UnitFilter{Projects: []ids.ProjectID{v.project}})
	i := slices.IndexFunc(reports, func(r store.TrainReport) bool { return r.No == no })
	if err != nil || i < 0 {
		return "", firstError(err, fmt.Errorf("%w: train report %d", core.ErrUnknownItem, no))
	}
	return reports[i].Unit, nil
}

// Investigation finds the open entry of the dispatcher queue that session
// works on.
func (v resolver) Investigation(session ids.SessionID) (string, error) {
	entries, err := v.repo.DispatchEntries(v.ctx, v.tx, store.DispatchFilter{Projects: []ids.ProjectID{v.project}, OpenOnly: true})
	i := slices.IndexFunc(entries, func(e store.DispatchEntry) bool { return e.Session == session && e.TargetBranch != "" })
	if err != nil || i < 0 {
		return "", firstError(err, fmt.Errorf("%w: fault looked into by %s", core.ErrUnknownItem, session))
	}
	return entries[i].TargetBranch, nil
}

func firstError(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
