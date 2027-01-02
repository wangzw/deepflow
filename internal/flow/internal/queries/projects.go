package queries

import (
	"context"
	"encoding/json"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Projects returns the view of project, or of every registered project in
// project order. A project that is not registered has no view.
func (q *Queries) Projects(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]flow.ProjectView, error) {
	return delegate(ctx, q, tx, checkProject(project), func(tx *gorm.DB) ([]flow.ProjectView, error) {
		policies, err := q.store.Policies(ctx, tx, projectFilter(project))
		if err != nil {
			return nil, readFailed("the policies", err)
		}
		var views []flow.ProjectView
		var projects []ids.ProjectID
		for _, p := range policies {
			if p.Project == "" {
				continue
			}
			v := flow.ProjectView{Project: p.Project}
			if err := json.Unmarshal(p.Document, &v.Policy); err != nil {
				return nil, fmt.Errorf("%w: the policy of %s does not decode", core.ErrInvalid, p.Project)
			}
			views = append(views, v)
			projects = append(projects, p.Project)
		}
		if len(views) == 0 {
			return nil, nil
		}
		index := make(map[ids.ProjectID]*flow.ProjectView, len(views))
		for i := range views {
			index[views[i].Project] = &views[i]
		}
		if err := q.fillPeriods(ctx, tx, projects, index); err != nil {
			return nil, err
		}
		if err := q.fillEngineers(ctx, tx, projects, index); err != nil {
			return nil, err
		}
		if err := q.fillUnmeetable(ctx, tx, projects, index); err != nil {
			return nil, err
		}
		return views, nil
	})
}

// fillPeriods adds the pauses and the dispatch stops, each in the order the
// store returns them: by project and then by number.
func (q *Queries) fillPeriods(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID, index map[ids.ProjectID]*flow.ProjectView) error {
	f := store.PeriodFilter{Projects: projects}
	pauses, err := q.store.Pauses(ctx, tx, f)
	if err != nil {
		return readFailed("the pauses", err)
	}
	for _, p := range pauses {
		if v := index[p.Project]; v != nil {
			v.Pauses = append(v.Pauses, flow.Period{Start: p.StartedAt, End: p.EndedAt})
		}
	}
	stops, err := q.store.DispatchStops(ctx, tx, f)
	if err != nil {
		return readFailed("the dispatch stops", err)
	}
	for _, s := range stops {
		reason, err := flow.ParseDispatchStopReason(s.Reason)
		if err != nil {
			return fmt.Errorf("%w: dispatch stop of %s: %w", core.ErrInvalid, s.Project, err)
		}
		if v := index[s.Project]; v != nil {
			v.DispatchStops = append(v.DispatchStops, flow.DispatchStopView{Reason: reason, Since: s.StartedAt, End: s.EndedAt, RetryAt: s.NextTryAt})
		}
	}
	return nil
}

// fillEngineers counts the distinct units of each project whose engineer
// counts as running, as records.Loader counts them: a running engineer run,
// or an unfinished action that starts the engineer or prepares its worktree.
func (q *Queries) fillEngineers(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID, index map[ids.ProjectID]*flow.ProjectView) error {
	units := map[ids.ProjectID]map[ids.ItemID]bool{}
	add := func(project ids.ProjectID, unit ids.ItemID) {
		if index[project] == nil || unit == "" {
			return
		}
		if units[project] == nil {
			units[project] = map[ids.ItemID]bool{}
		}
		units[project][unit] = true
	}
	runs, err := q.agent.Runs(ctx, tx, port.RunQuery{Kinds: []port.SessionKind{port.SessionKindEngineer}, Running: true})
	if err != nil {
		return readFailed("the runs", err)
	}
	for _, run := range runs {
		add(run.Owner.Project, run.Owner.Item)
	}
	starts, err := q.store.Actions(ctx, tx, store.ActionFilter{
		Projects: projects, Unfinished: true,
		Kinds: []string{string(core.ActionStartEngineer), string(core.ActionPrepareWorktree)},
	})
	if err != nil {
		return readFailed("the actions", err)
	}
	for _, a := range starts {
		add(a.Project, ids.ItemID(a.Object.ID))
	}
	for p, set := range units {
		index[p].RunningEngineers = len(set)
	}
	return nil
}

// fillUnmeetable adds the open entries of the architects' queues that the
// engine queued for a dependency or wait that will never be met.
func (q *Queries) fillUnmeetable(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID, index map[ids.ProjectID]*flow.ProjectView) error {
	items, err := q.store.QueueItems(ctx, tx, store.QueueFilter{Projects: projects, Boxes: []string{records.BoxArchitect}, OpenOnly: true})
	if err != nil {
		return readFailed("the queue items", err)
	}
	for _, it := range items {
		v, d := index[it.Project], it.Dependency
		if v == nil || d == nil || it.Kind != string(flow.OriginNeverMet) {
			continue
		}
		ref := flow.DependencyRef{
			Kind: flow.DependencyKind(d.Kind), Project: it.Project, Waiting: d.Waiting, Counterpart: d.Counterpart,
			Until: d.Until, Blocks: d.Blocks,
		}
		v.Unmeetable = append(v.Unmeetable, flow.UnmeetableView{Ref: ref, Since: it.CreatedAt})
	}
	return nil
}
