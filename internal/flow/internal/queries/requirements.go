package queries

import (
	"context"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// projectFilter is the store's selection of project; nil selects every
// project.
func projectFilter(project ids.ProjectID) []ids.ProjectID {
	if project == "" {
		return nil
	}
	return []ids.ProjectID{project}
}

// Requirements returns one page of the requirements of q.Project, or of every
// project, in the order they were submitted. A requirement is withdrawn when
// it was withdrawn, done when it has tasks and all of them ended, and in
// progress otherwise. A done requirement ends when its last task did.
func (q *Queries) Requirements(ctx context.Context, tx *gorm.DB, rq flow.RequirementQuery) (flow.RequirementPage, error) {
	check := checkList(listRequirements, rq.Validate(), rq.Cursor)
	return delegate(ctx, q, tx, check, func(tx *gorm.DB) (flow.RequirementPage, error) {
		stored, err := q.store.Requirements(ctx, tx, store.RequirementFilter{Projects: projectFilter(rq.Project)})
		if err != nil {
			return flow.RequirementPage{}, readFailed("the requirements", err)
		}
		slices.SortStableFunc(stored, func(a, b store.Requirement) int {
			return strings.Compare(requirementKey(a), requirementKey(b))
		})
		page, next, err := paged(listRequirements, stored, rq.Cursor, rq.Limit, requirementKey)
		if err != nil {
			return flow.RequirementPage{}, err
		}
		out := flow.RequirementPage{Next: next}
		for _, r := range page {
			v, err := q.requirementView(ctx, tx, r)
			if err != nil {
				return flow.RequirementPage{}, err
			}
			out.Requirements = append(out.Requirements, v)
		}
		return out, nil
	})
}

func requirementKey(r store.Requirement) string { return timeKey(r.SubmittedAt) + "/" + string(r.ID) }

func (q *Queries) requirementView(ctx context.Context, tx *gorm.DB, r store.Requirement) (flow.RequirementView, error) {
	tasks, err := q.ledger.OriginTasks(ctx, tx, port.Origin{Requirement: r.ID})
	if err != nil {
		return flow.RequirementView{}, readFailed("the tasks of a requirement", err)
	}
	v := flow.RequirementView{
		ID: r.ID, Project: r.Project, Words: r.Words, Statement: r.Statement, DesignDocument: r.DesignDoc,
		TargetBranch: r.TargetBranch, CompletionCriteria: r.Completion, Conversation: r.Conversation, Control: r.Control,
		SubmittedAt: r.SubmittedAt, WithdrawnAt: r.WithdrawnAt,
	}
	allEnded := len(tasks) > 0
	for _, t := range tasks {
		v.Tasks = append(v.Tasks, t.ID)
		allEnded = allEnded && t.Status.Ended()
	}
	switch {
	case r.WithdrawnAt != nil:
		v.Progress = flow.RequirementWithdrawn
	case allEnded:
		v.Progress = flow.RequirementDone
		if v.EndedAt, err = q.lastEnd(ctx, tx, v.Tasks); err != nil {
			return flow.RequirementView{}, err
		}
	default:
		v.Progress = flow.RequirementInProgress
	}
	return v, nil
}

// lastEnd returns the latest time any of tasks reached its status.
func (q *Queries) lastEnd(ctx context.Context, tx *gorm.DB, tasks []ids.ItemID) (*time.Time, error) {
	values, err := q.ledger.Tasks(ctx, tx, tasks)
	if err != nil {
		return nil, readFailed("the status times of a requirement's tasks", err)
	}
	var last time.Time
	for _, t := range values {
		if t.StatusSince.After(last) {
			last = t.StatusSince
		}
	}
	if last.IsZero() {
		return nil, nil
	}
	return &last, nil
}
