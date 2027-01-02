package assembly

import (
	"cmp"
	"context"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/flow"
)

type dispatchStops struct{ flow flow.StateQueries }

func newDispatchStops(q flow.StateQueries) dashboard.DispatchStopsPort { return dispatchStops{flow: q} }

// DispatchStops returns the stops of dispatch in force in project, or in every
// project when it is empty, ordered by project, reason and start.
func (a dispatchStops) DispatchStops(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]dashboard.DispatchStopFact, error) {
	views, err := a.flow.Projects(ctx, tx, project)
	if err != nil {
		return nil, failure("flow", "read projects", err)
	}
	var out []dashboard.DispatchStopFact
	for _, v := range views {
		for _, s := range v.DispatchStops {
			if s.End != nil {
				continue
			}
			reason, mapErr := flowStopReasons.of(s.Reason)
			if mapErr != nil {
				return nil, mapErr
			}
			out = append(out, dashboard.DispatchStopFact{Project: v.Project, Reason: reason, Since: s.Since, RetryAt: s.RetryAt})
		}
	}
	slices.SortStableFunc(out, func(x, y dashboard.DispatchStopFact) int {
		return cmp.Or(cmp.Compare(x.Project, y.Project), cmp.Compare(x.Reason, y.Reason), x.Since.Compare(y.Since))
	})
	return out, nil
}

type actionOwners struct{ flow flow.StateQueries }

func newActionOwners(q flow.StateQueries) dashboard.ActionOwners { return actionOwners{flow: q} }

// ActionOwners returns, for each of keys that names an open action on a unit
// or a task, the action's object, in ascending order of key. A done action, an
// action on another kind of object and a key flow does not know are left out.
func (a actionOwners) ActionOwners(ctx context.Context, tx *gorm.DB, keys []string) ([]dashboard.OwnerFact, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	actions, err := flowReadAll("read actions", func(cursor string) ([]flow.ActionRecord, string, error) {
		page, err := a.flow.Actions(ctx, tx, flow.ActionQuery{Open: true, Cursor: cursor, Limit: flowPage})
		return page.Actions, page.Next, err
	})
	if err != nil {
		return nil, err
	}
	asked := make(map[string]bool, len(keys))
	for _, k := range keys {
		asked[k] = true
	}
	var out []dashboard.OwnerFact
	for _, r := range actions {
		kind := r.Object.Kind
		if (kind == flow.ObjectUnit || kind == flow.ObjectTask) && asked[string(r.Key)] {
			out = append(out, dashboard.OwnerFact{ID: string(r.Key), Item: ids.ItemID(r.Object.ID)})
		}
	}
	slices.SortFunc(out, func(x, y dashboard.OwnerFact) int { return cmp.Compare(x.ID, y.ID) })
	return out, nil
}
