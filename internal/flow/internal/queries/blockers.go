package queries

import (
	"cmp"
	"context"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// registeredProjects returns the registered projects among project, or every
// registered project when project is empty. A registered project has a stored
// policy; the service level's is not a project.
func (q *Queries) registeredProjects(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]ids.ProjectID, error) {
	policies, err := q.store.Policies(ctx, tx, projectFilter(project))
	if err != nil {
		return nil, readFailed("the policies", err)
	}
	var out []ids.ProjectID
	for _, p := range policies {
		if p.Project != "" {
			out = append(out, p.Project)
		}
	}
	return out, nil
}

// TrainBlockers returns the open units of project, or of every project, whose
// segment is on the merge train and that carry an unreleased hold that holds
// the train, in project and then unit order, each with those holds oldest
// first.
func (q *Queries) TrainBlockers(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]flow.TrainBlocker, error) {
	return delegate(ctx, q, tx, checkProject(project), func(tx *gorm.DB) ([]flow.TrainBlocker, error) {
		projects, err := q.registeredProjects(ctx, tx, project)
		if err != nil {
			return nil, err
		}
		var units []ids.ItemID
		for _, p := range projects {
			open, openErr := q.ledger.OpenItems(ctx, tx, p)
			if openErr != nil {
				return nil, readFailed("the open items", openErr)
			}
			for _, it := range open {
				if it.Kind == port.ItemKindUnit {
					units = append(units, it.ID)
				}
			}
		}
		if len(units) == 0 {
			return nil, nil
		}
		values, err := q.ledger.Units(ctx, tx, units)
		if err != nil {
			return nil, readFailed("the units", err)
		}
		marks, err := q.holdMarks(ctx, tx, projects, units)
		if err != nil {
			return nil, err
		}
		var out []flow.TrainBlocker
		for _, u := range values {
			if holds := trainHolds(u, marks); u.OnTrain && len(holds) > 0 {
				out = append(out, flow.TrainBlocker{Unit: u.ID, Project: u.Project, Holds: holds})
			}
		}
		slices.SortFunc(out, func(a, b flow.TrainBlocker) int {
			return cmp.Or(cmp.Compare(a.Project, b.Project), cmp.Compare(a.Unit, b.Unit))
		})
		return out, nil
	})
}

// holdMarks returns the engine's marks of the holds on units, by hold.
func (q *Queries) holdMarks(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID, units []ids.ItemID) (map[string]store.HoldMark, error) {
	stored, err := q.store.HoldMarks(ctx, tx, store.HoldMarkFilter{UnitFilter: store.UnitFilter{Projects: projects, Units: units}})
	if err != nil {
		return nil, readFailed("the hold marks", err)
	}
	marks := make(map[string]store.HoldMark, len(stored))
	for _, m := range stored {
		marks[m.Hold] = m
	}
	return marks, nil
}

// trainHolds returns the unreleased holds of u that hold the train, oldest
// first.
func trainHolds(u port.UnitValues, marks map[string]store.HoldMark) []flow.HoldView {
	holds := slices.Clone(u.Holds)
	slices.SortStableFunc(holds, func(a, b port.Hold) int {
		return cmp.Or(a.PlacedAt.Compare(b.PlacedAt), cmp.Compare(a.ID, b.ID))
	})
	var out []flow.HoldView
	for _, h := range holds {
		m := marks[string(h.ID)]
		reason := flow.HoldReason(h.Reason)
		effect := core.HoldEffectOf(reason, core.HoldMark{Report: m.Report, ReReview: m.ReReview, Loop: core.LoopKind(m.Loop)})
		if h.ReleasedAt != nil || !effect.HoldsTrain {
			continue
		}
		v := flow.HoldView{Reason: reason, At: h.PlacedAt}
		if marked(reason) {
			v.ForReport, v.FromReReview = m.Report != 0, m.ReReview
		}
		if h.Counterpart != "" {
			c := h.Counterpart
			v.Counterpart = &c
		}
		out = append(out, v)
	}
	return out
}

// marked says whether the engine marks holds of reason with the report they
// were placed for or a re-review return.
func marked(reason flow.HoldReason) bool {
	switch reason {
	case flow.HoldAwaitingArchitect, flow.HoldIterationLimit, flow.HoldAwaitingPending:
		return true
	}
	return false
}
