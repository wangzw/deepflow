package assembly

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/ledger"
)

// flowPlansBatch is the most units one call of the ledger's Plans is asked
// for.
const flowPlansBatch = 1000

var errFlowMissingTask = errors.New("a demand names a task flow did not return")

// flowWork is flow's items by task: each task's view and the units of each
// task in ascending order of identifier.
type flowWork struct {
	tasks map[ids.ItemID]flow.ItemView
	units map[ids.ItemID][]dashboard.DemandUnitFact
}

func flowWorkOf(items []flow.ItemView) (flowWork, error) {
	w := flowWork{tasks: map[ids.ItemID]flow.ItemView{}, units: map[ids.ItemID][]dashboard.DemandUnitFact{}}
	for _, v := range items {
		switch v.Kind {
		case flow.ItemTask:
			if _, err := flowTaskTexts.of(v.TaskState); err != nil {
				return w, err
			}
			w.tasks[ids.ItemID(v.Object.ID)] = v
		case flow.ItemUnit:
			status, err := flowUnitStatuses.of(v.UnitState)
			if err != nil {
				return w, err
			}
			u := dashboard.DemandUnitFact{ID: ids.ItemID(v.Object.ID), Status: status}
			if status == dashboard.StatusEnded {
				since := v.Since
				u.EndedAt = &since
			}
			w.units[v.Task] = append(w.units[v.Task], u)
		}
	}
	for _, units := range w.units {
		slices.SortFunc(units, func(x, y dashboard.DemandUnitFact) int { return cmp.Compare(x.ID, y.ID) })
	}
	return w, nil
}

// demand returns the fact of a demand with the given tasks, in their order.
func (w flowWork) demand(label dashboard.DemandLabel, state dashboard.DemandState, at *time.Time, tasks []ids.ItemID) (dashboard.DemandFact, error) {
	fact := dashboard.DemandFact{Label: label, State: state, StateAt: at}
	for _, id := range tasks {
		t, ok := w.tasks[id]
		if !ok {
			return fact, failure("flow", "find task of demand", errFlowMissingTask)
		}
		fact.Tasks = append(fact.Tasks, dashboard.DemandTaskFact{ID: id, Ended: t.TaskState == flow.TaskEnded, Units: w.units[id]})
	}
	return fact, nil
}

// lastEnd returns the moment the last of tasks ended, nil while one is open.
func (w flowWork) lastEnd(tasks []ids.ItemID) *time.Time {
	var last time.Time
	for _, id := range tasks {
		t := w.tasks[id]
		if t.TaskState != flow.TaskEnded {
			return nil
		}
		if t.Since.After(last) {
			last = t.Since
		}
	}
	return &last
}

type demandsFlow struct{ flow flow.Queries }

func newDemandsFlow(q flow.Queries) dashboard.DemandsFlow { return demandsFlow{flow: q} }

// Demands returns the requirements of project and the reports it received
// that are demands, of every project when it is empty, with every unit of
// their tasks: requirements first, then reports, each in flow's order. A
// completed report is done when its last task ended; a completed report
// without tasks and a report neither accepted nor completed are no demands.
func (a demandsFlow) Demands(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]dashboard.DemandFact, error) {
	requirements, err := flowRequirements(ctx, tx, a.flow, project)
	if err != nil {
		return nil, err
	}
	reports, err := flowReports(ctx, tx, a.flow, project)
	if err != nil {
		return nil, err
	}
	items, err := a.flow.Items(ctx, tx, flow.ItemQuery{Project: project})
	if err != nil {
		return nil, failure("flow", "read items", err)
	}
	w, err := flowWorkOf(items)
	if err != nil {
		return nil, err
	}
	var out []dashboard.DemandFact
	for _, v := range requirements {
		state, mapErr := flowRequirementStates.of(v.Progress)
		if mapErr != nil {
			return nil, mapErr
		}
		var at *time.Time
		switch state {
		case dashboard.DemandDone:
			at = v.EndedAt
		case dashboard.DemandWithdrawn:
			at = v.WithdrawnAt
		}
		fact, taskErr := w.demand(flowRequirementLabel(v), state, at, v.Tasks)
		if taskErr != nil {
			return nil, taskErr
		}
		out = append(out, fact)
	}
	for _, v := range reports {
		if project != "" && v.Project != project {
			continue
		}
		state, mapErr := flowReportStates.of(v.Progress)
		if mapErr != nil {
			return nil, mapErr
		}
		if state == "" || state == dashboard.DemandDone && len(v.Tasks) == 0 {
			continue
		}
		fact, taskErr := w.demand(flowReportLabel(v), state, nil, v.Tasks)
		if taskErr != nil {
			return nil, taskErr
		}
		if state == dashboard.DemandDone {
			fact.StateAt = w.lastEnd(v.Tasks)
		}
		out = append(out, fact)
	}
	return out, nil
}

type unitsFlow struct {
	flow   flow.Queries
	ledger ledger.Reader
}

func newUnitsFlow(q flow.Queries, r ledger.Reader) dashboard.UnitsFlow {
	return unitsFlow{flow: q, ledger: r}
}

// Units returns the units of q.Project, of every project when it is empty,
// that have not ended or ended at or after q.EndedSince, in ascending order of
// identifier. A unit in implementing is reworked when the ledger holds a
// submission of it.
func (a unitsFlow) Units(ctx context.Context, tx *gorm.DB, q dashboard.UnitsQuery) ([]dashboard.UnitState, error) {
	items, err := a.flow.Items(ctx, tx, flow.ItemQuery{Project: q.Project})
	if err != nil {
		return nil, failure("flow", "read items", err)
	}
	requirements, err := flowRequirements(ctx, tx, a.flow, q.Project)
	if err != nil {
		return nil, err
	}
	reports, err := flowReports(ctx, tx, a.flow, q.Project)
	if err != nil {
		return nil, err
	}
	demands := flowTaskDemands(requirements, reports)
	var out []dashboard.UnitState
	for _, v := range items {
		if v.Kind != flow.ItemUnit {
			continue
		}
		status, mapErr := flowUnitStatuses.of(v.UnitState)
		if mapErr != nil {
			return nil, mapErr
		}
		if status == dashboard.StatusEnded && v.Since.Before(q.EndedSince) {
			continue
		}
		u := dashboard.UnitState{ID: ids.ItemID(v.Object.ID), Project: v.Object.Project, Status: status, Since: v.Since, Behind: v.Behind}
		if label, ok := demands[v.Task]; ok {
			u.Demand = &label
		}
		out = append(out, u)
	}
	slices.SortFunc(out, func(x, y dashboard.UnitState) int { return cmp.Compare(x.ID, y.ID) })
	var implementing []ids.ItemID
	for _, u := range out {
		if u.Status == dashboard.StatusImplementing {
			implementing = append(implementing, u.ID)
		}
	}
	submitted, err := flowSubmitted(ctx, tx, a.ledger, implementing)
	if err != nil {
		return nil, err
	}
	for i := range out {
		out[i].Rework = submitted[out[i].ID]
	}
	return out, nil
}

// flowSubmitted returns the units among units that have a submission whose
// event was not deleted, asking the ledger for at most flowPlansBatch of them
// at a time. Plans fails on an identifier it does not know, so each one it
// names is dropped and the batch asked again.
func flowSubmitted(ctx context.Context, tx *gorm.DB, r ledger.Reader, units []ids.ItemID) (map[ids.ItemID]bool, error) {
	out := map[ids.ItemID]bool{}
	for batch := range slices.Chunk(units, flowPlansBatch) {
		for len(batch) > 0 {
			plans, err := r.Plans(ctx, tx, batch)
			var missing *ledger.NotFoundError
			if errors.As(err, &missing) && missing.Kind == ledger.RecordKindItem {
				if i := slices.Index(batch, ids.ItemID(missing.ID)); i >= 0 {
					batch = slices.Concat(batch[:i], batch[i+1:])
					continue
				}
			}
			if err != nil {
				return nil, failure("ledger", "read plans", err)
			}
			for _, p := range plans {
				out[p.Item] = slices.ContainsFunc(p.Submissions, func(s ledger.Submission) bool { return !s.Deleted })
			}
			break
		}
	}
	return out, nil
}
