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

// flowItemsBatch is the most identifiers one read of flow's items is asked
// for.
const flowItemsBatch = 1000

type trainFlow struct{ flow flow.RecordQueries }

func newTrainFlow(r flow.RecordQueries) dashboard.TrainFlow { return trainFlow{flow: r} }

// Blockers returns the holds of each unit that blocks a train, in ascending
// order of unit identifier and in flow's order of holds. A hold carries its
// kind and time only, as flow gives no text; a reason flow names but the
// dashboard does not is HoldOther.
func (a trainFlow) Blockers(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]dashboard.TrainHoldsFact, error) {
	blockers, err := a.flow.TrainBlockers(ctx, tx, project)
	if err != nil {
		return nil, failure("flow", "read train blockers", err)
	}
	var out []dashboard.TrainHoldsFact
	for _, b := range blockers {
		if len(b.Holds) == 0 {
			continue
		}
		fact := dashboard.TrainHoldsFact{Unit: b.Unit}
		for _, h := range b.Holds {
			kind, ok := holdKinds[h.Reason]
			if !ok {
				kind = dashboard.HoldOther
			}
			fact.Holds = append(fact.Holds, dashboard.WorkHoldFact{Kind: kind, Since: h.At, ByUser: h.Reason == flow.HoldUserPause})
		}
		out = append(out, fact)
	}
	slices.SortStableFunc(out, func(a, b dashboard.TrainHoldsFact) int { return cmp.Compare(a.Unit, b.Unit) })
	return out, nil
}

type usageFlow struct{ flow flow.StateQueries }

func newUsageFlow(r flow.StateQueries) dashboard.UsageFlow { return usageFlow{flow: r} }

// Statuses returns the status text of each of items flow knows, asking for
// each identifier once and at most flowItemsBatch at a time.
func (a usageFlow) Statuses(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID]string, error) {
	want := slices.Clone(items)
	slices.Sort(want)
	want = slices.Compact(want)
	out := make(map[ids.ItemID]string, len(want))
	for batch := range slices.Chunk(want, flowItemsBatch) {
		views, err := a.flow.Items(ctx, tx, flow.ItemQuery{Items: batch})
		if err != nil {
			return nil, failure("flow", "read items", err)
		}
		for _, v := range views {
			text, err := flowItemText(v)
			if err != nil {
				return nil, err
			}
			out[ids.ItemID(v.Object.ID)] = text
		}
	}
	return out, nil
}

func flowItemText(v flow.ItemView) (string, error) {
	switch v.Kind {
	case flow.ItemTask:
		return flowTaskTexts.of(v.TaskState)
	case flow.ItemUnit:
		status, err := flowUnitStatuses.of(v.UnitState)
		return string(status), err
	}
	return "", flowUnmapped("item kind")
}
