package assembly

import (
	"cmp"
	"context"
	"slices"
	"strconv"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/flow"
)

// flowControlWindow is the most control records one read of the recent block
// goes back over.
const flowControlWindow = 1000

type recentFlow struct{ flow flow.Service }

// newRecentFlow returns the port of flow's recent events: requirements done or
// withdrawn, and controls whose later result was not applied.
func newRecentFlow(f flow.Service) dashboard.RecentFlowPort { return recentFlow{flow: f} }

func (r recentFlow) RecentFlow(ctx context.Context, tx *gorm.DB, project ids.ProjectID, limit int) ([]dashboard.FlowEventFact, error) {
	if limit < 1 {
		return nil, nil
	}
	events, err := r.demandEvents(ctx, tx, project)
	if err != nil {
		return nil, err
	}
	controls, err := r.controlEvents(ctx, tx, project, limit)
	if err != nil {
		return nil, err
	}
	events = append(events, controls...)
	slices.SortFunc(events, func(a, b dashboard.FlowEventFact) int {
		return cmp.Or(b.At.Compare(a.At), cmp.Compare(b.ID, a.ID))
	})
	return events[:min(limit, len(events))], nil
}

func (r recentFlow) demandEvents(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]dashboard.FlowEventFact, error) {
	requirements, err := flowRequirements(ctx, tx, r.flow, project)
	if err != nil {
		return nil, err
	}
	var out []dashboard.FlowEventFact
	for _, v := range requirements {
		state, err := flowRequirementStates.of(v.Progress)
		if err != nil {
			return nil, err
		}
		at := v.EndedAt
		if state == dashboard.DemandWithdrawn {
			at = v.WithdrawnAt
		}
		if at == nil || state == dashboard.DemandOpen {
			continue
		}
		label := flowRequirementLabel(v)
		out = append(out, dashboard.FlowEventFact{
			ID: "requirement:" + string(v.ID) + ":" + string(state), Kind: dashboard.RecentDemandDone,
			At: *at, Project: v.Project, Demand: &label, Outcome: string(state),
		})
	}
	return out, nil
}

// controlEvents reads the control-record stream back from its tail in windows
// that double until limit controls are found, the start of the stream is
// reached or flowControlWindow records have been asked for, and gives the
// newest later not-applied result of each control.
func (r recentFlow) controlEvents(ctx context.Context, tx *gorm.DB, project ids.ProjectID, limit int) ([]dashboard.FlowEventFact, error) {
	tail, err := r.flow.ControlTail(ctx, tx)
	if err != nil {
		return nil, failure("flow", "read control tail", err)
	}
	if tail == 0 || limit < 1 {
		return nil, nil
	}
	var out []dashboard.FlowEventFact
	seen := make(map[ids.IdempotencyKey]bool)
	width := min(uint64(limit), flowControlWindow)
	upper := tail
	for {
		after := tail - min(tail, width)
		page, err := r.flow.ControlRecords(ctx, tx, after, int(min(upper-after, flowControlWindow)))
		if err != nil {
			return nil, failure("flow", "read control records", err)
		}
		for _, rec := range slices.Backward(page.Records) {
			if rec.Kind != flow.ControlRecordResulted || rec.Outcome != flow.OutcomeNotApplied || seen[rec.ID] {
				continue
			}
			if project != "" && rec.Project != project {
				continue
			}
			seen[rec.ID] = true
			out = append(out, dashboard.FlowEventFact{
				ID: "control:" + strconv.FormatUint(rec.Pos, 10), Kind: dashboard.RecentControlNotApplied,
				At: rec.At, Project: rec.Project, Outcome: rec.Control.String(), Detail: rec.Reason,
			})
		}
		if len(out) >= limit || after == 0 || width >= flowControlWindow {
			return out, nil
		}
		upper = after
		width = min(2*width, flowControlWindow)
	}
}
