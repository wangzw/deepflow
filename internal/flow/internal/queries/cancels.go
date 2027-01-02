package queries

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// IneffectiveCancels returns the units of project, or of every project, whose
// cancel by the user did not take effect because the unit landed. They are
// read from the final results of the cancel controls, so an entry leaves with
// those results when they are pruned. Each unit has one entry with every such
// control, in the order the results changed, and LandedAt is the time the
// unit's status began when it is landed, the zero time otherwise. An
// architect's cancel is told through its queue and is not listed.
func (q *Queries) IneffectiveCancels(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]flow.IneffectiveCancel, error) {
	return delegate(ctx, q, tx, checkProject(project), func(tx *gorm.DB) ([]flow.IneffectiveCancel, error) {
		results, err := q.store.ControlResults(ctx, tx, store.ControlResultFilter{
			Projects: projectFilter(project), Kinds: []string{string(flow.ControlCancelUnit)}, FinalOnly: true,
		})
		if err != nil {
			return nil, readFailed("the cancel results", err)
		}
		var out []flow.IneffectiveCancel
		index := map[ids.ItemID]int{}
		for _, c := range results {
			unit, landed, decodeErr := cancelledUnit(c)
			if decodeErr != nil {
				return nil, readFailed("a cancel result", decodeErr)
			}
			if !landed {
				continue
			}
			i, seen := index[unit]
			if !seen {
				i = len(out)
				index[unit] = i
				out = append(out, flow.IneffectiveCancel{Unit: unit, Project: c.Project})
			}
			out[i].Controls = append(out[i].Controls, c.ID)
		}
		if len(out) == 0 {
			return nil, nil
		}
		unitIDs := make([]ids.ItemID, len(out))
		for i, e := range out {
			unitIDs[i] = e.Unit
		}
		values, err := q.ledger.Units(ctx, tx, unitIDs)
		if err != nil {
			return nil, readFailed("the units", err)
		}
		for i, u := range values {
			if u.Status == port.StatusLanded {
				out[i].LandedAt = u.StatusSince
			}
		}
		return out, nil
	})
}

// cancelledUnit returns the unit a cancel result is about and whether the
// cancel was not applied because the unit had landed.
func cancelledUnit(c store.ControlResult) (ids.ItemID, bool, error) {
	if c.Outcome != string(flow.OutcomeNotApplied) {
		return "", false, nil
	}
	detail, err := records.DecodeControlDetail(flow.ControlCancelUnit, c.Result)
	if err != nil {
		return "", false, err
	}
	if d, ok := detail.(flow.CancelDetail); !ok || !d.Landed {
		return "", false, nil
	}
	payload, err := flow.DecodeControl(flow.ControlCancelUnit, c.Request)
	if err != nil {
		return "", false, fmt.Errorf("%w: request of control %q: %w", core.ErrInvalid, c.ID, err)
	}
	cancel, ok := payload.(flow.CancelUnit)
	if !ok {
		return "", false, fmt.Errorf("%w: control %q is not a cancel", core.ErrInvalid, c.ID)
	}
	return cancel.Unit, true, nil
}
