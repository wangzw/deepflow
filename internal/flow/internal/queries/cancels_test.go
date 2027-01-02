package queries_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/queries"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storefake"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// cancelResult is the final result of the cancel of unit under control id,
// with the outcome and detail the engine gave it.
func cancelResult(t *testing.T, id ids.IdempotencyKey, project ids.ProjectID, unit ids.ItemID, outcome flow.ControlOutcome, detail flow.ControlDetail, updated int) store.ControlResult {
	t.Helper()
	request, err := flow.EncodeControl(flow.CancelUnit{Unit: unit})
	if err != nil {
		t.Fatalf("EncodeControl: %v", err)
	}
	result, err := records.EncodeControlDetail(detail)
	if err != nil {
		t.Fatalf("EncodeControlDetail: %v", err)
	}
	return store.ControlResult{
		ID: id, Project: project, Kind: string(flow.ControlCancelUnit), Request: request, Outcome: string(outcome),
		Result: result, Final: outcome != flow.OutcomePending, CreatedAt: at(updated), UpdatedAt: at(updated),
	}
}

func (r rig) addResults(results ...store.ControlResult) {
	r.t.Helper()
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		for _, c := range results {
			if _, _, err := r.store.AddControlResult(ctx, tx, c); err != nil {
				return err
			}
		}
		return nil
	})
}

// landedUnits scripts the ledger to know units as landed at the given minute,
// and others as started.
func (r rig) landedUnits(landed map[ids.ItemID]int, started ...ids.ItemID) {
	r.t.Helper()
	r.ledger.UnitsFunc = func(_ context.Context, _ *gorm.DB, units []ids.ItemID) ([]port.UnitValues, error) {
		out := make([]port.UnitValues, len(units))
		for i, id := range units {
			out[i] = port.UnitValues{ID: id, Status: port.StatusStarted, StatusSince: at(99)}
			if minute, ok := landed[id]; ok {
				out[i] = port.UnitValues{ID: id, Status: port.StatusLanded, StatusSince: at(minute)}
			}
		}
		return out, nil
	}
}

// TestIneffectiveCancels checks that a cancel refused because the unit landed
// is listed with its control and the landing time, that two of them for one
// unit give one entry, that applied, pending and not-landed refusals and the
// results of other controls are not listed, and that the entry is gone once
// the results are pruned.
func TestIneffectiveCancels(t *testing.T) {
	r := open(t)
	landed := flow.CancelDetail{Landed: true}
	r.addResults(
		cancelResult(t, "c-1", projectA, unitA, flow.OutcomeNotApplied, landed, 1),
		cancelResult(t, "c-applied", projectA, unitB, flow.OutcomeApplied, flow.CancelDetail{}, 2),
		cancelResult(t, "c-pending", projectA, unitC, flow.OutcomePending, nil, 3),
		cancelResult(t, "c-refused", projectA, unitD, flow.OutcomeNotApplied, flow.CancelDetail{}, 4),
		cancelResult(t, "c-2", projectA, unitA, flow.OutcomeNotApplied, landed, 5),
		cancelResult(t, "c-b", projectB, unitE, flow.OutcomeNotApplied, landed, 6),
		store.ControlResult{ID: "c-tell", Project: projectA, Kind: string(flow.ControlTellSession), Outcome: string(flow.OutcomeNotApplied), Final: true, UpdatedAt: at(7), CreatedAt: at(7)},
	)
	r.landedUnits(map[ids.ItemID]int{unitA: 20, unitE: 21})

	got, err := r.q.IneffectiveCancels(r.ctx, nil, projectA)
	if err != nil {
		t.Fatalf("IneffectiveCancels: %v", err)
	}
	want := []flow.IneffectiveCancel{{Unit: unitA, Project: projectA, Controls: []ids.IdempotencyKey{"c-1", "c-2"}, LandedAt: at(20)}}
	if !equalCancels(got, want) {
		t.Errorf("IneffectiveCancels(projectA) = %+v, want %+v", got, want)
	}
	all, err := r.q.IneffectiveCancels(r.ctx, nil, "")
	if err != nil {
		t.Fatalf("IneffectiveCancels of every project: %v", err)
	}
	want = append(want, flow.IneffectiveCancel{Unit: unitE, Project: projectB, Controls: []ids.IdempotencyKey{"c-b"}, LandedAt: at(21)})
	if !equalCancels(all, want) {
		t.Errorf("IneffectiveCancels of every project = %+v, want %+v", all, want)
	}
	if none, noneErr := r.q.IneffectiveCancels(r.ctx, nil, projectC); noneErr != nil || len(none) != 0 {
		t.Errorf("IneffectiveCancels of a project without cancels = %+v, %v, want none", none, noneErr)
	}
	if _, badErr := r.q.IneffectiveCancels(r.ctx, nil, "not-an-id"); !errors.Is(badErr, flow.ErrInvalidRequest) {
		t.Errorf("IneffectiveCancels of a malformed project: %v, want flow.ErrInvalidRequest", badErr)
	}

	// A unit that moved on from landed has no landing time to show.
	r.landedUnits(nil)
	later, err := r.q.IneffectiveCancels(r.ctx, nil, projectA)
	if err != nil || len(later) != 1 || !later[0].LandedAt.IsZero() {
		t.Errorf("IneffectiveCancels with the unit no longer landed = %+v, %v, want the entry without a landing time", later, err)
	}

	// Pruning removes the results, and the entries with them. The newest
	// result of the tenant stays, so a newer one of another project is added.
	r.addResults(cancelResult(t, "c-newest", projectB, unitC, flow.OutcomeApplied, flow.CancelDetail{}, 30))
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		n, err := r.store.PruneControlResults(ctx, tx, projectA, at(10))
		if err == nil && n == 0 {
			t.Error("PruneControlResults deleted nothing")
		}
		return err
	})
	if pruned, err := r.q.IneffectiveCancels(r.ctx, nil, projectA); err != nil || len(pruned) != 0 {
		t.Errorf("IneffectiveCancels after pruning = %+v, %v, want none", pruned, err)
	}
}

func equalCancels(a, b []flow.IneffectiveCancel) bool {
	return slices.EqualFunc(a, b, func(x, y flow.IneffectiveCancel) bool {
		return x.Unit == y.Unit && x.Project == y.Project && slices.Equal(x.Controls, y.Controls) && x.LandedAt.Equal(y.LandedAt)
	})
}

// TestIneffectiveCancelsFailure checks that failures of the store and the
// ledger, and a stored result that cannot be read, come back with their class
// only.
func TestIneffectiveCancelsFailure(t *testing.T) {
	r := open(t)
	r.addResults(cancelResult(t, "c-1", projectA, unitA, flow.OutcomeNotApplied, flow.CancelDetail{Landed: true}, 1))
	r.landedUnits(map[ids.ItemID]int{unitA: 2})
	const marker = "driver: secret-host-marker unreachable"
	boom := errors.New(marker)

	failing := storefake.NewFailing(r.store)
	failing.Fail("ControlResults", boom, 0)
	c := r.config()
	c.Store = failing
	q, err := queries.New(c)
	if err != nil {
		t.Fatalf("queries.New: %v", err)
	}
	if _, err := q.IneffectiveCancels(r.ctx, nil, ""); !errors.Is(err, boom) || containsText(err, marker) {
		t.Errorf("IneffectiveCancels with the store failing: %v, want the cause wrapped and its text not in the message", err)
	}

	r.ledger.UnitsFunc = func(context.Context, *gorm.DB, []ids.ItemID) ([]port.UnitValues, error) { return nil, boom }
	if _, err := r.q.IneffectiveCancels(r.ctx, nil, ""); !errors.Is(err, boom) || containsText(err, marker) {
		t.Errorf("IneffectiveCancels with the ledger failing: %v, want the cause wrapped and its text not in the message", err)
	}

	broken := cancelResult(t, "c-broken", projectA, unitB, flow.OutcomeNotApplied, flow.CancelDetail{Landed: true}, 3)
	broken.Request = []byte(`{"kind":"cancel-unit","payload":{"unit":1}}`)
	r.addResults(broken)
	if _, err := r.q.IneffectiveCancels(r.ctx, nil, ""); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("IneffectiveCancels with an unreadable result: %v, want core.ErrInvalid", err)
	}
	if _, err := r.q.IneffectiveCancels(t.Context(), nil, ""); err == nil {
		t.Error("IneffectiveCancels without a tenant succeeded")
	}
}
