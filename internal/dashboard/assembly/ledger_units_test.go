package assembly

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
)

func unitItem(id ids.ItemID, status ledger.Status, priority ledger.Priority, since time.Time) ledger.Item {
	it := ledgerItem(id, ledger.ItemUnit, "unit "+string(id))
	it.Unit = &ledger.UnitFields{Priority: priority}
	it.Status, it.StatusSince = status, since
	return it
}

func workItem(id ids.ItemID, parent ids.ItemID, status ledger.Status) ledger.Item {
	it := ledgerItem(id, ledger.ItemWorkItem, "step "+string(id))
	it.Parent, it.Status = parent, status
	return it
}

type unitsFixture struct {
	fake  *ledgertest.Fake
	ended time.Time
	since time.Time
}

func newUnitsFixture() unitsFixture {
	ended := time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)
	since := time.Date(2027, 1, 2, 8, 0, 0, 0, time.UTC)
	constraints := []ledger.Constraint{
		{ConstraintRecord: ledger.ConstraintRecord{Key: ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: "unit-1", Counterpart: "other-1", Until: ledger.UntilApproved, Blocks: ledger.BlocksStart}}, Value: ledger.NotMet},
		{ConstraintRecord: ledger.ConstraintRecord{Key: ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: "unit-1", Counterpart: "other-2"}}, Value: ledger.Met},
		{ConstraintRecord: ledger.ConstraintRecord{Key: ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: "w-1", Counterpart: "wi-1", Until: ledger.UntilCompleted, Blocks: ledger.BlocksPlan}}, Value: ledger.NotMet},
		{ConstraintRecord: ledger.ConstraintRecord{Key: ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: "w-2", Counterpart: "unit-1", Until: ledger.UntilLanded, Blocks: ledger.BlocksBoard}}, Value: ledger.NotMet},
		{ConstraintRecord: ledger.ConstraintRecord{Key: ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: "w-3", Counterpart: "unit-1", Until: ledger.UntilStarted, Blocks: ledger.BlocksStart}}, Value: ledger.Met},
		{ConstraintRecord: ledger.ConstraintRecord{Key: ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: "w-4", Counterpart: "unit-1", Until: ledger.UntilStarted, Blocks: ledger.BlocksStart}}, Value: ledger.NeverMet},
	}
	fake := &ledgertest.Fake{
		ItemsFunc: itemsFunc(
			unitItem("unit-1", ledger.StatusStarted, ledger.PriorityHigh, since),
			unitItem("unit-2", ledger.StatusLanded, ledger.PriorityNormal, ended),
			ledgerItem("task-1", ledger.ItemTask, "task"),
			unitItem("w-1", ledger.StatusRegistered, ledger.PriorityNormal, since),
			unitItem("w-2", ledger.StatusCancelled, ledger.PriorityNormal, ended),
			unitItem("w-3", ledger.StatusStarted, ledger.PriorityNormal, since),
			unitItem("w-4", ledger.StatusStarted, ledger.PriorityNormal, since),
		),
		ListItemsFunc: func(_ context.Context, _ *gorm.DB, f ledger.ItemFilter) (ledger.ItemPage, error) {
			switch {
			case f.Parent == "unit-1" && f.Cursor == "":
				return ledger.ItemPage{Next: "c1", Items: []ledger.Item{workItem("wi-1", "unit-1", ledger.StatusCompleted), workItem("wi-2", "unit-1", ledger.StatusStarted)}}, nil
			case f.Parent == "unit-1":
				return ledger.ItemPage{Items: []ledger.Item{workItem("wi-3", "unit-1", ledger.StatusCancelled)}}, nil
			case f.Parent == "unit-2":
				return ledger.ItemPage{Items: []ledger.Item{workItem("wi-4", "unit-2", ledger.StatusLanded)}}, nil
			}
			return ledger.ItemPage{}, nil
		},
		ConstraintsFunc: func(_ context.Context, _ *gorm.DB, f ledger.ConstraintFilter) ([]ledger.Constraint, error) {
			var out []ledger.Constraint
			for _, c := range constraints {
				if slices.Contains(f.Waiting, c.Key.Waiting) {
					out = append(out, c)
				}
			}
			return out, nil
		},
		WaitersFunc: func(_ context.Context, _ *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
			return map[ids.ItemID][]ids.ItemID{"unit-1": {"w-1", "w-2", "w-3", "w-4"}}, nil
		},
		HoldsFunc: func(_ context.Context, _ *gorm.DB, f ledger.HoldFilter) ([]ledger.HoldRecord, error) {
			return []ledger.HoldRecord{
				{ID: "h-1", Item: "unit-1", Reason: string(flow.HoldHalted), Detail: "halted by **engine**", PlacedAt: since, PlacedBy: ledger.Registrant{Kind: ledger.RegistrantKindEngine}},
				{ID: "h-2", Item: "unit-1", Reason: string(flow.HoldUserPause), Detail: "paused", PlacedAt: ended, PlacedBy: ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "control_hold_item"}},
				{ID: "h-3", Item: "unit-1", Reason: "mystery-reason-77", Detail: "odd", PlacedAt: since, PlacedBy: ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: "run-1"}},
			}, nil
		},
	}
	return unitsFixture{fake: fake, ended: ended, since: since}
}

func TestLedgerUnitRecords(t *testing.T) {
	ctx := ledgerCtx(t)
	f := newUnitsFixture()
	got, err := newUnitsLedger(f.fake).Records(ctx, nil, []ids.ItemID{"unit-1", "task-1", "gone", "unit-2", "unit-1"})
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(got) != 2 || got[0].ID != "unit-1" || got[1].ID != "unit-2" {
		t.Fatalf("Records = %+v, want unit-1 then unit-2 only", got)
	}
	u1 := got[0]
	if u1.Task != "task-1" || u1.Priority != dashboard.PriorityHigh || u1.Ended != nil || u1.EndedAt != nil {
		t.Errorf("unit-1 = %+v", u1)
	}
	if u1.WorkItems != 2 || u1.WorkItemsDone != 1 {
		t.Errorf("unit-1 work items = %d of %d, want 1 of 2: the cancelled one does not count", u1.WorkItemsDone, u1.WorkItems)
	}
	wantDeps := []dashboard.UnitDependencyFact{
		{Kind: dashboard.DependencyKindDependency, On: "other-1", Step: "approved", Limit: dashboard.LimitStart, Met: false},
		{Kind: dashboard.DependencyKindWait, On: "other-2", Met: true},
	}
	if !slices.Equal(u1.Dependencies, wantDeps) {
		t.Errorf("unit-1 dependencies = %+v, want %+v", u1.Dependencies, wantDeps)
	}
	if !slices.Equal(u1.Blocks, []ids.ItemID{"w-1", "w-4"}) {
		t.Errorf("unit-1 blocks = %v, want w-1 (through a work item) and w-4 (never met) only", u1.Blocks)
	}
	wantHolds := []dashboard.WorkHoldFact{
		{Kind: dashboard.HoldHalted, Reason: "halted by **engine**", Since: f.since},
		{Kind: dashboard.HoldUserPause, Reason: "paused", Since: f.ended, ByUser: true},
		{Kind: dashboard.HoldOther, Reason: "odd", Since: f.since},
	}
	if !slices.Equal(u1.Holds, wantHolds) {
		t.Errorf("unit-1 holds = %+v, want %+v", u1.Holds, wantHolds)
	}
	u2 := got[1]
	if u2.Ended == nil || *u2.Ended != dashboard.EndLanded || u2.EndedAt == nil || !u2.EndedAt.Equal(f.ended) {
		t.Errorf("unit-2 ended = %v at %v", u2.Ended, u2.EndedAt)
	}
	if u2.Priority != dashboard.PriorityNormal || u2.WorkItems != 1 || u2.WorkItemsDone != 1 || len(u2.Dependencies) != 0 || len(u2.Blocks) != 0 || len(u2.Holds) != 0 {
		t.Errorf("unit-2 = %+v", u2)
	}

	none := &ledgertest.Fake{}
	if got, err := newUnitsLedger(none).Records(ctx, nil, nil); err != nil || len(got) != 0 || len(none.Calls()) != 0 {
		t.Errorf("Records(nil) = %v, %v with %d calls", got, err, len(none.Calls()))
	}
}

func TestLedgerUnitRecordsFailures(t *testing.T) {
	ctx := ledgerCtx(t)
	raw := errors.New(rawLedgerFailure)
	for _, tc := range []struct {
		name string
		arm  func(*ledgertest.Fake)
		text string
	}{
		{"items", func(f *ledgertest.Fake) {
			f.ItemsFunc = func(context.Context, *gorm.DB, []ids.ItemID) ([]ledger.Item, error) { return nil, raw }
		}, "dashboard: ledger: read items"},
		{"work items", func(f *ledgertest.Fake) {
			f.ListItemsFunc = func(context.Context, *gorm.DB, ledger.ItemFilter) (ledger.ItemPage, error) {
				return ledger.ItemPage{}, raw
			}
		}, "dashboard: ledger: read work items"},
		{"constraints", func(f *ledgertest.Fake) {
			f.ConstraintsFunc = func(context.Context, *gorm.DB, ledger.ConstraintFilter) ([]ledger.Constraint, error) { return nil, raw }
		}, "dashboard: ledger: read constraints"},
		{"waiters", func(f *ledgertest.Fake) {
			f.WaitersFunc = func(context.Context, *gorm.DB, []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) { return nil, raw }
		}, "dashboard: ledger: read waiters"},
		{"holds", func(f *ledgertest.Fake) {
			f.HoldsFunc = func(context.Context, *gorm.DB, ledger.HoldFilter) ([]ledger.HoldRecord, error) { return nil, raw }
		}, "dashboard: ledger: read holds"},
		{"priority", func(f *ledgertest.Fake) {
			f.ItemsFunc = itemsFunc(unitItem("unit-1", ledger.StatusStarted, "bogus-priority-77", time.Time{}))
		}, "dashboard: ledger: map priority"},
		{"constraint kind", func(f *ledgertest.Fake) {
			f.ConstraintsFunc = func(context.Context, *gorm.DB, ledger.ConstraintFilter) ([]ledger.Constraint, error) {
				return []ledger.Constraint{{ConstraintRecord: ledger.ConstraintRecord{Key: ledger.ConstraintKey{Kind: "bogus", Waiting: "unit-1"}}}}, nil
			}
		}, "dashboard: ledger: map constraint kind"},
		{"limit", func(f *ledgertest.Fake) {
			f.ConstraintsFunc = func(context.Context, *gorm.DB, ledger.ConstraintFilter) ([]ledger.Constraint, error) {
				return []ledger.Constraint{{ConstraintRecord: ledger.ConstraintRecord{Key: ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: "unit-1", Blocks: "bogus"}}}}, nil
			}
		}, "dashboard: ledger: map dependency limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newUnitsFixture()
			tc.arm(f.fake)
			_, err := newUnitsLedger(f.fake).Records(ctx, nil, []ids.ItemID{"unit-1"})
			wantFailure(t, err, tc.text)
		})
	}
}

func TestLedgerEnumsMapped(t *testing.T) {
	for _, v := range ledger.ItemKind("").Values() {
		_, ok := itemKinds[v]
		if ok == (v == ledger.ItemWorkItem) {
			t.Errorf("item kind %q: mapped = %v", v, ok)
		}
	}
	for _, v := range ledger.Priority("").Values() {
		if _, ok := priorities[v]; !ok {
			t.Errorf("priority %q unmapped", v)
		}
	}
	for _, v := range ledger.Status("").Values() {
		if _, ok := endKinds[v]; ok != v.Ended() {
			t.Errorf("status %q: end kind mapped = %v, ended = %v", v, ok, v.Ended())
		}
	}
	for _, v := range ledger.ConstraintKind("").Values() {
		if _, ok := dependencyKinds[v]; !ok {
			t.Errorf("constraint kind %q unmapped", v)
		}
	}
	for _, v := range ledger.Blocks("").Values() {
		if _, ok := limits[v]; !ok {
			t.Errorf("blocks %q unmapped", v)
		}
	}
	for _, v := range []ledger.EventKind{ledger.EventCompleted, ledger.EventCancelled} {
		if _, ok := eventEndKinds[v]; !ok {
			t.Errorf("event kind %q unmapped", v)
		}
	}
	want := map[flow.HoldReason]dashboard.HoldKind{
		flow.HoldHalted: dashboard.HoldHalted, flow.HoldAwaitingReReview: dashboard.HoldReReview,
		flow.HoldUserPause: dashboard.HoldUserPause, flow.HoldDefinitionConflict: dashboard.HoldConflict,
		flow.HoldAwaitingArchitect: dashboard.HoldArchitect, flow.HoldIterationLimit: dashboard.HoldIterationLimit,
		flow.HoldAwaitingPending: dashboard.HoldPending,
	}
	for reason, kind := range want {
		if got := holdKinds[reason]; got != kind {
			t.Errorf("hold reason %q = %q, want %q", reason, got, kind)
		}
	}
	if len(holdKinds) != len(want) {
		t.Errorf("holdKinds has %d entries, want %d", len(holdKinds), len(want))
	}
}
