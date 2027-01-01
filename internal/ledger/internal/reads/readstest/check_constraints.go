package readstest

import (
	"context"
	"reflect"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

// ConstraintQueries is the part of reads.Queries that CheckConstraints
// asserts.
type ConstraintQueries interface {
	Constraints(ctx context.Context, tx *gorm.DB, f ledger.ConstraintFilter) ([]ledger.Constraint, error)
	Waiters(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error)
	Holds(ctx context.Context, tx *gorm.DB, f ledger.HoldFilter) ([]ledger.HoldRecord, error)
	HoldsNaming(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ledger.HoldRecord, error)
}

// CheckConstraints asserts the answers of Constraints, Waiters, Holds and
// HoldsNaming over Fixture. ctx carries the tenant and q reads a ledger that
// holds Fixture.
func CheckConstraints(t *testing.T, ctx context.Context, q ConstraintQueries) {
	t.Helper()
	checkConstraintValues(t, ctx, q)
	checkWaiters(t, ctx, q)
	checkHolds(t, ctx, q)
}

type valued struct {
	Waiting, Counterpart ids.ItemID
	Value                ledger.ConstraintValue
}

func valuesOf(list []ledger.Constraint) []valued {
	out := []valued{}
	for _, c := range list {
		out = append(out, valued{c.Key.Waiting, c.Key.Counterpart, c.Value})
	}
	return out
}

func checkConstraintValues(t *testing.T, ctx context.Context, q ConstraintQueries) {
	t.Helper()
	live := []valued{
		{UnitBlocked, UnitLanded, ledger.Met},
		{UnitBlocked, TaskEnded, ledger.Met},
		{UnitBlocked, UnitStartedB, ledger.NotMet},
		{UnitOfEndedTask, UnitCancelled, ledger.NeverMet},
		{UnitStartableB, WorkItemCompleted, ledger.Met},
		{UnitStartableB, UnitLanded, ledger.Met},
	}
	for _, c := range []struct {
		name string
		f    ledger.ConstraintFilter
		want []valued
	}{
		{"every live constraint", ledger.ConstraintFilter{}, live},
		{"open waiting", ledger.ConstraintFilter{OpenWaiting: true}, append(append([]valued{}, live[:3]...), live[4:]...)},
		{"project B", ledger.ConstraintFilter{Project: ProjectB}, live[4:]},
		{"counterpart", ledger.ConstraintFilter{Counterparts: []ids.ItemID{UnitLanded}}, []valued{live[0], live[5]}},
		{"removed", ledger.ConstraintFilter{Waiting: []ids.ItemID{UnitBlocked}, IncludeRemoved: true}, []valued{
			live[0], {UnitBlocked, UnitCancelled, ""}, live[1], live[2],
		}},
		{"unknown waiting", ledger.ConstraintFilter{Waiting: []ids.ItemID{UnknownItem}}, []valued{}},
	} {
		got, err := q.Constraints(ctx, nil, c.f)
		if err != nil {
			t.Errorf("Constraints(%s): %v", c.name, err)
			continue
		}
		if !reflect.DeepEqual(valuesOf(got), c.want) {
			t.Errorf("Constraints(%s) = %v, want %v", c.name, valuesOf(got), c.want)
		}
	}
}

func checkWaiters(t *testing.T, ctx context.Context, q ConstraintQueries) {
	t.Helper()
	got, err := q.Waiters(ctx, nil, []ids.ItemID{UnitReturned, TaskB, UnitStartedB, UnitCancelled, TaskA, UnitReturned})
	if err != nil {
		t.Fatalf("Waiters: %v", err)
	}
	want := map[ids.ItemID][]ids.ItemID{
		UnitReturned: {UnitStartableB}, UnitStartedB: {UnitBlocked}, UnitCancelled: {UnitOfEndedTask},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Waiters = %v, want %v (a work item's waiter counts for its unit, a unit's for not its task, an ended waiter still listed)", got, want)
	}
	if _, err := q.Waiters(ctx, nil, []ids.ItemID{UnitReturned, UnknownItem}); !isNotFound(err, UnknownItem) {
		t.Errorf("Waiters(unknown) error = %v, want *NotFoundError for %s", err, UnknownItem)
	}
	if _, err := q.HoldsNaming(ctx, nil, []ids.ItemID{UnknownItem}); !isNotFound(err, UnknownItem) {
		t.Errorf("HoldsNaming(unknown) error = %v, want *NotFoundError for %s", err, UnknownItem)
	}
}

func holdIDsOf(list []ledger.HoldRecord) []ids.HoldID {
	out := []ids.HoldID{}
	for _, h := range list {
		out = append(out, h.ID)
	}
	return out
}

func checkHolds(t *testing.T, ctx context.Context, q ConstraintQueries) {
	t.Helper()
	for _, c := range []struct {
		name string
		f    ledger.HoldFilter
		want []ids.HoldID
	}{
		{"not released", ledger.HoldFilter{}, []ids.HoldID{HoldOpen, HoldNaming}},
		{"released too", ledger.HoldFilter{IncludeReleased: true}, []ids.HoldID{HoldOpen, HoldNaming, HoldReleased}},
		{"item", ledger.HoldFilter{Items: []ids.ItemID{UnitReturned}, IncludeReleased: true}, []ids.HoldID{HoldReleased}},
		{"project B", ledger.HoldFilter{Project: ProjectB}, []ids.HoldID{HoldNaming}},
	} {
		got, err := q.Holds(ctx, nil, c.f)
		if err != nil || !reflect.DeepEqual(holdIDsOf(got), c.want) {
			t.Errorf("Holds(%s) = %v, %v, want %v", c.name, holdIDsOf(got), err, c.want)
		}
	}
	naming, err := q.HoldsNaming(ctx, nil, []ids.ItemID{UnitReturned, UnitStartedB, TaskA})
	if err != nil || len(naming) != 1 || !reflect.DeepEqual(holdIDsOf(naming[UnitReturned]), []ids.HoldID{HoldNaming}) {
		t.Errorf("HoldsNaming = %v, %v, want only %s naming %s (%s is released)", naming, err, HoldNaming, UnitReturned, HoldReleased)
	}
}
