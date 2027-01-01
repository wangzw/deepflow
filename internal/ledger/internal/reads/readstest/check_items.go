package readstest

import (
	"context"
	"slices"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

// ItemQueries is the part of reads.Queries that CheckItems asserts.
type ItemQueries interface {
	Items(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]ledger.Item, error)
	ListItems(ctx context.Context, tx *gorm.DB, f ledger.ItemFilter) (ledger.ItemPage, error)
}

// CheckItems asserts the answers of Items and ListItems over Fixture. ctx
// carries the tenant and q reads a ledger that holds Fixture.
func CheckItems(t *testing.T, ctx context.Context, q ItemQueries) {
	t.Helper()
	statuses := map[ids.ItemID]ledger.Status{
		TaskA: ledger.StatusRegistered, UnitReturned: ledger.StatusStarted,
		WorkItemCompleted: ledger.StatusCompleted, WorkItemStarted: ledger.StatusStarted,
		UnitLanded: ledger.StatusLanded, UnitCancelled: ledger.StatusCancelled,
		UnitBlocked: ledger.StatusRegistered, TaskEnded: ledger.StatusCompleted,
		UnitOfEndedTask: ledger.StatusLanded, TaskB: ledger.StatusRegistered,
		UnitStartedB: ledger.StatusStarted, UnitStartableB: ledger.StatusRegistered,
		UnitApprovedReturned: ledger.StatusStarted, UnitReworkedApproved: ledger.StatusStarted,
	}
	all := slices.Sorted(func(yield func(ids.ItemID) bool) {
		for id := range statuses {
			if !yield(id) {
				return
			}
		}
	})

	items, err := q.Items(ctx, nil, all)
	if err != nil {
		t.Fatalf("Items: %v", err)
	}
	for i, it := range items {
		if it.ID != all[i] || it.Status != statuses[it.ID] {
			t.Errorf("Items[%d] = %s %s, want %s %s", i, it.ID, it.Status, all[i], statuses[all[i]])
		}
	}
	tasks := map[ids.ItemID]ids.ItemID{
		WorkItemCompleted: TaskA, UnitReturned: TaskA, TaskA: TaskA, UnitOfEndedTask: TaskEnded, UnitStartedB: TaskB,
	}
	for _, it := range items {
		if want, ok := tasks[it.ID]; ok && it.Task != want {
			t.Errorf("Items: task of %s = %s, want %s", it.ID, it.Task, want)
		}
	}
	for _, it := range items {
		if it.ID == UnitLanded && it.Issue != nil {
			t.Errorf("Items: %s has issue %+v, want none (its issue-linked event was deleted)", it.ID, *it.Issue)
		}
		if it.ID == UnitStartableB && it.Issue == nil {
			t.Errorf("Items: %s has no issue, want one", it.ID)
		}
	}

	ended := true
	cases := []struct {
		name string
		f    ledger.ItemFilter
		want []ids.ItemID
	}{
		{"everything", ledger.ItemFilter{}, all},
		{
			"project B",
			ledger.ItemFilter{Project: ProjectB},
			[]ids.ItemID{TaskB, UnitStartedB, UnitStartableB, UnitApprovedReturned, UnitReworkedApproved},
		},
		{"tasks", ledger.ItemFilter{Kinds: []ledger.ItemKind{ledger.ItemTask}}, []ids.ItemID{TaskA, TaskEnded, TaskB}},
		{
			"units of task A",
			ledger.ItemFilter{Parent: TaskA},
			[]ids.ItemID{UnitReturned, UnitLanded, UnitCancelled, UnitBlocked},
		},
		{"requirement B", ledger.ItemFilter{Requirement: RequirementB}, []ids.ItemID{TaskB}},
		{"report A", ledger.ItemFilter{Report: ReportA}, []ids.ItemID{TaskEnded}},
		{
			"ended",
			ledger.ItemFilter{Ended: &ended},
			[]ids.ItemID{WorkItemCompleted, UnitLanded, UnitCancelled, TaskEnded, UnitOfEndedTask},
		},
		{
			"landed or cancelled",
			ledger.ItemFilter{Statuses: []ledger.Status{ledger.StatusLanded, ledger.StatusCancelled}},
			[]ids.ItemID{UnitLanded, UnitCancelled, UnitOfEndedTask},
		},
		{"unknown parent", ledger.ItemFilter{Parent: UnknownItem}, nil},
	}
	for _, c := range cases {
		c.f.Limit = 1000
		page, err := q.ListItems(ctx, nil, c.f)
		if err != nil {
			t.Errorf("ListItems(%s): %v", c.name, err)
			continue
		}
		got := make([]ids.ItemID, len(page.Items))
		for i, it := range page.Items {
			got[i] = it.ID
		}
		if !slices.Equal(got, c.want) || page.Total != len(c.want) || page.Next != "" {
			t.Errorf("ListItems(%s) = %v total %d next %q, want %v total %d", c.name, got, page.Total, page.Next, c.want, len(c.want))
		}
	}
}

// UnknownItem is the identifier of no item of Fixture.
const UnknownItem ids.ItemID = "00000000-0000-7000-8000-04ffffffffff"
