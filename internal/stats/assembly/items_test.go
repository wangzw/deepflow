package assembly

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/stats/port"
	"github.com/wangzw/deepflow/internal/stats/tally"
)

type ledgerStub struct {
	ledger.Reader
	callLog
	items   map[ids.ItemID]ledger.Item
	pages   map[string]ledger.ItemPage
	filters []ledger.ItemFilter
	plans   map[ids.ItemID]int
	chunks  [][]ids.ItemID
	err     error
}

func (s *ledgerStub) Items(ctx context.Context, tx *gorm.DB, in []ids.ItemID) ([]ledger.Item, error) {
	s.note(ctx, "Items", tx)
	if s.err != nil {
		return nil, s.err
	}
	var out []ledger.Item
	for _, id := range in {
		it, ok := s.items[id]
		if !ok {
			return nil, &ledger.NotFoundError{}
		}
		out = append(out, it)
	}
	return out, nil
}

func (s *ledgerStub) ListItems(ctx context.Context, tx *gorm.DB, f ledger.ItemFilter) (ledger.ItemPage, error) {
	s.note(ctx, "ListItems", tx)
	s.filters = append(s.filters, f)
	if s.err != nil {
		return ledger.ItemPage{}, s.err
	}
	return s.pages[f.Cursor], nil
}

func (s *ledgerStub) Plans(ctx context.Context, tx *gorm.DB, in []ids.ItemID) ([]ledger.ItemPlans, error) {
	s.note(ctx, "Plans", tx)
	s.chunks = append(s.chunks, slices.Clone(in))
	var out []ledger.ItemPlans
	for _, id := range in {
		out = append(out, ledger.ItemPlans{Item: id, ReviewReturns: s.plans[id]})
	}
	return out, nil
}

func taskItem(id ids.ItemID, o ledger.Origin) ledger.Item {
	return ledger.Item{
		ItemRecord: ledger.ItemRecord{ID: id, Kind: ledger.ItemTask, Project: "p1", Title: "task " + string(id), Task: &ledger.TaskFields{Origin: o}},
		Task:       id,
		Status:     ledger.StatusStarted,
	}
}

func unitItem(id, task ids.ItemID, st ledger.Status, since time.Time) ledger.Item {
	return ledger.Item{
		ItemRecord:  ledger.ItemRecord{ID: id, Kind: ledger.ItemUnit, Project: "p1", Parent: task, Title: "unit " + string(id), Unit: &ledger.UnitFields{}},
		Task:        task,
		Status:      st,
		StatusSince: since,
	}
}

func TestItemsAdapter(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(t)
	tx := &gorm.DB{}
	since := time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC)

	t.Run("item", func(t *testing.T) {
		t.Parallel()
		stub := &ledgerStub{
			items: map[ids.ItemID]ledger.Item{
				"t-req":  taskItem("t-req", ledger.Origin{Requirement: "r1"}),
				"t-rep":  taskItem("t-rep", ledger.Origin{Report: "rp1"}),
				"u-done": unitItem("u-done", "t-req", ledger.StatusLanded, since),
				"u-open": unitItem("u-open", "t-req", ledger.StatusStarted, since),
				"w1":     {ItemRecord: ledger.ItemRecord{ID: "w1", Kind: ledger.ItemWorkItem}, Task: "t-req"},
			},
			plans: map[ids.ItemID]int{"u-done": 3},
		}
		a := newItems(stub)

		got, err := a.Item(ctx, tx, "t-req")
		want := tally.ItemFact{
			ID: "t-req", Kind: tally.ItemTask, Project: "p1", Title: "task t-req", Status: "started",
			Origin: stats.Origin{Kind: stats.OriginRequirement, Requirement: "r1"},
		}
		if err != nil || got != want {
			t.Fatalf("task with requirement = %+v, %v; want %+v", got, err, want)
		}
		got, err = a.Item(ctx, tx, "t-rep")
		if err != nil || got.Origin != (stats.Origin{Kind: stats.OriginReport, Report: "rp1"}) || got.Task != "" {
			t.Fatalf("task with report = %+v, %v", got, err)
		}
		if len(stub.chunks) != 0 {
			t.Errorf("Plans was called for a task: %v", stub.chunks)
		}

		got, err = a.Item(ctx, tx, "u-done")
		want = tally.ItemFact{ID: "u-done", Kind: tally.ItemUnit, Project: "p1", Task: "t-req", Title: "unit u-done", Status: "landed", EndedAt: since, Rejections: 3}
		if err != nil || got != want {
			t.Fatalf("ended unit = %+v, %v; want %+v", got, err, want)
		}
		got, err = a.Item(ctx, tx, "u-open")
		if err != nil || !got.EndedAt.IsZero() || got.Status != "started" || got.Rejections != 0 {
			t.Fatalf("open unit = %+v, %v", got, err)
		}

		for _, id := range []ids.ItemID{"w1", "unknown"} {
			if _, err := a.Item(ctx, tx, id); !errors.Is(err, port.ErrNotFound) {
				t.Errorf("Item(%s): err = %v, want port.ErrNotFound", id, err)
			}
		}
		stub.requireAll(t, tx, "t1")

		boom := errors.New("disk")
		stub.err = boom
		if _, err := a.Item(ctx, tx, "t-req"); !errors.Is(err, boom) || errors.Is(err, port.ErrNotFound) {
			t.Errorf("read failure: err = %v", err)
		}
	})

	t.Run("project items in pages and plan chunks", func(t *testing.T) {
		t.Parallel()
		const units = 450
		first := ledger.ItemPage{Next: "c2", Items: []ledger.Item{taskItem("t1", ledger.Origin{Requirement: "r"})}}
		second := ledger.ItemPage{}
		plans := map[ids.ItemID]int{}
		for i := range units {
			id := ids.ItemID(fmt.Sprintf("u%03d", i))
			plans[id] = i
			page := &first
			if i >= 100 {
				page = &second
			}
			page.Items = append(page.Items, unitItem(id, "t1", ledger.StatusStarted, since))
		}
		stub := &ledgerStub{pages: map[string]ledger.ItemPage{"": first, "c2": second}, plans: plans}
		got, err := newItems(stub).ProjectItems(ctx, tx, "p1")
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != units+1 {
			t.Fatalf("got %d facts, want %d", len(got), units+1)
		}
		for _, f := range got {
			if f.Kind == tally.ItemUnit && f.Rejections != plans[f.ID] {
				t.Fatalf("%s rejections = %d, want %d", f.ID, f.Rejections, plans[f.ID])
			}
		}
		kinds := []ledger.ItemKind{ledger.ItemTask, ledger.ItemUnit}
		if len(stub.filters) != 2 ||
			stub.filters[0].Project != "p1" || !slices.Equal(stub.filters[0].Kinds, kinds) || stub.filters[0].Limit != 1000 || stub.filters[0].Cursor != "" ||
			stub.filters[1].Cursor != "c2" || stub.filters[1].Limit != 1000 {
			t.Errorf("filters = %+v", stub.filters)
		}
		var sizes []int
		covered := map[ids.ItemID]int{}
		for _, c := range stub.chunks {
			sizes = append(sizes, len(c))
			for _, id := range c {
				covered[id]++
			}
		}
		if !slices.Equal(sizes, []int{200, 200, 50}) || len(covered) != units {
			t.Errorf("chunk sizes %v, %d distinct ids", sizes, len(covered))
		}
		for id, n := range covered {
			if n != 1 || id == "t1" {
				t.Errorf("id %s asked %d times", id, n)
			}
		}
		stub.requireAll(t, tx, "t1")
	})

	t.Run("units of a task", func(t *testing.T) {
		t.Parallel()
		stub := &ledgerStub{pages: map[string]ledger.ItemPage{"": {Items: []ledger.Item{unitItem("u1", "t1", ledger.StatusCancelled, since)}}}, plans: map[ids.ItemID]int{"u1": 2}}
		got, err := newItems(stub).UnitsOf(ctx, tx, "t1")
		if err != nil || len(got) != 1 || got[0].Rejections != 2 || got[0].EndedAt != since || got[0].Task != "t1" {
			t.Fatalf("UnitsOf = %+v, %v", got, err)
		}
		f := stub.filters[0]
		if f.Parent != "t1" || !slices.Equal(f.Kinds, []ledger.ItemKind{ledger.ItemUnit}) || f.Limit != 1000 {
			t.Errorf("filter = %+v", f)
		}
		stub.requireAll(t, tx, "t1")

		stub.err = errors.New("disk")
		if _, err := newItems(stub).UnitsOf(ctx, tx, "t1"); !errors.Is(err, stub.err) {
			t.Errorf("err = %v", err)
		}
	})
}
