package assembly

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
)

var readAt = time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)

func tenantCtx(t *testing.T) context.Context {
	return tenanttest.Enter(t, context.Background(), "tenant-a")
}

// readCase is one read through the adapter over a scripted fake. run tries it
// with a nil tx and with the caller's tx, and checks the result and that the
// ledger got exactly calls, each with the tx the caller passed.
type readCase[R any] struct {
	script func(f *ledgertest.Fake)
	read   func(ctx context.Context, l port.Ledger, tx *gorm.DB) (R, error)
	want   R
	calls  []ledgertest.Call
}

func (c readCase[R]) run(t *testing.T) {
	t.Helper()
	for _, tc := range []struct {
		name string
		tx   *gorm.DB
	}{{"nil tx", nil}, {"caller tx", &gorm.DB{}}} {
		f := &ledgertest.Fake{}
		c.script(f)
		got, err := c.read(tenantCtx(t), NewLedger(nil, f), tc.tx)
		if err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: got %+v, want %+v", tc.name, got, c.want)
		}
		want := make([]ledgertest.Call, len(c.calls))
		for i, call := range c.calls {
			call.Tx = tc.tx
			want[i] = call
		}
		if calls := f.Calls(); !sameCalls(calls, want) {
			t.Errorf("%s: ledger calls %+v, want %+v", tc.name, calls, want)
		}
	}
}

// sameCalls compares ledger calls, each transaction by identity.
func sameCalls(got, want []ledgertest.Call) bool {
	return slices.EqualFunc(got, want, func(g, w ledgertest.Call) bool {
		return g.Method == w.Method && g.Tx == w.Tx && reflect.DeepEqual(g.Args, w.Args)
	})
}

func ledgerItem(id ids.ItemID, kind ledger.ItemKind, project ids.ProjectID, parent, task ids.ItemID, status ledger.Status) ledger.Item {
	return ledger.Item{
		ItemRecord: ledger.ItemRecord{ID: id, Kind: kind, Project: project, Parent: parent, Title: "title of " + string(id), CreatedAt: readAt},
		Task:       task, Status: status, StatusSince: readAt.Add(time.Hour),
	}
}

func holdBy(id ids.HoldID, item, counterpart ids.ItemID) ledger.HoldRecord {
	return ledger.HoldRecord{ID: id, Item: item, Reason: "waits", Counterpart: counterpart, PlacedAt: readAt}
}

type decisionSubject struct {
	project ids.ProjectID
	item    ids.ItemID
}

func TestLedgerReadsMapFields(t *testing.T) {
	no := false
	unit := ledgerItem("unit-1", ledger.ItemUnit, "proj-a", "task-1", "task-1", ledger.StatusStarted)
	unit.Unit = &ledger.UnitFields{Priority: ledger.PriorityHigh, Urgent: true}
	work := ledgerItem("work-1", ledger.ItemWorkItem, "proj-a", "unit-1", "task-1", ledger.StatusCompleted)
	task := ledgerItem("task-1", ledger.ItemTask, "proj-a", "", "task-1", ledger.StatusRegistered)
	task.ItemRecord.Task = &ledger.TaskFields{Origin: ledger.Origin{Requirement: "req-1"}}
	ended := ledgerItem("task-2", ledger.ItemTask, "proj-b", "", "task-2", ledger.StatusCancelled)
	unitInfo := port.ItemInfo{ID: "unit-1", Kind: port.ItemKindUnit, Project: "proj-a", Parent: "task-1", Task: "task-1", Unit: "unit-1", Status: port.StatusStarted}
	workInfo := port.ItemInfo{ID: "work-1", Kind: port.ItemKindWorkItem, Project: "proj-a", Parent: "unit-1", Task: "task-1", Unit: "unit-1", Status: port.StatusCompleted}
	taskInfo := port.ItemInfo{ID: "task-1", Kind: port.ItemKindTask, Project: "proj-a", Task: "task-1", Status: port.StatusRegistered}
	endedInfo := port.ItemInfo{ID: "task-2", Kind: port.ItemKindTask, Project: "proj-b", Task: "task-2", Status: port.StatusCancelled}

	t.Run("Items", func(t *testing.T) {
		asked := []ids.ItemID{"unit-1", "work-1", "task-1"}
		readCase[[]port.ItemInfo]{
			script: func(f *ledgertest.Fake) {
				f.ItemsFunc = func(context.Context, *gorm.DB, []ids.ItemID) ([]ledger.Item, error) {
					return []ledger.Item{unit, work, task}, nil
				}
			},
			read: func(ctx context.Context, l port.Ledger, tx *gorm.DB) ([]port.ItemInfo, error) {
				return l.Items(ctx, tx, asked)
			},
			want:  []port.ItemInfo{unitInfo, workInfo, taskInfo},
			calls: []ledgertest.Call{{Method: "Items", Args: []any{asked}}},
		}.run(t)
	})

	t.Run("OpenItems", func(t *testing.T) {
		first := ledger.ItemFilter{Project: "proj-a", Kinds: []ledger.ItemKind{ledger.ItemTask, ledger.ItemUnit}, Ended: &no, Limit: 1000}
		second := first
		second.Cursor = "next-1"
		pages := map[string]ledger.ItemPage{
			"":       {Items: []ledger.Item{task}, Total: 2, Next: "next-1"},
			"next-1": {Items: []ledger.Item{unit}, Total: 2},
		}
		readCase[[]port.ItemInfo]{
			script: func(f *ledgertest.Fake) {
				f.ListItemsFunc = func(_ context.Context, _ *gorm.DB, in ledger.ItemFilter) (ledger.ItemPage, error) {
					return pages[in.Cursor], nil
				}
			},
			read: func(ctx context.Context, l port.Ledger, tx *gorm.DB) ([]port.ItemInfo, error) {
				return l.OpenItems(ctx, tx, "proj-a")
			},
			want:  []port.ItemInfo{taskInfo, unitInfo},
			calls: []ledgertest.Call{{Method: "ListItems", Args: []any{first}}, {Method: "ListItems", Args: []any{second}}},
		}.run(t)
	})

	t.Run("Waiters", func(t *testing.T) {
		asked := []ids.ItemID{"unit-1", "task-1", "unit-9"}
		waiters := map[ids.ItemID][]ids.ItemID{"unit-1": {"unit-2", "unit-3"}, "task-1": {"unit-4"}}
		readCase[map[ids.ItemID][]ids.ItemID]{
			script: func(f *ledgertest.Fake) {
				f.WaitersFunc = func(context.Context, *gorm.DB, []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
					return map[ids.ItemID][]ids.ItemID{"unit-1": {"unit-2", "unit-3"}, "task-1": {"unit-4"}}, nil
				}
			},
			read: func(ctx context.Context, l port.Ledger, tx *gorm.DB) (map[ids.ItemID][]ids.ItemID, error) {
				return l.Waiters(ctx, tx, asked)
			},
			want:  waiters,
			calls: []ledgertest.Call{{Method: "Waiters", Args: []any{asked}}},
		}.run(t)
	})

	t.Run("HoldsNaming", func(t *testing.T) {
		asked := []ids.ItemID{"unit-1", "task-1", "unit-9"}
		readCase[map[ids.ItemID][]ids.ItemID]{
			script: func(f *ledgertest.Fake) {
				f.HoldsNamingFunc = func(context.Context, *gorm.DB, []ids.ItemID) (map[ids.ItemID][]ledger.HoldRecord, error) {
					return map[ids.ItemID][]ledger.HoldRecord{
						"unit-1": {holdBy("h1", "unit-c", "unit-1"), holdBy("h2", "unit-a", "unit-1"), holdBy("h3", "unit-c", "unit-1")},
						"task-1": {holdBy("h4", "task-2", "task-1")},
					}, nil
				}
			},
			read: func(ctx context.Context, l port.Ledger, tx *gorm.DB) (map[ids.ItemID][]ids.ItemID, error) {
				return l.HoldsNaming(ctx, tx, asked)
			},
			want:  map[ids.ItemID][]ids.ItemID{"unit-1": {"unit-a", "unit-c"}, "task-1": {"task-2"}},
			calls: []ledgertest.Call{{Method: "HoldsNaming", Args: []any{asked}}},
		}.run(t)
	})

	t.Run("ProjectPendings", func(t *testing.T) {
		first := ledger.PendingFilter{Project: "proj-a", Limit: 1000}
		second := first
		second.Cursor = "next-1"
		answeredAt := readAt.Add(time.Hour)
		pages := map[string]ledger.PendingPage{
			"": {Pendings: []ledger.PendingRecord{
				{
					ID: "pend-1", Subject: ledger.PendingSubject{Project: "proj-a", TargetBranch: "main"}, Kind: ledger.PendingKindDecision,
					Raiser: "run-1", Stops: ledger.PendingStopsItem, Question: "which branch", RaisedAt: readAt,
				},
				{
					ID: "pend-2", Subject: ledger.PendingSubject{Project: "proj-a", Item: "unit-1"}, Kind: ledger.PendingKindBlocker,
					Stops: ledger.PendingStopsAction, RaisedAt: readAt,
				},
				{
					ID: "pend-6", Subject: ledger.PendingSubject{Project: "proj-a", Credential: "deploy-key"}, Kind: ledger.PendingKindBlocker,
					Stops: ledger.PendingStopsAction, RaisedAt: readAt,
					Answer: &ledger.PendingAnswer{At: answeredAt, Text: "placed", By: ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "ctl-1"}},
				},
			}, Next: "next-1"},
			"next-1": {Pendings: []ledger.PendingRecord{
				{
					ID: "pend-3", Subject: ledger.PendingSubject{Project: "proj-a", Report: "rep-1"}, Kind: ledger.PendingKindBlocker,
					Stops: ledger.PendingStopsAction, RaisedAt: readAt.Add(time.Minute),
				},
				{
					ID: "pend-7", Subject: ledger.PendingSubject{Project: "proj-a"}, Kind: ledger.PendingKindDecision,
					Stops: ledger.PendingStopsItem, RaisedAt: readAt, Withdrawn: &ledger.Removal{At: answeredAt, Reason: "moot"},
				},
			}},
		}
		readCase[[]port.PendingValue]{
			script: func(f *ledgertest.Fake) {
				f.PendingsFunc = func(_ context.Context, _ *gorm.DB, in ledger.PendingFilter) (ledger.PendingPage, error) {
					return pages[in.Cursor], nil
				}
			},
			read: func(ctx context.Context, l port.Ledger, tx *gorm.DB) ([]port.PendingValue, error) {
				return l.ProjectPendings(ctx, tx, "proj-a")
			},
			want: []port.PendingValue{
				{
					ID: "pend-1", Subject: port.PendingSubject{Project: "proj-a", TargetBranch: "main"}, Kind: port.PendingKindDecision,
					Raiser: "run-1", Stops: port.PendingStopsItem, RaisedAt: readAt,
				},
				{
					ID: "pend-6", Subject: port.PendingSubject{Project: "proj-a", Credential: "deploy-key"}, Kind: port.PendingKindBlocker,
					Stops: port.PendingStopsAction, RaisedAt: readAt, Answered: true, AnsweredAt: &answeredAt, Answer: "placed",
				},
				{
					ID: "pend-3", Subject: port.PendingSubject{Project: "proj-a", Report: "rep-1"}, Kind: port.PendingKindBlocker,
					Stops: port.PendingStopsAction, RaisedAt: readAt.Add(time.Minute),
				},
				{
					ID: "pend-7", Subject: port.PendingSubject{Project: "proj-a"}, Kind: port.PendingKindDecision,
					Stops: port.PendingStopsItem, RaisedAt: readAt, Withdrawn: true,
				},
			},
			calls: []ledgertest.Call{{Method: "Pendings", Args: []any{first}}, {Method: "Pendings", Args: []any{second}}},
		}.run(t)
	})

	t.Run("Pending", func(t *testing.T) {
		answeredAt := readAt.Add(time.Hour)
		answered := ledger.PendingRecord{
			ID: "pend-4", Subject: ledger.PendingSubject{Project: "proj-b", Item: "unit-7"}, Kind: ledger.PendingKindDecision,
			Stops: ledger.PendingStopsAction, RaisedAt: readAt,
			Answer: &ledger.PendingAnswer{At: answeredAt, Text: "go ahead", By: ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "ctl-1"}},
		}
		withdrawn := ledger.PendingRecord{
			ID: "pend-5", Subject: ledger.PendingSubject{Project: "proj-a"}, Kind: ledger.PendingKindBlocker, Raiser: "run-3",
			Stops: ledger.PendingStopsItem, RaisedAt: readAt, Withdrawn: &ledger.Removal{At: answeredAt, Reason: "moot"},
		}
		for _, c := range []struct {
			record ledger.PendingRecord
			want   port.PendingValue
		}{
			{answered, port.PendingValue{
				ID: "pend-4", Subject: port.PendingSubject{Project: "proj-b", Item: "unit-7"}, Kind: port.PendingKindDecision,
				Stops: port.PendingStopsAction, RaisedAt: readAt, Answered: true, AnsweredAt: &answeredAt, Answer: "go ahead",
			}},
			{withdrawn, port.PendingValue{
				ID: "pend-5", Subject: port.PendingSubject{Project: "proj-a"}, Kind: port.PendingKindBlocker, Raiser: "run-3",
				Stops: port.PendingStopsItem, RaisedAt: readAt, Withdrawn: true,
			}},
		} {
			readCase[port.PendingValue]{
				script: func(f *ledgertest.Fake) {
					f.PendingsFunc = func(context.Context, *gorm.DB, ledger.PendingFilter) (ledger.PendingPage, error) {
						return ledger.PendingPage{Pendings: []ledger.PendingRecord{c.record}, Total: 1}, nil
					}
				},
				read: func(ctx context.Context, l port.Ledger, tx *gorm.DB) (port.PendingValue, error) {
					return l.Pending(ctx, tx, c.record.ID)
				},
				want:  c.want,
				calls: []ledgertest.Call{{Method: "Pendings", Args: []any{ledger.PendingFilter{IDs: []ids.PendingID{c.record.ID}, Limit: 1}}}},
			}.run(t)
		}
	})

	t.Run("EventItem", func(t *testing.T) {
		event := ledger.EventRecord{
			ID: "ev-1", Item: "work-1", Seq: 3, Kind: ledger.EventCompleted, Payload: ledger.Completed{}, At: readAt,
			Deleted: &ledger.Deletion{At: readAt.Add(time.Hour), Reason: "recorded by mistake"},
		}
		readCase[port.ItemInfo]{
			script: func(f *ledgertest.Fake) {
				f.EventFunc = func(context.Context, *gorm.DB, ids.EventID) (ledger.EventRecord, error) { return event, nil }
				f.ItemsFunc = func(context.Context, *gorm.DB, []ids.ItemID) ([]ledger.Item, error) { return []ledger.Item{work}, nil }
			},
			read: func(ctx context.Context, l port.Ledger, tx *gorm.DB) (port.ItemInfo, error) {
				return l.EventItem(ctx, tx, "ev-1")
			},
			want: workInfo,
			calls: []ledgertest.Call{
				{Method: "Event", Args: []any{ids.EventID("ev-1")}},
				{Method: "Items", Args: []any{[]ids.ItemID{"work-1"}}},
			},
		}.run(t)
	})

	t.Run("DecisionSubject", func(t *testing.T) {
		for _, d := range []ledger.DecisionRecord{
			{ID: "dec-1", Project: "proj-a", Item: "unit-1", Source: ledger.DecisionSourceSession, Question: "q", RegisteredAt: readAt},
			{ID: "dec-2", Project: "proj-b", Source: ledger.DecisionSourceUser, RegisteredAt: readAt},
		} {
			readCase[decisionSubject]{
				script: func(f *ledgertest.Fake) {
					f.DecisionsFunc = func(context.Context, *gorm.DB, ledger.DecisionFilter) (ledger.DecisionPage, error) {
						return ledger.DecisionPage{Decisions: []ledger.DecisionRecord{d}, Total: 1}, nil
					}
				},
				read: func(ctx context.Context, l port.Ledger, tx *gorm.DB) (decisionSubject, error) {
					project, item, err := l.DecisionSubject(ctx, tx, d.ID)
					return decisionSubject{project, item}, err
				},
				want:  decisionSubject{d.Project, d.Item},
				calls: []ledgertest.Call{{Method: "Decisions", Args: []any{ledger.DecisionFilter{IDs: []ids.DecisionID{d.ID}, Limit: 1}}}},
			}.run(t)
		}
	})

	t.Run("Decisions", func(t *testing.T) {
		type pageKey struct {
			item   ids.ItemID
			cursor string
		}
		corrected := "sqlite"
		pages := map[pageKey]ledger.DecisionPage{
			{"unit-1", ""}: {Next: "next-1", Decisions: []ledger.DecisionRecord{{
				ID: "dec-1", Project: "proj-a", Item: "unit-1", Source: ledger.DecisionSourceSession, Question: "which store",
				Options: []string{"sqlite", "postgres"}, Choice: "sqlite", Rationale: "one file", Undo: "migrate",
				Basis: &ledger.Basis{Grant: "grant-1"}, RegisteredAt: readAt,
				Corrections: []ledger.CorrectionRecord{{At: readAt.Add(time.Hour), Reason: "typo", Decision: &ledger.DecisionFix{Choice: &corrected}}},
			}}},
			{"unit-1", "next-1"}: {Decisions: []ledger.DecisionRecord{{
				ID: "dec-2", Project: "proj-a", Item: "unit-1", Source: ledger.DecisionSourceUser, Question: "adopt r-2",
				Choice: "reject", Basis: &ledger.Basis{Pending: "pend-1"}, RejectedIssues: []string{"r-2"}, RegisteredAt: readAt.Add(time.Minute),
			}}},
			{"task-1", ""}: {Decisions: []ledger.DecisionRecord{{
				ID: "dec-3", Project: "proj-a", Item: "task-1", Source: ledger.DecisionSourceUser, Question: "split", Choice: "no",
				RegisteredAt: readAt.Add(2 * time.Minute),
			}}},
		}
		first, second := ledger.DecisionFilter{Item: "unit-1", Limit: 1000}, ledger.DecisionFilter{Item: "unit-1", Cursor: "next-1", Limit: 1000}
		readCase[[]port.DecisionValue]{
			script: func(f *ledgertest.Fake) {
				f.DecisionsFunc = func(_ context.Context, _ *gorm.DB, in ledger.DecisionFilter) (ledger.DecisionPage, error) {
					return pages[pageKey{in.Item, in.Cursor}], nil
				}
			},
			read: func(ctx context.Context, l port.Ledger, tx *gorm.DB) ([]port.DecisionValue, error) {
				return l.Decisions(ctx, tx, []ids.ItemID{"unit-1", "", "task-1", "unit-1", "unit-9"})
			},
			want: []port.DecisionValue{
				{
					ID: "dec-1", Project: "proj-a", Item: "unit-1", Source: port.DecisionSourceSession, Question: "which store",
					Options: []string{"sqlite", "postgres"}, Choice: "sqlite", Rationale: "one file", Undo: "migrate",
					Basis: &port.Basis{Grant: "grant-1"}, At: readAt,
				},
				{
					ID: "dec-2", Project: "proj-a", Item: "unit-1", Source: port.DecisionSourceUser, Question: "adopt r-2",
					Choice: "reject", Basis: &port.Basis{Pending: "pend-1"}, RejectedIssues: []string{"r-2"}, At: readAt.Add(time.Minute),
				},
				{
					ID: "dec-3", Project: "proj-a", Item: "task-1", Source: port.DecisionSourceUser, Question: "split", Choice: "no",
					At: readAt.Add(2 * time.Minute),
				},
			},
			calls: []ledgertest.Call{
				{Method: "Decisions", Args: []any{first}},
				{Method: "Decisions", Args: []any{second}},
				{Method: "Decisions", Args: []any{ledger.DecisionFilter{Item: "task-1", Limit: 1000}}},
				{Method: "Decisions", Args: []any{ledger.DecisionFilter{Item: "unit-9", Limit: 1000}}},
			},
		}.run(t)

		f := &ledgertest.Fake{}
		got, err := NewLedger(nil, f).Decisions(tenantCtx(t), nil, []ids.ItemID{""})
		if err != nil || len(got) != 0 || len(f.Calls()) != 0 {
			t.Errorf("Decisions of the empty item = %v, %v with calls %+v, want none without a call", got, err, f.Calls())
		}
	})

	t.Run("OriginTasks", func(t *testing.T) {
		byRequirement := ledger.ItemFilter{Kinds: []ledger.ItemKind{ledger.ItemTask}, Requirement: "req-1", Limit: 1000}
		byRequirementNext := byRequirement
		byRequirementNext.Cursor = "next-1"
		pages := map[string]ledger.ItemPage{
			"":       {Items: []ledger.Item{task}, Total: 2, Next: "next-1"},
			"next-1": {Items: []ledger.Item{ended}, Total: 2},
		}
		readCase[[]port.ItemInfo]{
			script: func(f *ledgertest.Fake) {
				f.ListItemsFunc = func(_ context.Context, _ *gorm.DB, in ledger.ItemFilter) (ledger.ItemPage, error) {
					return pages[in.Cursor], nil
				}
			},
			read: func(ctx context.Context, l port.Ledger, tx *gorm.DB) ([]port.ItemInfo, error) {
				return l.OriginTasks(ctx, tx, port.Origin{Requirement: "req-1"})
			},
			want:  []port.ItemInfo{taskInfo, endedInfo},
			calls: []ledgertest.Call{{Method: "ListItems", Args: []any{byRequirement}}, {Method: "ListItems", Args: []any{byRequirementNext}}},
		}.run(t)

		readCase[[]port.ItemInfo]{
			script: func(f *ledgertest.Fake) {
				f.ListItemsFunc = func(context.Context, *gorm.DB, ledger.ItemFilter) (ledger.ItemPage, error) {
					return ledger.ItemPage{Items: []ledger.Item{}}, nil
				}
			},
			read: func(ctx context.Context, l port.Ledger, tx *gorm.DB) ([]port.ItemInfo, error) {
				return l.OriginTasks(ctx, tx, port.Origin{Report: "rep-1"})
			},
			want: []port.ItemInfo{},
			calls: []ledgertest.Call{{Method: "ListItems", Args: []any{
				ledger.ItemFilter{Kinds: []ledger.ItemKind{ledger.ItemTask}, Report: "rep-1", Limit: 1000},
			}}},
		}.run(t)

		for _, origin := range []port.Origin{{}, {Requirement: "req-1", Report: "rep-1"}} {
			f := &ledgertest.Fake{}
			got, err := NewLedger(nil, f).OriginTasks(tenantCtx(t), nil, origin)
			if !errors.Is(err, port.ErrInvalid) || got != nil {
				t.Errorf("OriginTasks(%+v) = %v, %v, want port.ErrInvalid", origin, got, err)
			}
			if calls := f.Calls(); len(calls) != 0 {
				t.Errorf("OriginTasks(%+v) called the ledger: %+v", origin, calls)
			}
		}
	})

	t.Run("CheckCycle", func(t *testing.T) {
		proposal := port.CycleProposal{
			Items: []port.ProposedItem{
				{Ref: "u-new", Kind: port.ItemKindUnit, Parent: port.ItemRef{ID: "task-1"}},
				{Ref: "w-new", Kind: port.ItemKindWorkItem, Parent: port.ItemRef{Ref: "u-new"}},
			},
			Constraints: []port.ProposedConstraint{
				{Kind: port.ConstraintKindDependency, Waiting: port.ItemRef{Ref: "u-new"}, Counterpart: port.ItemRef{ID: "unit-2"}, Until: port.UntilLanded, Blocks: port.BlocksStart},
				{Kind: port.ConstraintKindWait, Waiting: port.ItemRef{ID: "unit-3"}, Counterpart: port.ItemRef{Ref: "u-new"}},
			},
		}
		sent := ledger.CycleProposal{
			Items: []ledger.ProposedItem{
				{Ref: "u-new", Kind: ledger.ItemUnit, Parent: ledger.ItemRef{ID: "task-1"}},
				{Ref: "w-new", Kind: ledger.ItemWorkItem, Parent: ledger.ItemRef{Ref: "u-new"}},
			},
			Constraints: []ledger.ProposedConstraint{
				{Kind: ledger.ConstraintDependency, Waiting: ledger.ItemRef{Ref: "u-new"}, Counterpart: ledger.ItemRef{ID: "unit-2"}, Until: ledger.UntilLanded, Blocks: ledger.BlocksStart},
				{Kind: ledger.ConstraintWait, Waiting: ledger.ItemRef{ID: "unit-3"}, Counterpart: ledger.ItemRef{Ref: "u-new"}},
			},
		}
		readCase[port.CycleResult]{
			script: func(f *ledgertest.Fake) {
				f.CheckCycleFunc = func(context.Context, *gorm.DB, ledger.CycleProposal) (ledger.CycleResult, error) {
					return ledger.CycleResult{Cycle: true, Items: []ids.ItemID{"unit-2", "unit-3"}, Refs: []string{"u-new"}}, nil
				}
			},
			read: func(ctx context.Context, l port.Ledger, tx *gorm.DB) (port.CycleResult, error) {
				return l.CheckCycle(ctx, tx, proposal)
			},
			want:  port.CycleResult{Cycle: true, Items: []ids.ItemID{"unit-2", "unit-3"}, Refs: []string{"u-new"}},
			calls: []ledgertest.Call{{Method: "CheckCycle", Args: []any{sent}}},
		}.run(t)

		f := &ledgertest.Fake{}
		bad := port.CycleProposal{Items: []port.ProposedItem{{Ref: "x", Kind: "project"}}}
		if _, err := NewLedger(nil, f).CheckCycle(tenantCtx(t), nil, bad); !errors.Is(err, port.ErrInvalid) || len(f.Calls()) != 0 {
			t.Errorf("a proposal outside the port's enums = %v with calls %+v, want port.ErrInvalid without a call", err, f.Calls())
		}
	})

	full := ledger.Change{
		Number: 11, Project: "proj-a", Item: "unit-1", Kind: ledger.ChangeHoldItemEnded,
		Records: []ledger.RecordRef{{Kind: ledger.RecordKindHold, ID: "hold-1"}, {Kind: ledger.RecordKindEvent, ID: "ev-2"}},
		At:      readAt, By: ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "ctl-1"},
		Detail: ledger.ChangeDetail{
			EventKind: ledger.EventLanded, Fields: []string{"title", "priority"},
			ItemBefore: &ledger.ItemAttributes{Title: "before"}, ItemAfter: &ledger.ItemAttributes{Title: "after"},
			PlanVersionBefore: 1, PlanVersionAfter: 2, Reason: "repointed", Counterpart: "unit-2", HoldReason: "waits-review",
			AwaitingBefore: &ledger.HoldAwaiting{Change: "ci"}, AwaitingAfter: &ledger.HoldAwaiting{Pending: "pend-1"},
			Source: ledger.DecisionSourceUser,
			Constraint: &ledger.ConstraintKey{
				Kind: ledger.ConstraintDependency, Waiting: "unit-1", Counterpart: "unit-2", Until: ledger.UntilApproved, Blocks: ledger.BlocksBoard,
			},
			CausedBy: &ledger.EventRef{Item: "unit-2", Event: "ev-2"}, Hold: "hold-1", CounterpartStatus: ledger.StatusLanded,
		},
	}
	fullPort := port.LedgerChange{
		Number: 11, Project: "proj-a", Item: "unit-1", Kind: port.LedgerChangeHoldItemEnded,
		Records: []port.RecordRef{{Kind: port.RecordKindHold, ID: "hold-1"}, {Kind: port.RecordKindEvent, ID: "ev-2"}},
		At:      readAt, By: port.Registrant{Kind: port.RegistrantKindControl, Control: "ctl-1"},
		Detail: port.ChangeDetail{
			EventKind: port.EventLanded, Fields: []string{"title", "priority"},
			PlanVersionBefore: 1, PlanVersionAfter: 2, Reason: "repointed", Counterpart: "unit-2", HoldReason: "waits-review",
			Hold: "hold-1", Source: port.DecisionSourceUser,
			Constraint: &port.Dependency{
				Kind: port.ConstraintKindDependency, Waiting: "unit-1", Counterpart: "unit-2", Until: port.UntilApproved, Blocks: port.BlocksBoard,
			},
			CausedBy: &port.EventRef{Item: "unit-2", Event: "ev-2"}, CounterpartStatus: port.StatusLanded,
		},
	}
	plain := ledger.Change{
		Number: 12, Project: "proj-a", Item: "unit-3", Kind: ledger.ChangeEvent,
		Records: []ledger.RecordRef{{Kind: ledger.RecordKindEvent, ID: "ev-3"}}, At: readAt.Add(time.Second),
		By: ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: "run-2"}, Detail: ledger.ChangeDetail{EventKind: ledger.EventStarted},
	}
	plainPort := port.LedgerChange{
		Number: 12, Project: "proj-a", Item: "unit-3", Kind: port.LedgerChangeEvent,
		Records: []port.RecordRef{{Kind: port.RecordKindEvent, ID: "ev-3"}}, At: readAt.Add(time.Second),
		By: port.Registrant{Kind: port.RegistrantKindRun, Run: "run-2"}, Detail: port.ChangeDetail{EventKind: port.EventStarted},
	}

	t.Run("Changes", func(t *testing.T) {
		readCase[[]port.LedgerChange]{
			script: func(f *ledgertest.Fake) {
				f.ChangesFunc = func(context.Context, *gorm.DB, ledger.ChangeQuery) (ledger.ChangePage, error) {
					return ledger.ChangePage{Changes: []ledger.Change{full, plain}, Next: 12, More: true}, nil
				}
			},
			read: func(ctx context.Context, l port.Ledger, tx *gorm.DB) ([]port.LedgerChange, error) {
				return l.Changes(ctx, tx, "proj-a", 10, 50)
			},
			want:  []port.LedgerChange{fullPort, plainPort},
			calls: []ledgertest.Call{{Method: "Changes", Args: []any{ledger.ChangeQuery{Project: "proj-a", After: 10, Limit: 50}}}},
		}.run(t)
	})

	t.Run("Change", func(t *testing.T) {
		readCase[port.LedgerChange]{
			script: func(f *ledgertest.Fake) {
				f.ChangeFunc = func(context.Context, *gorm.DB, int64) (ledger.Change, error) { return plain, nil }
			},
			read: func(ctx context.Context, l port.Ledger, tx *gorm.DB) (port.LedgerChange, error) {
				return l.Change(ctx, tx, 12)
			},
			want:  plainPort,
			calls: []ledgertest.Call{{Method: "Change", Args: []any{int64(12)}}},
		}.run(t)
	})

	t.Run("LatestChange", func(t *testing.T) {
		readCase[int64]{
			script: func(f *ledgertest.Fake) {
				f.LatestChangeFunc = func(context.Context, *gorm.DB, ids.ProjectID) (int64, error) { return 42, nil }
			},
			read: func(ctx context.Context, l port.Ledger, tx *gorm.DB) (int64, error) {
				return l.LatestChange(ctx, tx, "proj-a")
			},
			want:  42,
			calls: []ledgertest.Call{{Method: "LatestChange", Args: []any{ids.ProjectID("proj-a")}}},
		}.run(t)
	})

	t.Run("ChangeSeq", func(t *testing.T) {
		f := &ledgertest.Fake{
			ChangeSeqFunc:  func() uint64 { return 7 },
			WaitChangeFunc: func(_ context.Context, seen uint64) (uint64, error) { return seen + 1, nil },
		}
		l := NewLedger(nil, f)
		if got := l.ChangeSeq(); got != 7 {
			t.Errorf("ChangeSeq = %d, want 7", got)
		}
		if got, err := l.WaitChange(tenantCtx(t), 7); got != 8 || err != nil {
			t.Errorf("WaitChange = %d, %v, want 8, nil", got, err)
		}
		want := []ledgertest.Call{{Method: "ChangeSeq"}, {Method: "WaitChange", Args: []any{uint64(7)}}}
		if calls := f.Calls(); !sameCalls(calls, want) {
			t.Errorf("ledger calls %+v, want %+v", calls, want)
		}

		ended := &ledgertest.Fake{WaitChangeFunc: func(context.Context, uint64) (uint64, error) { return 7, context.Canceled }}
		got, err := NewLedger(nil, ended).WaitChange(tenantCtx(t), 7)
		if got != 7 || !errors.Is(err, context.Canceled) || errors.Unwrap(err) != nil {
			t.Errorf("WaitChange after ctx ended = %d, %v, want 7 and context.Canceled itself", got, err)
		}
	})
}

func TestLedgerReadsNotFound(t *testing.T) {
	for _, c := range []struct {
		name   string
		script func(f *ledgertest.Fake)
		read   func(ctx context.Context, l port.Ledger) error
		kind   port.RecordKind
		id     string
	}{
		{
			name: "item",
			script: func(f *ledgertest.Fake) {
				f.ItemsFunc = func(context.Context, *gorm.DB, []ids.ItemID) ([]ledger.Item, error) {
					return nil, &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: "unit-x"}
				}
			},
			read: func(ctx context.Context, l port.Ledger) error {
				_, err := l.Items(ctx, nil, []ids.ItemID{"unit-1", "unit-x"})
				return err
			},
			kind: port.RecordKindItem, id: "unit-x",
		},
		{
			name: "pending item",
			script: func(f *ledgertest.Fake) {
				f.PendingsFunc = func(context.Context, *gorm.DB, ledger.PendingFilter) (ledger.PendingPage, error) {
					return ledger.PendingPage{}, nil
				}
			},
			read: func(ctx context.Context, l port.Ledger) error {
				_, err := l.Pending(ctx, nil, "pend-x")
				return err
			},
			kind: port.RecordKindPending, id: "pend-x",
		},
		{
			name: "event",
			script: func(f *ledgertest.Fake) {
				f.EventFunc = func(context.Context, *gorm.DB, ids.EventID) (ledger.EventRecord, error) {
					return ledger.EventRecord{}, &ledger.NotFoundError{Kind: ledger.RecordKindEvent, ID: "ev-x"}
				}
			},
			read: func(ctx context.Context, l port.Ledger) error {
				_, err := l.EventItem(ctx, nil, "ev-x")
				return err
			},
			kind: port.RecordKindEvent, id: "ev-x",
		},
		{
			name: "decision",
			script: func(f *ledgertest.Fake) {
				f.DecisionsFunc = func(context.Context, *gorm.DB, ledger.DecisionFilter) (ledger.DecisionPage, error) {
					return ledger.DecisionPage{}, nil
				}
			},
			read: func(ctx context.Context, l port.Ledger) error {
				_, _, err := l.DecisionSubject(ctx, nil, "dec-x")
				return err
			},
			kind: port.RecordKindDecision, id: "dec-x",
		},
		{
			name: "change",
			script: func(f *ledgertest.Fake) {
				f.ChangeFunc = func(context.Context, *gorm.DB, int64) (ledger.Change, error) {
					return ledger.Change{}, &ledger.NotFoundError{Kind: ledger.RecordKindChange, ID: "99"}
				}
			},
			read: func(ctx context.Context, l port.Ledger) error {
				_, err := l.Change(ctx, nil, 99)
				return err
			},
			kind: port.RecordKindChange, id: "99",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := &ledgertest.Fake{}
			c.script(f)
			err := c.read(tenantCtx(t), NewLedger(nil, f))
			nf, ok := errors.AsType[*port.NotFoundError](err)
			if !ok || nf.Kind != c.kind || nf.ID != c.id {
				t.Fatalf("error %v, want *port.NotFoundError of %s %q", err, c.kind, c.id)
			}
			if !errors.Is(err, port.ErrNotFound) {
				t.Errorf("error %v does not match port.ErrNotFound", err)
			}
		})
	}
}

// TestLedgerDecisionsUnknownSource checks that a decision whose source has no
// port value fails the read, naming the value.
func TestLedgerDecisionsUnknownSource(t *testing.T) {
	f := &ledgertest.Fake{DecisionsFunc: func(context.Context, *gorm.DB, ledger.DecisionFilter) (ledger.DecisionPage, error) {
		return ledger.DecisionPage{Decisions: []ledger.DecisionRecord{{ID: "dec-1", Project: "proj-a", Item: "unit-1", Source: "oracle"}}}, nil
	}}
	got, err := NewLedger(nil, f).Decisions(tenantCtx(t), nil, []ids.ItemID{"unit-1"})
	if err == nil || got != nil || !strings.Contains(err.Error(), "oracle") || errors.Is(err, port.ErrInvalid) {
		t.Errorf("Decisions = %v, %v, want an error naming the source and without a port class", got, err)
	}
}

func TestLedgerChangesLimit(t *testing.T) {
	for _, limit := range []int{0, 1001, -1} {
		f := &ledgertest.Fake{ChangesFunc: func(context.Context, *gorm.DB, ledger.ChangeQuery) (ledger.ChangePage, error) {
			return ledger.ChangePage{}, nil
		}}
		got, err := NewLedger(nil, f).Changes(tenantCtx(t), nil, "proj-a", 0, limit)
		if !errors.Is(err, port.ErrInvalid) || got != nil {
			t.Errorf("limit %d: got %v, %v, want port.ErrInvalid", limit, got, err)
		}
		if calls := f.Calls(); len(calls) != 0 {
			t.Errorf("limit %d: the ledger was called: %+v", limit, calls)
		}
	}
	for _, limit := range []int{1, 1000} {
		f := &ledgertest.Fake{ChangesFunc: func(context.Context, *gorm.DB, ledger.ChangeQuery) (ledger.ChangePage, error) {
			return ledger.ChangePage{}, nil
		}}
		if _, err := NewLedger(nil, f).Changes(tenantCtx(t), nil, "proj-a", 0, limit); err != nil {
			t.Errorf("limit %d: %v", limit, err)
		}
		want := []ledgertest.Call{{Method: "Changes", Args: []any{ledger.ChangeQuery{Project: "proj-a", Limit: limit}}}}
		if calls := f.Calls(); !sameCalls(calls, want) {
			t.Errorf("limit %d: ledger calls %+v, want %+v", limit, calls, want)
		}
	}
}

func TestLedgerReadsNeedTenant(t *testing.T) {
	for _, c := range []struct {
		name string
		read func(ctx context.Context, l port.Ledger) error
	}{
		{"Items", func(ctx context.Context, l port.Ledger) error {
			_, err := l.Items(ctx, nil, []ids.ItemID{"unit-1"})
			return err
		}},
		{"OpenItems", func(ctx context.Context, l port.Ledger) error {
			_, err := l.OpenItems(ctx, nil, "proj-a")
			return err
		}},
		{"Waiters", func(ctx context.Context, l port.Ledger) error {
			_, err := l.Waiters(ctx, nil, []ids.ItemID{"unit-1"})
			return err
		}},
		{"HoldsNaming", func(ctx context.Context, l port.Ledger) error {
			_, err := l.HoldsNaming(ctx, nil, []ids.ItemID{"unit-1"})
			return err
		}},
		{"ProjectPendings", func(ctx context.Context, l port.Ledger) error {
			_, err := l.ProjectPendings(ctx, nil, "proj-a")
			return err
		}},
		{"Pending", func(ctx context.Context, l port.Ledger) error {
			_, err := l.Pending(ctx, nil, "pend-1")
			return err
		}},
		{"EventItem", func(ctx context.Context, l port.Ledger) error {
			_, err := l.EventItem(ctx, nil, "ev-1")
			return err
		}},
		{"DecisionSubject", func(ctx context.Context, l port.Ledger) error {
			_, _, err := l.DecisionSubject(ctx, nil, "dec-1")
			return err
		}},
		{"Decisions", func(ctx context.Context, l port.Ledger) error {
			_, err := l.Decisions(ctx, nil, []ids.ItemID{"unit-1"})
			return err
		}},
		{"OriginTasks", func(ctx context.Context, l port.Ledger) error {
			_, err := l.OriginTasks(ctx, nil, port.Origin{Requirement: "req-1"})
			return err
		}},
		{"CheckCycle", func(ctx context.Context, l port.Ledger) error {
			_, err := l.CheckCycle(ctx, nil, port.CycleProposal{})
			return err
		}},
		{"Changes", func(ctx context.Context, l port.Ledger) error {
			_, err := l.Changes(ctx, nil, "proj-a", 0, 10)
			return err
		}},
		{"Change", func(ctx context.Context, l port.Ledger) error {
			_, err := l.Change(ctx, nil, 1)
			return err
		}},
		{"LatestChange", func(ctx context.Context, l port.Ledger) error {
			_, err := l.LatestChange(ctx, nil, "proj-a")
			return err
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := &ledgertest.Fake{}
			err := c.read(context.Background(), NewLedger(nil, f))
			if !errors.Is(err, tenant.ErrNoTenantInContext) {
				t.Fatalf("error %v does not match tenant.ErrNoTenantInContext", err)
			}
			if errors.Is(err, port.ErrNotFound) || errors.Is(err, port.ErrInvalid) || port.IsRecoverable(err) {
				t.Errorf("error %v was given a port class", err)
			}
			if len(f.Calls()) == 0 {
				t.Errorf("the ledger was not asked; the tenant must come from ctx through the ledger")
			}
		})
	}
}
