package readstest

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"testing"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

const unknownItem ids.ItemID = "00000000-0000-7000-8000-04ffffffffff"

// anyTx stands for the caller's transaction, which Mem does not use.
var anyTx = new(gorm.DB)

func memContext(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), tenant.ID("readstest-tenant"))
}

func load(t *testing.T, m *Mem, s model.Scope) *model.Book {
	t.Helper()
	b, err := m.Load(memContext(t), anyTx, s)
	if err != nil {
		t.Fatalf("Load(%+v): %v", s, err)
	}
	return b
}

func keys[K cmp.Ordered, V any](m map[K]V) []K { return slices.Sorted(maps.Keys(m)) }

func want[T comparable](t *testing.T, what string, got, want []T) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s = %v, want %v", what, got, want)
	}
}

func wantDeep(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %+v, want %+v", what, got, want)
	}
}

func counterparts(cs []ledger.ConstraintRecord) []ids.ItemID {
	out := make([]ids.ItemID, len(cs))
	for i, c := range cs {
		out[i] = c.Key.Counterpart
	}
	return out
}

// TestMemLoadFollowsScope checks that Load returns exactly the records each
// field of a Scope names, complete and once each, and refuses what it does
// not load.
func TestMemLoadFollowsScope(t *testing.T) {
	fixture := Fixture()
	m := NewMem(fixture)

	t.Run("items", func(t *testing.T) {
		b := load(t, m, model.Scope{Items: []ids.ItemID{UnitBlocked, unknownItem}})
		want(t, "items", keys(b.Items), []ids.ItemID{UnitBlocked})
		want(t, "constraint counterparts", counterparts(b.Constraints),
			[]ids.ItemID{UnitLanded, UnitCancelled, TaskEnded, UnitStartedB})
		want(t, "holds", keys(b.Holds), []ids.HoldID{HoldOpen})
		want(t, "plan versions", keys(b.PlanVersions), []ids.ItemID{UnitBlocked})
		if len(b.Decisions)+len(b.Pendings)+len(b.Submissions) != 0 {
			t.Errorf("records not named loaded: %+v %+v %+v", b.Decisions, b.Pendings, b.Submissions)
		}

		b = load(t, m, model.Scope{Items: []ids.ItemID{UnitReturned}})
		want(t, "items", keys(b.Items), []ids.ItemID{UnitReturned})
		wantDeep(t, "events", b.Events[UnitReturned], fixture.Events[UnitReturned])
		wantDeep(t, "plan versions", b.PlanVersions[UnitReturned], fixture.PlanVersions[UnitReturned])
		want(t, "submissions", keys(b.Submissions), []ids.SubmissionID{SubmissionReturned})
		want(t, "holds", keys(b.Holds), []ids.HoldID{HoldReleased})
		if len(b.Constraints) != 0 {
			t.Errorf("constraints = %v, want none", b.Constraints)
		}
	})

	t.Run("deleted events and deleted causes", func(t *testing.T) {
		b := load(t, m, model.Scope{Items: []ids.ItemID{UnitLanded, UnitStartableB}})
		if !slices.ContainsFunc(b.Events[UnitLanded], func(e ledger.EventRecord) bool { return e.Deleted != nil }) {
			t.Error("the deleted event of UnitLanded is missing")
		}
		var flagged []ledger.EventKind
		for _, id := range []ids.ItemID{UnitLanded, UnitStartableB} {
			for _, e := range b.Events[id] {
				if e.CauseDeleted {
					flagged = append(flagged, e.Kind)
				}
			}
		}
		want(t, "events whose cause was deleted", flagged, []ledger.EventKind{ledger.EventIssueLinked})
		if slices.ContainsFunc(fixture.Events[UnitStartableB], func(e ledger.EventRecord) bool { return e.CauseDeleted }) {
			t.Error("Load changed the Mem's Book")
		}
	})

	t.Run("decisions and pending items with their items", func(t *testing.T) {
		b := load(t, m, model.Scope{
			Decisions: []ids.DecisionID{DecisionUser, DecisionProject, "00000000-0000-7000-8000-09ffffffffff"},
			Pendings:  []ids.PendingID{PendingWithdrawn, PendingProject},
		})
		want(t, "decisions", keys(b.Decisions), []ids.DecisionID{DecisionUser, DecisionProject})
		want(t, "pending items", keys(b.Pendings), []ids.PendingID{PendingWithdrawn, PendingProject})
		want(t, "items", keys(b.Items), []ids.ItemID{UnitBlocked, UnitStartableB})
		if !reflect.DeepEqual(b.Decisions[DecisionUser], fixture.Decisions[DecisionUser]) {
			t.Errorf("decision = %+v, want it complete", b.Decisions[DecisionUser])
		}
	})

	t.Run("open graph", func(t *testing.T) {
		open := []ids.ItemID{
			TaskA, UnitReturned, WorkItemStarted, UnitBlocked, TaskB, UnitStartedB, UnitStartableB,
			UnitApprovedReturned, UnitReworkedApproved,
		}
		b := load(t, m, model.Scope{OpenGraph: true})
		want(t, "items", keys(b.Items), open)
		for _, id := range open {
			if es := b.Events[id]; len(es) != 1 || !es[0].Kind.ChangesStatus() {
				t.Errorf("events of %s = %v, want its one status-changing event", id, es)
			}
		}
		want(t, "constraint counterparts", counterparts(b.Constraints), []ids.ItemID{UnitStartedB})

		b = load(t, m, model.Scope{Items: []ids.ItemID{UnitLanded, UnitBlocked}, OpenGraph: true})
		want(t, "items", keys(b.Items), slices.Sorted(slices.Values(append(open, UnitLanded))))
		wantDeep(t, "events of a named item", b.Events[UnitLanded], loadEvents(t, m, UnitLanded))
		want(t, "constraint counterparts", counterparts(b.Constraints),
			[]ids.ItemID{UnitLanded, UnitCancelled, TaskEnded, UnitStartedB})
	})

	t.Run("refused", func(t *testing.T) {
		ctx := memContext(t)
		for name, s := range map[string]model.Scope{
			"closure":      {Closure: true},
			"holds":        {Holds: []ids.HoldID{HoldOpen}},
			"submissions":  {Submissions: []ids.SubmissionID{SubmissionReturned}},
			"projects":     {Projects: []ids.ProjectID{ProjectA}},
			"session runs": {SessionRuns: []ids.RunID{RunA}},
		} {
			if _, err := m.Load(ctx, anyTx, s); err == nil {
				t.Errorf("Load of %s succeeded", name)
			}
		}
		if _, err := m.Load(context.Background(), anyTx, model.Scope{}); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("Load without a tenant: %v, want an error wrapping tenant.ErrNoTenantInContext", err)
		}
		if _, err := m.Load(ctx, nil, model.Scope{}); err == nil {
			t.Error("Load without a transaction succeeded")
		}
	})
}

// TestMemLoadNamedEvents checks that Load takes Scope.Events and returns, for
// each event named, the records of its item as for Scope.Items, deleted events
// included, and nothing for an identifier that names nothing.
func TestMemLoadNamedEvents(t *testing.T) {
	m := NewMem(Fixture())
	fixture := Fixture()
	var deleted ledger.EventRecord
	for _, e := range fixture.Events[UnitLanded] {
		if e.Deleted != nil {
			deleted = e
		}
	}
	if deleted.ID == "" {
		t.Fatalf("Fixture has no deleted event on %s", UnitLanded)
	}
	live := fixture.Events[UnitReturned][0]

	b := load(t, m, model.Scope{Events: []ids.EventID{deleted.ID}})
	want(t, "items", keys(b.Items), []ids.ItemID{UnitLanded})
	wantDeep(t, "events of the deleted event's item", b.Events[UnitLanded], loadEvents(t, m, UnitLanded))

	b = load(t, m, model.Scope{Events: []ids.EventID{live.ID, deleted.ID}})
	want(t, "items", keys(b.Items), slices.Sorted(slices.Values([]ids.ItemID{UnitLanded, UnitReturned})))

	b = load(t, m, model.Scope{Events: []ids.EventID{"00000000-0000-7000-8000-05ffffffffff"}})
	if len(b.Items) != 0 || len(b.Events) != 0 {
		t.Errorf("Load of an unknown event returned items %v and events %v, want none", keys(b.Items), keys(b.Events))
	}

	b = load(t, m, model.Scope{Events: []ids.EventID{live.ID}, Items: []ids.ItemID{UnitLanded}})
	want(t, "items", keys(b.Items), slices.Sorted(slices.Values([]ids.ItemID{UnitLanded, UnitReturned})))
}

func loadEvents(t *testing.T, m *Mem, id ids.ItemID) []ledger.EventRecord {
	t.Helper()
	return load(t, m, model.Scope{Items: []ids.ItemID{id}}).Events[id]
}

func sortedKeys(cs []ledger.ConstraintRecord) []ledger.ConstraintKey {
	out := make([]ledger.ConstraintKey, len(cs))
	for i, c := range cs {
		out[i] = c.Key
	}
	slices.SortFunc(out, func(a, b ledger.ConstraintKey) int {
		return cmp.Or(cmp.Compare(a.Waiting, b.Waiting), cmp.Compare(a.Counterpart, b.Counterpart))
	})
	return out
}

func holdIDs(hs []ledger.HoldRecord) []ids.HoldID {
	out := make([]ids.HoldID, len(hs))
	for i, h := range hs {
		out[i] = h.ID
	}
	slices.Sort(out)
	return out
}

// TestMemLookupFollowsPort checks each Lookup method against the fixture: its
// filters, its expansions and its order.
func TestMemLookupFollowsPort(t *testing.T) {
	ctx, m := memContext(t), NewMem(Fixture())
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}

	t.Run("items", func(t *testing.T) {
		for _, c := range []struct {
			q    model.ItemQuery
			want []ids.ItemID
		}{
			{
				model.ItemQuery{Project: ProjectA, Kinds: []ledger.ItemKind{ledger.ItemUnit}},
				[]ids.ItemID{UnitReturned, UnitLanded, UnitCancelled, UnitBlocked, UnitOfEndedTask},
			},
			{model.ItemQuery{Parent: TaskA}, []ids.ItemID{UnitReturned, UnitLanded, UnitCancelled, UnitBlocked}},
			{model.ItemQuery{Requirement: RequirementA}, []ids.ItemID{TaskA}},
			{model.ItemQuery{Report: ReportA}, []ids.ItemID{TaskEnded}},
			{model.ItemQuery{IDs: []ids.ItemID{unknownItem, UnitLanded, TaskA}}, []ids.ItemID{TaskA, UnitLanded}},
			{
				model.ItemQuery{LatestStateKinds: []ledger.EventKind{ledger.EventLanded, ledger.EventCompleted}},
				[]ids.ItemID{WorkItemCompleted, UnitLanded, TaskEnded, UnitOfEndedTask},
			},
			{
				model.ItemQuery{Project: ProjectB, LatestStateKinds: []ledger.EventKind{ledger.EventCreated}},
				[]ids.ItemID{TaskB, UnitStartableB},
			},
			{model.ItemQuery{}, keys(Fixture().Items)},
		} {
			got, err := m.Items(ctx, anyTx, c.q)
			must(err)
			want(t, "items", got, c.want)
		}
	})

	t.Run("children", func(t *testing.T) {
		got, err := m.Children(ctx, anyTx, []ids.ItemID{TaskA, UnitReturned, WorkItemCompleted, unknownItem})
		must(err)
		wantMap := map[ids.ItemID][]ids.ItemID{
			TaskA:        {UnitReturned, UnitLanded, UnitCancelled, UnitBlocked},
			UnitReturned: {WorkItemCompleted, WorkItemStarted},
		}
		if !reflect.DeepEqual(got, wantMap) {
			t.Errorf("children = %v, want %v", got, wantMap)
		}
	})

	t.Run("constraints", func(t *testing.T) {
		for _, c := range []struct {
			q    model.ConstraintQuery
			want []ledger.ConstraintKey
		}{
			{model.ConstraintQuery{}, []ledger.ConstraintKey{
				dependency(UnitBlocked, UnitLanded, ledger.UntilLanded),
				dependency(UnitBlocked, TaskEnded, ledger.UntilCompleted),
				dependency(UnitBlocked, UnitStartedB, ledger.UntilLanded),
				wait(UnitOfEndedTask, UnitCancelled),
				dependency(UnitStartableB, WorkItemCompleted, ledger.UntilCompleted),
				wait(UnitStartableB, UnitLanded),
			}},
			{model.ConstraintQuery{Counterparts: []ids.ItemID{UnitLanded}}, []ledger.ConstraintKey{
				dependency(UnitBlocked, UnitLanded, ledger.UntilLanded), wait(UnitStartableB, UnitLanded),
			}},
			{model.ConstraintQuery{Project: ProjectB, IncludeRemoved: true}, []ledger.ConstraintKey{
				wait(UnitStartableB, UnitReturned),
				dependency(UnitStartableB, WorkItemCompleted, ledger.UntilCompleted),
				wait(UnitStartableB, UnitLanded),
			}},
			{model.ConstraintQuery{Waiting: []ids.ItemID{UnitBlocked}, Counterparts: []ids.ItemID{UnitCancelled}}, nil},
			{
				model.ConstraintQuery{Waiting: []ids.ItemID{UnitBlocked}, Counterparts: []ids.ItemID{UnitCancelled}, IncludeRemoved: true},
				[]ledger.ConstraintKey{dependency(UnitBlocked, UnitCancelled, ledger.UntilLanded)},
			},
		} {
			got, err := m.Constraints(ctx, anyTx, c.q)
			must(err)
			want(t, "constraints", sortedKeys(got), sortedKeys(recordsOf(c.want)))
		}
	})

	t.Run("waiters", func(t *testing.T) {
		got, err := m.Waiters(ctx, anyTx, []ids.ItemID{UnitReturned, TaskA, UnitLanded, UnitCancelled, UnitStartedB, TaskEnded})
		must(err)
		wantMap := map[ids.ItemID][]ids.ItemID{
			UnitReturned:  {UnitStartableB},
			UnitLanded:    {UnitBlocked, UnitStartableB},
			UnitStartedB:  {UnitBlocked},
			TaskEnded:     {UnitBlocked},
			UnitCancelled: {UnitOfEndedTask},
		}
		if !reflect.DeepEqual(got, wantMap) {
			t.Errorf("waiters = %v, want %v", got, wantMap)
		}
	})

	t.Run("holds", func(t *testing.T) {
		for _, c := range []struct {
			q    model.HoldQuery
			want []ids.HoldID
		}{
			{model.HoldQuery{}, []ids.HoldID{HoldOpen, HoldNaming}},
			{model.HoldQuery{IncludeReleased: true}, []ids.HoldID{HoldOpen, HoldNaming, HoldReleased}},
			{model.HoldQuery{Items: []ids.ItemID{UnitReturned}}, nil},
			{model.HoldQuery{Items: []ids.ItemID{UnitReturned}, IncludeReleased: true}, []ids.HoldID{HoldReleased}},
			{model.HoldQuery{Project: ProjectB}, []ids.HoldID{HoldNaming}},
		} {
			got, err := m.Holds(ctx, anyTx, c.q)
			must(err)
			want(t, "holds", holdIDs(got), c.want)
		}
		naming, err := m.HoldsNaming(ctx, anyTx, []ids.ItemID{UnitReturned, UnitStartedB, UnitBlocked})
		must(err)
		if len(naming) != 1 || !slices.Equal(holdIDs(naming[UnitReturned]), []ids.HoldID{HoldNaming}) {
			t.Errorf("holds naming = %v, want only HoldNaming for UnitReturned", naming)
		}
	})

	t.Run("decisions", func(t *testing.T) {
		for _, c := range []struct {
			q    model.DecisionQuery
			want []ids.DecisionID
		}{
			{model.DecisionQuery{}, []ids.DecisionID{DecisionRejects, DecisionUser, DecisionProject, DecisionB}},
			{model.DecisionQuery{Items: []ids.ItemID{UnitBlocked, UnitReturned}}, []ids.DecisionID{DecisionRejects, DecisionUser}},
			{model.DecisionQuery{Project: ProjectB}, []ids.DecisionID{DecisionB}},
			{model.DecisionQuery{Source: ledger.DecisionSourceUser}, []ids.DecisionID{DecisionUser}},
			{model.DecisionQuery{IDs: []ids.DecisionID{DecisionB}, Project: ProjectA}, nil},
		} {
			got, err := m.Decisions(ctx, anyTx, c.q)
			must(err)
			want(t, "decisions", got, c.want)
		}
	})

	t.Run("pending items", func(t *testing.T) {
		yes, no := true, false
		for _, c := range []struct {
			q    model.PendingQuery
			want []ids.PendingID
		}{
			{model.PendingQuery{}, []ids.PendingID{PendingBlocker, PendingAnswered, PendingWithdrawn, PendingProject}},
			{model.PendingQuery{Project: ProjectA}, []ids.PendingID{PendingBlocker, PendingAnswered, PendingProject}},
			{model.PendingQuery{Item: UnitBlocked}, []ids.PendingID{PendingBlocker, PendingAnswered}},
			{model.PendingQuery{Answered: &no}, []ids.PendingID{PendingBlocker, PendingWithdrawn, PendingProject}},
			{model.PendingQuery{Withdrawn: &yes}, []ids.PendingID{PendingWithdrawn}},
			{model.PendingQuery{IDs: []ids.PendingID{PendingProject, PendingBlocker}}, []ids.PendingID{PendingBlocker, PendingProject}},
		} {
			got, err := m.Pendings(ctx, anyTx, c.q)
			must(err)
			want(t, "pending items", got, c.want)
		}
	})

	t.Run("tenant and transaction", func(t *testing.T) {
		calls := map[string]func(context.Context, *gorm.DB) error{
			"Items":    func(c context.Context, tx *gorm.DB) error { _, err := m.Items(c, tx, model.ItemQuery{}); return err },
			"Children": func(c context.Context, tx *gorm.DB) error { _, err := m.Children(c, tx, nil); return err },
			"Constraints": func(c context.Context, tx *gorm.DB) error {
				_, err := m.Constraints(c, tx, model.ConstraintQuery{})
				return err
			},
			"Waiters":     func(c context.Context, tx *gorm.DB) error { _, err := m.Waiters(c, tx, nil); return err },
			"Holds":       func(c context.Context, tx *gorm.DB) error { _, err := m.Holds(c, tx, model.HoldQuery{}); return err },
			"HoldsNaming": func(c context.Context, tx *gorm.DB) error { _, err := m.HoldsNaming(c, tx, nil); return err },
			"Decisions": func(c context.Context, tx *gorm.DB) error {
				_, err := m.Decisions(c, tx, model.DecisionQuery{})
				return err
			},
			"Pendings": func(c context.Context, tx *gorm.DB) error {
				_, err := m.Pendings(c, tx, model.PendingQuery{})
				return err
			},
		}
		for name, call := range calls {
			if err := call(context.Background(), anyTx); !errors.Is(err, tenant.ErrNoTenantInContext) {
				t.Errorf("%s without a tenant: %v", name, err)
			}
			if err := call(ctx, nil); err == nil {
				t.Errorf("%s without a transaction succeeded", name)
			}
		}
	})
}

func recordsOf(keys []ledger.ConstraintKey) []ledger.ConstraintRecord {
	out := make([]ledger.ConstraintRecord, len(keys))
	for i, k := range keys {
		out[i] = ledger.ConstraintRecord{Key: k}
	}
	return out
}

// TestFixture checks that every call returns an equal Book that shares
// nothing with the others, and that the Book derives the states its
// identifiers are documented with.
func TestFixture(t *testing.T) {
	b := Fixture()
	if !reflect.DeepEqual(b, Fixture()) {
		t.Fatal("two calls returned different Books")
	}
	other := Fixture()
	delete(other.Items, TaskA)
	other.Events[UnitReturned][0].By.Reason = "changed"
	other.Constraints[0].Reason = "changed"
	*other.Submissions[SubmissionApproved].Size = ledger.ChangeSize{}
	if !reflect.DeepEqual(b, Fixture()) {
		t.Fatal("changing one Book changed the next")
	}

	statuses := map[ids.ItemID]ledger.Status{
		TaskA: ledger.StatusRegistered, UnitReturned: ledger.StatusStarted,
		WorkItemCompleted: ledger.StatusCompleted, WorkItemStarted: ledger.StatusStarted,
		UnitLanded: ledger.StatusLanded, UnitCancelled: ledger.StatusCancelled, UnitBlocked: ledger.StatusRegistered,
		TaskEnded: ledger.StatusCompleted, UnitOfEndedTask: ledger.StatusLanded, TaskB: ledger.StatusRegistered,
		UnitStartedB: ledger.StatusStarted, UnitStartableB: ledger.StatusRegistered,
		UnitApprovedReturned: ledger.StatusStarted, UnitReworkedApproved: ledger.StatusStarted,
	}
	want(t, "items", keys(b.Items), keys(statuses))
	for id, status := range statuses {
		view, err := derive.ItemView(b, id)
		if err != nil || view.Status != status {
			t.Errorf("status of %s = %q, %v; want %q", id, view.Status, err, status)
		}
		if view.Kind == ledger.ItemWorkItem {
			continue
		}
		if _, err := derive.Plans(b, id); err != nil {
			t.Errorf("plans of %s: %v", id, err)
		}
	}
	plans, err := derive.Plans(b, UnitReturned)
	if err != nil || plans.Current != 1 || len(plans.OpenIssues) != 1 || plans.OpenIssues[0].ID != IssueOpen {
		t.Errorf("plans of UnitReturned = %+v, %v; want version 1 current and only IssueOpen open", plans, err)
	}
	if plans, err := derive.Plans(b, UnitLanded); err != nil || plans.ValidApproval == nil || plans.ValidApproval.ID != ApprovalLanded {
		t.Errorf("plans of UnitLanded = %+v, %v; want ApprovalLanded valid", plans, err)
	}
	if v, err := derive.Verdict(b, TaskEnded); err != nil || !v.NoMoreUnits || v.Verification == nil || !*v.Verification || !v.UnitsEnded {
		t.Errorf("verdict of TaskEnded = %+v, %v; want every unit ended, declared and verified", v, err)
	}
	for _, c := range b.Constraints {
		if _, err := derive.Value(b, c); err != nil {
			t.Errorf("value of %+v: %v", c.Key, err)
		}
	}
	for unit, startable := range map[ids.ItemID]bool{UnitStartableB: true, UnitBlocked: false} {
		if _, ok, err := derive.StartableAt(b, unit); err != nil || ok != startable {
			t.Errorf("StartableAt(%s) = %v, %v; want %v", unit, ok, err, startable)
		}
	}
}
