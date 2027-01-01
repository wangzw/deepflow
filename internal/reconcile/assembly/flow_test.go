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
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/flowtest"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
	"github.com/wangzw/deepflow/internal/reconcile"
)

const (
	projA = ids.ProjectID("0000000a-0000-4000-8000-000000000000")
	projB = ids.ProjectID("0000000b-0000-4000-8000-000000000000")
	task1 = ids.ItemID("00000001-0000-4000-8000-000000000001")
	unit1 = ids.ItemID("00000001-0000-4000-8000-000000000011")
	unit2 = ids.ItemID("00000001-0000-4000-8000-000000000012")
	unit3 = ids.ItemID("00000001-0000-4000-8000-000000000013")
	unitB = ids.ItemID("00000001-0000-4000-8000-0000000000b1")
	work1 = ids.ItemID("00000001-0000-4000-8000-000000000021")
	sess1 = ids.SessionID("00000002-0000-4000-8000-000000000001")
	sess2 = ids.SessionID("00000002-0000-4000-8000-000000000002")
	run1  = ids.RunID("00000003-0000-4000-8000-000000000001")
	pend1 = ids.PendingID("00000004-0000-4000-8000-000000000001")
)

var t0 = time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)

// at returns the instant m minutes after t0.
func at(m int) time.Time { return t0.Add(time.Duration(m) * time.Minute) }

func ptr[T any](v T) *T { return &v }

func ref(kind flow.ObjectKind, p ids.ProjectID, id string) flow.ObjectRef {
	return flow.ObjectRef{Kind: kind, Project: p, ID: id}
}

func obj(kind reconcile.ObjectKind, p ids.ProjectID, id string) reconcile.Object {
	return reconcile.Object{Project: p, Kind: kind, ID: id}
}

func unitView(p ids.ProjectID, id ids.ItemID, s flow.UnitState, since time.Time) flow.ItemView {
	return flow.ItemView{Object: ref(flow.ObjectUnit, p, string(id)), Kind: flow.ItemUnit, UnitState: s, Since: since}
}

// dependsOn is the wait of waiting on counterpart through a dependency of
// waiting's project.
func dependsOn(p ids.ProjectID, waiting, counterpart ids.ItemID) flow.WaitRecord {
	return flow.WaitRecord{
		Edge: flow.EdgeItem, Counterpart: string(counterpart), Since: at(1),
		Dependency: &flow.DependencyRef{
			Kind: flow.DependencyKindDependency, Project: p, Waiting: waiting, Counterpart: counterpart,
			Until: "landed", Blocks: "start",
		},
	}
}

// rig is a flow source over a flowtest.Fake and a ledgertest.Fake whose Items
// answers from items, called with a tenant's ctx and a non-nil tx.
type rig struct {
	t      *testing.T
	ctx    context.Context
	tx     *gorm.DB
	flow   *flowtest.Fake
	ledger *ledgertest.Fake
	items  map[ids.ItemID]ledger.Item
	// tenants are the tenants of the ctx of each ledger Items call.
	tenants []tenant.ID
	src     *flowSource
}

func newRig(t *testing.T) *rig {
	t.Helper()
	r := &rig{
		t: t, ctx: tenanttest.Enter(t, context.Background(), "tenant-a"), tx: &gorm.DB{},
		flow: &flowtest.Fake{}, items: map[ids.ItemID]ledger.Item{},
	}
	r.ledger = &ledgertest.Fake{ItemsFunc: r.ledgerItems}
	r.src = newFlowSource(r.flow, r.ledger)
	r.known(task1, ledger.ItemTask, projA, "")
	r.known(unit1, ledger.ItemUnit, projA, task1)
	r.known(unit2, ledger.ItemUnit, projA, task1)
	r.known(unitB, ledger.ItemUnit, projB, "")
	r.known(work1, ledger.ItemWorkItem, projA, unit2)
	return r
}

func (r *rig) known(id ids.ItemID, kind ledger.ItemKind, p ids.ProjectID, parent ids.ItemID) {
	r.items[id] = ledger.Item{ItemRecord: ledger.ItemRecord{ID: id, Kind: kind, Project: p, Parent: parent}}
}

func (r *rig) ledgerItems(ctx context.Context, _ *gorm.DB, in []ids.ItemID) ([]ledger.Item, error) {
	id, _ := tenant.FromContext(ctx)
	r.tenants = append(r.tenants, id)
	out := make([]ledger.Item, 0, len(in))
	for _, item := range in {
		it, ok := r.items[item]
		if !ok {
			return nil, &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: string(item)}
		}
		out = append(out, it)
	}
	return out, nil
}

// facts returns the facts of the source and fails the test on an error.
func (r *rig) facts() reconcile.FlowFacts {
	r.t.Helper()
	f, err := r.src.Facts(r.ctx, r.tx)
	if err != nil {
		r.t.Fatalf("Facts: %v", err)
	}
	return f
}

// refused checks that Facts fails with an error naming each of names.
func (r *rig) refused(names ...string) {
	r.t.Helper()
	_, err := r.src.Facts(r.ctx, r.tx)
	if err == nil {
		r.t.Fatalf("Facts succeeded, want an error naming %q", names)
	}
	for _, n := range names {
		if !strings.Contains(err.Error(), n) {
			r.t.Errorf("error %q does not name %q", err, n)
		}
	}
}

// TestFlowItems checks that each open task and unit becomes one FlowItem with
// its kind, state text, time, train flag and hold flag.
func TestFlowItems(t *testing.T) {
	r := newRig(t)
	task := flow.ItemView{
		Object: ref(flow.ObjectTask, projA, string(task1)), Kind: flow.ItemTask,
		TaskState: flow.TaskDecomposing, Since: at(1), HoldOrPause: true,
	}
	implementing := unitView(projA, unit1, flow.UnitImplementing, at(2))
	implementing.Task = task1
	r.flow.SetItems([]flow.ItemView{
		task,
		implementing,
		unitView(projB, unitB, flow.UnitOnTrain, at(3)),
		unitView(projA, unit2, flow.UnitHandlingTrainReport, at(4)),
		unitView(projA, unit3, flow.UnitEnded, at(5)),
	})
	want := []reconcile.FlowItem{
		{Object: obj(reconcile.ObjectItem, projA, string(task1)), Kind: reconcile.ItemTask, State: "decomposing", Since: at(1), HoldOrPause: true},
		{Object: obj(reconcile.ObjectItem, projA, string(unit1)), Kind: reconcile.ItemUnit, State: "implementing", Since: at(2)},
		{Object: obj(reconcile.ObjectItem, projB, string(unitB)), Kind: reconcile.ItemUnit, OnTrain: true, State: "on-train", Since: at(3)},
		{Object: obj(reconcile.ObjectItem, projA, string(unit2)), Kind: reconcile.ItemUnit, OnTrain: true, State: "handling-train-report", Since: at(4)},
	}
	if got := r.facts().Items; !reflect.DeepEqual(got, want) {
		t.Errorf("Items:\n got %+v\nwant %+v", got, want)
	}
}

// TestFlowSessionWaits checks that each session flow manages becomes one
// SessionWaitFact in its owner's project, its waits in the same project.
func TestFlowSessionWaits(t *testing.T) {
	r := newRig(t)
	r.flow.SetSessionWaits([]flow.SessionWait{
		{Session: sess1, Owner: ref(flow.ObjectUnit, projB, string(unitB)), Waits: []flow.WaitRecord{
			{Edge: flow.EdgeRun, Counterpart: string(run1), Since: at(1)},
			{Edge: flow.EdgeAction, Counterpart: "start-engineer", Since: at(2), Detail: "resume"},
		}},
		{Session: sess2, Owner: ref(flow.ObjectService, "", ""), Waits: []flow.WaitRecord{
			{Edge: flow.EdgeNone, Cause: flow.CauseEngineStallRecord, Since: at(3)},
		}},
	})
	want := []reconcile.SessionWaitFact{
		{Object: obj(reconcile.ObjectSession, projB, string(sess1)), Waits: []reconcile.WaitFact{
			{Target: reconcile.WaitTarget{Kind: reconcile.WaitRun, Object: obj(reconcile.ObjectRun, projB, string(run1))}, Since: at(1)},
			{Target: reconcile.WaitTarget{Kind: reconcile.WaitAction, Object: obj(reconcile.ObjectAction, projB, "start-engineer")}, Since: at(2), Detail: "resume"},
		}},
		{Object: obj(reconcile.ObjectSession, "", string(sess2)), Waits: []reconcile.WaitFact{
			{Target: reconcile.WaitTarget{Kind: reconcile.WaitStallRecord}, Since: at(3)},
		}},
	}
	if got := r.facts().SessionWaits; !reflect.DeepEqual(got, want) {
		t.Errorf("SessionWaits:\n got %+v\nwant %+v", got, want)
	}
}

// TestFlowActionsAllPages checks that every page of the open action records is
// read and each record becomes one FlowAction with its fields.
func TestFlowActionsAllPages(t *testing.T) {
	r := newRig(t)
	r.src.pageSize = 2
	r.flow.SetActions([]flow.ActionRecord{
		{
			Key: "k0", Kind: "start-engineer", Project: projA, Object: ref(flow.ObjectUnit, projA, string(unit1)),
			RecordedAt: at(1), Step: "starting", Run: run1, Attempts: 2, Retrying: true, FirstFailureAt: ptr(at(2)),
			LastError: "sandbox has no capacity", Cause: "sandbox-capacity", Advancing: true, StartsSession: true, NeedsSandbox: true,
		},
		{
			Key: "k1", Kind: "hand-unit", Project: projA, Object: ref(flow.ObjectTask, projA, string(task1)), RecordedAt: at(3),
			Step: "handing", NeedsPlatform: true, HandsToTrain: true, CountsRetries: true, AtRetryLimit: true,
		},
		{Key: "k2", Project: projA, Object: ref(flow.ObjectUnit, projA, string(unit2)), RecordedAt: at(4), DoneAt: ptr(at(5))},
		{Key: "k3", Project: projB, Object: ref(flow.ObjectProject, projB, ""), RecordedAt: at(6)},
		{Key: "k4", Object: ref(flow.ObjectService, "", ""), RecordedAt: at(7)},
		{Key: "k5", Project: projA, Object: ref(flow.ObjectRequirement, projA, "req-1"), RecordedAt: at(8), Cause: "credential:deploy-key"},
	})
	want := []reconcile.FlowAction{
		{
			ID: "k0", Item: obj(reconcile.ObjectItem, projA, string(unit1)), CreatedAt: at(1), StartsSession: true, NeedsSandbox: true,
			Running: string(run1), Retrying: true, FirstFailureAt: at(2), LastError: "sandbox has no capacity",
			Cause: ptr(reconcile.CauseSandboxCapacity),
		},
		{
			ID: "k1", HandsToTrain: true, AtRetryLimit: true, Item: obj(reconcile.ObjectItem, projA, string(task1)), CreatedAt: at(3),
			NeedsPlatform: true, Running: "handing", CountsRetries: true,
		},
		{ID: "k3", Item: obj(reconcile.ObjectProject, projB, ""), CreatedAt: at(6)},
		{ID: "k4", Item: obj(reconcile.ObjectService, "", ""), CreatedAt: at(7)},
		{ID: "k5", Item: obj(reconcile.ObjectRequirement, projA, "req-1"), CreatedAt: at(8), Cause: ptr(reconcile.CauseKey("credential:deploy-key"))},
	}
	if got := r.facts().Actions; !reflect.DeepEqual(got, want) {
		t.Errorf("Actions:\n got %+v\nwant %+v", got, want)
	}
	pages := 0
	for _, c := range r.flow.Calls() {
		if c.Method == "Actions" {
			pages++
			if c.Limit != 2 {
				t.Errorf("page %d read with limit %d, want 2", pages, c.Limit)
			}
		}
	}
	if pages != 3 {
		t.Errorf("read %d pages, want 3", pages)
	}

	for _, cause := range []string{"action-pending:k9", "Not A Key"} {
		t.Run("cause "+cause, func(t *testing.T) {
			r := newRig(t)
			r.flow.SetActions([]flow.ActionRecord{
				{Key: "k9", Project: projA, Object: ref(flow.ObjectUnit, projA, string(unit1)), RecordedAt: at(1), Cause: cause},
			})
			r.refused("k9")
		})
	}
}

// stuckCursor is a flowtest.Fake whose Actions gives every page the Next "1",
// so each page after the first returns the cursor it was asked with; the
// page numbered stuckPages ends the read, so a reader that follows the cursor
// stops.
type stuckCursor struct {
	*flowtest.Fake
	pages int
}

const stuckPages = 10

func (f *stuckCursor) Actions(ctx context.Context, tx *gorm.DB, q flow.ActionQuery) (flow.ActionPage, error) {
	f.pages++
	page, err := f.Fake.Actions(ctx, tx, flow.ActionQuery{Open: q.Open, Limit: q.Limit})
	if err != nil || f.pages >= stuckPages {
		return flow.ActionPage{}, err
	}
	page.Next = "1"
	return page, nil
}

// TestFlowActionsCursorNotAdvancing checks that a page of the open action
// records whose cursor does not advance ends the read with an error of fixed
// text.
func TestFlowActionsCursorNotAdvancing(t *testing.T) {
	r := newRig(t)
	stuck := &stuckCursor{Fake: r.flow}
	r.src = newFlowSource(stuck, r.ledger)
	r.flow.SetActions([]flow.ActionRecord{
		{Key: "k1", Project: projA, Object: ref(flow.ObjectUnit, projA, string(unit1)), RecordedAt: at(1)},
	})
	_, err := r.src.Facts(r.ctx, r.tx)
	const want = "reconcile flow adapter: a page of the open actions did not advance the cursor"
	if err == nil || err.Error() != want {
		t.Errorf("Facts: %v, want %q", err, want)
	}
	if stuck.pages != 2 {
		t.Errorf("read %d pages, want 2", stuck.pages)
	}
}

// TestFlowQueueEntries checks that each architect queue entry becomes one fact
// per unit it names, or one without a unit, with its origin and dependency.
func TestFlowQueueEntries(t *testing.T) {
	r := newRig(t)
	r.flow.SetQueues(projA, flow.QueueView{
		Architect: []flow.QueueEntry{
			{
				Project: projA, Session: sess1, Task: task1, Origin: flow.OriginNeverMet, Units: []ids.ItemID{unit1, unit2},
				Since: at(1), Order: 1, Dependency: dependsOn(projA, unit1, unitB).Dependency,
			},
			{Project: projA, Session: sess1, Task: task1, Origin: flow.OriginQuestion, Since: at(2), Order: 2},
		},
		Mailbox:    []flow.MailboxEntry{{Project: projA, Session: sess1, Kind: flow.MailboxLanded, Since: at(3)}},
		Dispatcher: []flow.DispatcherEntry{{Project: projA, Kind: flow.DispatcherCollation, Since: at(4)}},
	})
	r.flow.SetQueues(projB, flow.QueueView{Architect: []flow.QueueEntry{{
		Project: projB, Session: sess2, Origin: flow.OriginUrgentWaitsRegular, Units: []ids.ItemID{unitB}, Since: at(5), Order: 1,
		Dependency: &flow.DependencyRef{Kind: flow.DependencyKindWait, Project: projB, Waiting: unitB, Counterpart: unit2},
	}}})
	never := reconcile.DependencyRef{
		Kind: reconcile.DependencyKindDependency, Project: projA, Waiting: unit1, Counterpart: unitB, Until: "landed", Blocks: "start",
	}
	first := obj(reconcile.ObjectQueueEntry, projA, string(sess1)+":1")
	want := []reconcile.QueueEntryFact{
		{Object: first, Session: sess1, Item: unit1, Origin: "never-met", Answers: never, Since: at(1)},
		{Object: first, Session: sess1, Item: unit2, Origin: "never-met", Answers: never, Since: at(1)},
		{Object: obj(reconcile.ObjectQueueEntry, projA, string(sess1)+":2"), Session: sess1, Origin: "question", Since: at(2)},
		{
			Object: obj(reconcile.ObjectQueueEntry, projB, string(sess2)+":1"), Session: sess2, Item: unitB, Origin: "urgent-waits-regular",
			Answers: reconcile.DependencyRef{Kind: reconcile.DependencyKindWait, Project: projB, Waiting: unitB, Counterpart: unit2},
			Since:   at(5),
		},
	}
	if got := r.facts().QueueEntries; !reflect.DeepEqual(got, want) {
		t.Errorf("QueueEntries:\n got %+v\nwant %+v", got, want)
	}
}

// TestFlowProjects checks that each project gives its pauses and stops of
// dispatch with its project, its limits, and its unmeetable dependencies with
// the waiting unit.
func TestFlowProjects(t *testing.T) {
	r := newRig(t)
	limits := flow.ReconcileLimits{
		SilentFor: flow.LimitSpec{Fixed: time.Minute}, StopGrace: flow.LimitSpec{Fixed: 2 * time.Minute},
		SegmentBuild: flow.LimitSpec{Multiple: 3, Floor: 3 * time.Minute}, SegmentCheck: flow.LimitSpec{Multiple: 4, Floor: 4 * time.Minute},
		ActionBlocked: flow.LimitSpec{Fixed: 5 * time.Minute}, Retrying: flow.LimitSpec{Fixed: 6 * time.Minute},
		Mismatch: flow.LimitSpec{Fixed: 7 * time.Minute}, PlatformUnreadable: flow.LimitSpec{Fixed: 8 * time.Minute},
	}
	forUnit := dependsOn(projA, unit1, unitB).Dependency
	forWork := &flow.DependencyRef{Kind: flow.DependencyKindDependency, Project: projA, Waiting: work1, Counterpart: unit1, Until: "completed", Blocks: "start"}
	r.flow.SetProjects([]flow.ProjectView{
		{
			Project: projA, Policy: flow.Policy{Limits: limits},
			Pauses: []flow.Period{{Start: at(1), End: ptr(at(2))}, {Start: at(3)}},
			DispatchStops: []flow.DispatchStopView{
				{Reason: flow.DispatchStopLoginExpired, Since: at(4), End: ptr(at(5)), RetryAt: ptr(at(6))},
				{Reason: flow.DispatchStopSandboxBackend, Since: at(7)},
			},
			Unmeetable: []flow.UnmeetableView{{Ref: *forUnit, Since: at(8)}, {Ref: *forWork, Since: at(9)}},
		},
		{Project: projB, Policy: flow.Policy{Limits: flow.ReconcileLimits{SilentFor: flow.LimitSpec{Fixed: 10 * time.Minute}}}},
	})
	f := r.facts()
	wantPauses := []reconcile.PauseFact{{Project: projA, Since: at(1), End: ptr(at(2))}, {Project: projA, Since: at(3)}}
	if !reflect.DeepEqual(f.Pauses, wantPauses) {
		t.Errorf("Pauses:\n got %+v\nwant %+v", f.Pauses, wantPauses)
	}
	wantStops := []reconcile.DispatchStopFact{
		{Project: projA, Reason: reconcile.CauseLoginExpired, Since: at(4), End: ptr(at(5))},
		{Project: projA, Reason: reconcile.CauseSandboxBackend, Since: at(7)},
	}
	if !reflect.DeepEqual(f.DispatchStops, wantStops) {
		t.Errorf("DispatchStops:\n got %+v\nwant %+v", f.DispatchStops, wantStops)
	}
	wantLimits := map[ids.ProjectID]reconcile.Limits{
		projA: {
			SilentFor: reconcile.LimitSpec{Fixed: time.Minute}, StopGrace: reconcile.LimitSpec{Fixed: 2 * time.Minute},
			SegmentBuild: reconcile.LimitSpec{Multiple: 3, Floor: 3 * time.Minute}, SegmentCheck: reconcile.LimitSpec{Multiple: 4, Floor: 4 * time.Minute},
			ActionBlocked: reconcile.LimitSpec{Fixed: 5 * time.Minute}, Retrying: reconcile.LimitSpec{Fixed: 6 * time.Minute},
			Mismatch: reconcile.LimitSpec{Fixed: 7 * time.Minute}, PlatformUnreadable: reconcile.LimitSpec{Fixed: 8 * time.Minute},
		},
		projB: {SilentFor: reconcile.LimitSpec{Fixed: 10 * time.Minute}},
	}
	if !reflect.DeepEqual(f.Limits, wantLimits) {
		t.Errorf("Limits:\n got %+v\nwant %+v", f.Limits, wantLimits)
	}
	wantUnmeetable := []reconcile.UnmeetableFact{
		{Ref: reconcile.DependencyRef{
			Kind: reconcile.DependencyKindDependency, Project: projA, Waiting: unit1, Counterpart: unitB, Until: "landed", Blocks: "start",
		}, Since: at(8), Unit: unit1},
		{Ref: reconcile.DependencyRef{
			Kind: reconcile.DependencyKindDependency, Project: projA, Waiting: work1, Counterpart: unit1, Until: "completed", Blocks: "start",
		}, Since: at(9), Unit: unit2},
	}
	if !reflect.DeepEqual(f.Unmeetable, wantUnmeetable) {
		t.Errorf("Unmeetable:\n got %+v\nwant %+v", f.Unmeetable, wantUnmeetable)
	}

	t.Run("waiting task", func(t *testing.T) {
		r := newRig(t)
		dep := flow.DependencyRef{Kind: flow.DependencyKindDependency, Project: projA, Waiting: task1, Counterpart: unitB, Until: "landed", Blocks: "start"}
		r.flow.SetProjects([]flow.ProjectView{{Project: projA, Unmeetable: []flow.UnmeetableView{{Ref: dep, Since: at(1)}}}})
		r.refused(string(projA), string(task1))
	})
	t.Run("unknown stop reason", func(t *testing.T) {
		r := newRig(t)
		r.flow.SetProjects([]flow.ProjectView{{Project: projA, DispatchStops: []flow.DispatchStopView{{Reason: "disk-full", Since: at(1)}}}})
		r.refused(string(projA), "disk-full")
	})
}

// TestFlowPositions checks that each project's positions in the ledger, agent,
// train and external sources are passed on, a project without a position in a
// source being absent from it.
func TestFlowPositions(t *testing.T) {
	r := newRig(t)
	r.flow.SetPositions(flow.Positions{
		Projects: map[ids.ProjectID]map[flow.InputSource]uint64{
			projA: {flow.SourceLedger: 1, flow.SourceAgent: 2, flow.SourceTrain: 3, flow.SourceExternal: 4, flow.SourceOwn: 9},
			projB: {flow.SourceLedger: 5},
		},
		Assistant: 7,
	})
	want := reconcile.ProcessingPositions{
		Ledger:   reconcile.Positions{projA: 1, projB: 5},
		Agent:    reconcile.Positions{projA: 2},
		Train:    reconcile.Positions{projA: 3},
		External: reconcile.Positions{projA: 4},
	}
	if got := r.facts().Positions; !reflect.DeepEqual(got, want) {
		t.Errorf("Positions:\n got %+v\nwant %+v", got, want)
	}
}

// TestFlowCounterpartProject checks that an item waited for in another project
// carries that project, read from the ledger.
func TestFlowCounterpartProject(t *testing.T) {
	r := newRig(t)
	v := unitView(projA, unit1, flow.UnitAwaitingStart, at(0))
	v.Waits = []flow.WaitRecord{dependsOn(projA, unit1, unitB)}
	r.flow.SetItems([]flow.ItemView{v})
	want := []reconcile.WaitFact{{
		Target: reconcile.WaitTarget{Kind: reconcile.WaitDependency, Object: obj(reconcile.ObjectItem, projB, string(unitB))},
		Since:  at(1),
	}}
	if items := r.facts().Items; len(items) != 1 || !reflect.DeepEqual(items[0].Waits, want) {
		t.Errorf("Items %+v, want one with waits %+v", items, want)
	}
	calls := r.ledger.Calls()
	if len(calls) != 1 || calls[0].Method != "Items" || !reflect.DeepEqual(calls[0].Args, []any{[]ids.ItemID{unitB}}) {
		t.Errorf("ledger calls %+v, want one Items of %s", calls, unitB)
	}
}

// TestFlowRefusesZeroInstants checks that a record whose time a fact needs is
// zero fails the read, naming the record.
func TestFlowRefusesZeroInstants(t *testing.T) {
	unit := ref(flow.ObjectUnit, projA, string(unit1))
	cases := []struct {
		name  string
		setup func(r *rig)
		names []string
	}{
		{"item", func(r *rig) {
			r.flow.SetItems([]flow.ItemView{unitView(projA, unit1, flow.UnitImplementing, time.Time{})})
		}, []string{string(unit1)}},
		{"resume at", func(r *rig) {
			v := unitView(projA, unit1, flow.UnitImplementing, at(0))
			v.NextLook = &time.Time{}
			v.Waits = []flow.WaitRecord{{Edge: flow.EdgeInstant, Cause: flow.CauseResumeAt, Since: at(1)}}
			r.flow.SetItems([]flow.ItemView{v})
		}, []string{string(unit1)}},
		{"action", func(r *rig) {
			r.flow.SetActions([]flow.ActionRecord{{Key: "k-zero", Project: projA, Object: unit}})
		}, []string{"k-zero"}},
		{"retrying action", func(r *rig) {
			r.flow.SetActions([]flow.ActionRecord{{Key: "k-retry", Project: projA, Object: unit, RecordedAt: at(1), Retrying: true}})
		}, []string{"k-retry"}},
		{"queue entry", func(r *rig) {
			r.flow.SetQueues(projA, flow.QueueView{Architect: []flow.QueueEntry{{Project: projA, Session: sess1, Origin: flow.OriginQuestion, Order: 3}}})
		}, []string{string(sess1) + ":3"}},
		{"stall record", func(r *rig) {
			r.flow.SetStalls([]flow.StallRecord{{ID: "stall-zero", Kind: flow.StallImpossible, Project: projA, Object: unit}})
		}, []string{"stall-zero"}},
		{"pause", func(r *rig) {
			r.flow.SetProjects([]flow.ProjectView{{Project: projA, Pauses: []flow.Period{{}}}})
		}, []string{string(projA)}},
		{"dispatch stop", func(r *rig) {
			r.flow.SetProjects([]flow.ProjectView{{Project: projA, DispatchStops: []flow.DispatchStopView{{Reason: flow.DispatchStopUsageLimit}}}})
		}, []string{string(projA), "usage-limit"}},
		{"unmeetable", func(r *rig) {
			r.flow.SetProjects([]flow.ProjectView{{Project: projA, Unmeetable: []flow.UnmeetableView{{Ref: *dependsOn(projA, unit1, unitB).Dependency}}}})
		}, []string{string(projA), string(unit1)}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t)
			c.setup(r)
			r.refused(c.names...)
		})
	}
}

// tenantRecorder is a flowtest.Fake that notes the tenant of the ctx of each
// state query the flow adapters call.
type tenantRecorder struct {
	*flowtest.Fake
	tenants []tenant.ID
}

func (f *tenantRecorder) note(ctx context.Context) {
	id, _ := tenant.FromContext(ctx)
	f.tenants = append(f.tenants, id)
}

func (f *tenantRecorder) Items(ctx context.Context, tx *gorm.DB, q flow.ItemQuery) ([]flow.ItemView, error) {
	f.note(ctx)
	return f.Fake.Items(ctx, tx, q)
}

func (f *tenantRecorder) Actions(ctx context.Context, tx *gorm.DB, q flow.ActionQuery) (flow.ActionPage, error) {
	f.note(ctx)
	return f.Fake.Actions(ctx, tx, q)
}

func (f *tenantRecorder) Stalls(ctx context.Context, tx *gorm.DB, q flow.StallQuery) ([]flow.StallRecord, error) {
	f.note(ctx)
	return f.Fake.Stalls(ctx, tx, q)
}

func (f *tenantRecorder) Projects(ctx context.Context, tx *gorm.DB, p ids.ProjectID) ([]flow.ProjectView, error) {
	f.note(ctx)
	return f.Fake.Projects(ctx, tx, p)
}

func (f *tenantRecorder) Positions(ctx context.Context, tx *gorm.DB) (flow.Positions, error) {
	f.note(ctx)
	return f.Fake.Positions(ctx, tx)
}

func (f *tenantRecorder) Queues(ctx context.Context, tx *gorm.DB, p ids.ProjectID) (flow.QueueView, error) {
	f.note(ctx)
	return f.Fake.Queues(ctx, tx, p)
}

func (f *tenantRecorder) SessionWaits(ctx context.Context, tx *gorm.DB, p ids.ProjectID) ([]flow.SessionWait, error) {
	f.note(ctx)
	return f.Fake.SessionWaits(ctx, tx, p)
}

// TestFlowQueriesUseCallerTx checks that the flow source and the stall source
// run every query of flow and of the ledger in the caller's tx and tenant.
func TestFlowQueriesUseCallerTx(t *testing.T) {
	r := newRig(t)
	rec := &tenantRecorder{Fake: r.flow}
	r.src = newFlowSource(rec, r.ledger)
	r.src.pageSize = 1
	v := unitView(projA, unit1, flow.UnitAwaitingStart, at(0))
	v.Waits = []flow.WaitRecord{dependsOn(projA, unit1, unit2)}
	r.flow.SetItems([]flow.ItemView{v})
	unit := ref(flow.ObjectUnit, projA, string(unit1))
	r.flow.SetActions([]flow.ActionRecord{
		{Key: "k1", Project: projA, Object: unit, RecordedAt: at(1)},
		{Key: "k2", Project: projA, Object: unit, RecordedAt: at(2)},
	})
	r.flow.SetStalls([]flow.StallRecord{{ID: "s1", Kind: flow.StallImpossible, Project: projA, Object: unit, Since: at(3)}})
	r.facts()
	if _, err := newStallSource(rec).Stalls(r.ctx, r.tx); err != nil {
		t.Fatalf("Stalls: %v", err)
	}

	calls := r.flow.Calls()
	var methods []string
	for _, c := range calls {
		if c.TxNil {
			t.Errorf("%s ran without the caller's tx", c.Method)
		}
		methods = append(methods, c.Method)
	}
	slices.Sort(methods)
	want := []string{"Actions", "Actions", "Items", "Positions", "Projects", "Queues", "SessionWaits", "Stalls", "Stalls"}
	if !reflect.DeepEqual(methods, want) {
		t.Errorf("flow calls %q, want %q", methods, want)
	}
	if len(rec.tenants) != len(calls) {
		t.Errorf("%d flow calls noted, want %d", len(rec.tenants), len(calls))
	}
	for i, id := range rec.tenants {
		if id != "tenant-a" {
			t.Errorf("flow call %d ran in tenant %q, want tenant-a", i, id)
		}
	}
	lc := r.ledger.Calls()
	if len(lc) != 1 || lc[0].Tx != r.tx || !reflect.DeepEqual(r.tenants, []tenant.ID{"tenant-a"}) {
		t.Errorf("ledger calls %+v in tenants %q, want one in the caller's tx and tenant-a", lc, r.tenants)
	}
}

// TestFlowErrorsUnchanged checks that the error of a failing query of flow or
// of the ledger reaches the caller unchanged.
func TestFlowErrorsUnchanged(t *testing.T) {
	for _, m := range []string{"Items", "SessionWaits", "Actions", "Queues", "Stalls", "Projects", "Positions"} {
		t.Run(m, func(t *testing.T) {
			r := newRig(t)
			boom := errors.New("flow failed")
			r.flow.FailMethod(m, boom)
			if _, err := r.src.Facts(r.ctx, r.tx); !errors.Is(err, boom) {
				t.Errorf("Facts: %v, want %v", err, boom)
			}
		})
	}
	t.Run("ledger Items", func(t *testing.T) {
		r := newRig(t)
		boom := errors.New("ledger failed")
		r.ledger.ItemsFunc = func(context.Context, *gorm.DB, []ids.ItemID) ([]ledger.Item, error) { return nil, boom }
		v := unitView(projA, unit1, flow.UnitAwaitingStart, at(0))
		v.Waits = []flow.WaitRecord{dependsOn(projA, unit1, unit2)}
		r.flow.SetItems([]flow.ItemView{v})
		if _, err := r.src.Facts(r.ctx, r.tx); !errors.Is(err, boom) {
			t.Errorf("Facts: %v, want %v", err, boom)
		}
	})
	t.Run("stall source", func(t *testing.T) {
		r := newRig(t)
		boom := errors.New("flow failed")
		r.flow.FailMethod("Stalls", boom)
		if _, err := newStallSource(r.flow).Stalls(r.ctx, r.tx); !errors.Is(err, boom) {
			t.Errorf("Stalls: %v, want %v", err, boom)
		}
	})
}
