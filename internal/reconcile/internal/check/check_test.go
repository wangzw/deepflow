package check_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/internal/check"
	"github.com/wangzw/deepflow/internal/reconcile/internal/store"
	"github.com/wangzw/deepflow/internal/reconcile/migrations"
	"github.com/wangzw/deepflow/internal/reconcile/reconciletest"
)

const p1 ids.ProjectID = "p1"

var t0 = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

func at(minutes int) time.Time { return t0.Add(time.Duration(minutes) * time.Minute) }

func ptr[T any](v T) *T { return &v }

func item(id string) reconcile.Object {
	return reconcile.Object{Project: p1, Kind: reconcile.ObjectItem, ID: id}
}

func wait(kind reconcile.WaitTargetKind, o reconcile.Object, since time.Time) reconcile.WaitFact {
	return reconcile.WaitFact{Target: reconcile.WaitTarget{Kind: kind, Object: o}, Since: since}
}

func flowUnit(id string, waits ...reconcile.WaitFact) reconcile.FlowItem {
	return reconcile.FlowItem{Object: item(id), Kind: reconcile.ItemUnit, State: "developing", Since: at(-60), Waits: waits}
}

func openUnit(id string, since time.Time) reconcile.OpenItemFact {
	return reconcile.OpenItemFact{Object: item(id), State: "developing", Since: since, Type: reconcile.ItemUnit}
}

func action(id, unit string, created time.Time, needsPlatform bool) reconcile.FlowAction {
	return reconcile.FlowAction{ID: id, Item: item(unit), CreatedAt: created, NeedsPlatform: needsPlatform}
}

func platformUnreadable(start time.Time, end *time.Time) reconcile.Period {
	return reconcile.Period{
		Kind:  reconcile.PeriodPlatformUnreadable,
		Scope: reconcile.Object{Project: p1, Kind: reconcile.ObjectProject}, Start: start, End: end,
	}
}

func key(t *testing.T) func(reconcile.CauseKey, error) reconcile.CauseKey {
	return func(k reconcile.CauseKey, err error) reconcile.CauseKey {
		t.Helper()
		if err != nil {
			t.Fatalf("building a key: %v", err)
		}
		return k
	}
}

func fixed(d time.Duration) reconcile.LimitSpec { return reconcile.LimitSpec{Fixed: d} }

// limits are the service default of every rig; ActionBlocked is the short one.
var limits = reconcile.Limits{
	SilentFor: fixed(time.Hour), StopGrace: fixed(time.Hour), SegmentBuild: fixed(time.Hour),
	SegmentCheck: fixed(time.Hour), ActionBlocked: fixed(10 * time.Minute), Retrying: fixed(time.Hour),
	Mismatch: fixed(time.Hour), PlatformUnreadable: fixed(time.Hour),
}

// recordingStore is the real store with its SaveCheck calls counted, failing
// with saveErr when that is set.
type recordingStore struct {
	*store.Store
	saves   int
	saveErr error
}

func (s *recordingStore) SaveCheck(ctx context.Context, r store.CheckResult) error {
	s.saves++
	if s.saveErr != nil {
		return s.saveErr
	}
	return s.Store.SaveCheck(ctx, r)
}

// rig is a checker of tenant-a over the real store on SQLite, with fake
// sources and a manual clock at t0.
type rig struct {
	ctx       context.Context
	clock     *clocktest.Manual
	store     *recordingStore
	stalls    reconciletest.FakeStallSource
	flow      reconciletest.FakeFlow
	ledger    reconciletest.FakeLedger
	agent     reconciletest.FakeAgent
	train     reconciletest.FakeTrain
	external  reconciletest.FakeExternal
	sandboxes reconciletest.FakeSandboxes
	checker   *check.Checker
}

func newRig(t *testing.T) *rig {
	t.Helper()
	module := core.Module{Name: reconcile.ModuleName, Resources: []any{db.Migrations{FS: migrations.FS}}}
	handle := sqlitetest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true, Log: t}, catalog.Module(), module).DB()
	r := &rig{ctx: tenanttest.Enter(t, context.Background(), "tenant-a"), clock: clocktest.New(t0)}
	s, err := store.New(store.Config{DB: handle, Seq: changeseq.New(), Stalls: &r.stalls, Clock: r.clock})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	r.store = &recordingStore{Store: s}
	collector, err := reconcile.NewCollector(reconcile.CollectorConfig{
		DB: handle, Flow: &r.flow, Ledger: &r.ledger, Agent: &r.agent, Train: &r.train,
		External: &r.external, Sandboxes: &r.sandboxes, Periods: s, Clock: r.clock,
		Interval: 5 * time.Minute, DefaultLimits: limits,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	if r.checker, err = check.New(check.Config{Collector: collector, Store: r.store}); err != nil {
		t.Fatalf("New: %v", err)
	}
	return r
}

func (r *rig) check(t *testing.T) {
	t.Helper()
	if err := r.checker.Check(r.ctx); err != nil {
		t.Fatalf("Check: %v", err)
	}
}

// stall gives f to the collector and to the store alike.
func (r *rig) stall(f reconcile.StallFact) {
	r.flow.Result.Stalls = append(r.flow.Result.Stalls, f)
	r.stalls.Result = append(r.stalls.Result, f)
}

func (r *rig) seedOpen(t *testing.T, instant time.Time, p reconcile.Period) {
	t.Helper()
	if err := r.store.Store.SaveCheck(r.ctx, store.CheckResult{At: instant, Opened: []reconcile.Period{p}}); err != nil {
		t.Fatalf("seeding a check: %v", err)
	}
}

type stored struct {
	current reconcile.CurrentAnomalies
	waiting reconcile.WaitingUnits
	records reconcile.RecordPage
	periods []reconcile.Period
}

func (r *rig) stored(t *testing.T) stored {
	t.Helper()
	var out stored
	var err error
	if out.current, err = r.store.Current(r.ctx, nil); err != nil {
		t.Fatalf("Current: %v", err)
	}
	if out.waiting, err = r.store.WaitingUnits(r.ctx, nil); err != nil {
		t.Fatalf("WaitingUnits: %v", err)
	}
	if out.records, err = r.store.Records(r.ctx, nil, reconcile.RecordQuery{Limit: 100}); err != nil {
		t.Fatalf("Records: %v", err)
	}
	if out.periods, err = r.store.Periods(r.ctx, nil, time.Time{}); err != nil {
		t.Fatalf("Periods: %v", err)
	}
	return out
}

func (s stored) anomaly(k reconcile.CauseKey) (reconcile.Anomaly, bool) {
	i := slices.IndexFunc(s.current.Anomalies, func(a reconcile.Anomaly) bool { return a.Key == k })
	if i < 0 {
		return reconcile.Anomaly{}, false
	}
	return s.current.Anomalies[i], true
}

func sources(list []reconcile.Anomaly) map[reconcile.CauseKey]reconcile.Source {
	m := map[reconcile.CauseKey]reconcile.Source{}
	for _, a := range list {
		m[a.Key] = a.Source
	}
	return m
}

// TestNewCheckerRequiresFields checks that New names every missing field.
func TestNewCheckerRequiresFields(t *testing.T) {
	_, err := check.New(check.Config{})
	if err == nil || !strings.Contains(err.Error(), "Collector") || !strings.Contains(err.Error(), "Store") {
		t.Errorf("New of an empty config: %v, want an error naming Collector and Store", err)
	}
}

// TestCheckSavesResult checks that one check stores the synthesized anomalies
// of every judge, the stall records composed with them, the waiting units of
// the chase, the Snapshot's Now as the check time and the tracked periods.
func TestCheckSavesResult(t *testing.T) {
	r := newRig(t)
	k := key(t)
	r.seedOpen(t, at(-120), platformUnreadable(at(-180), nil))
	session := reconcile.Object{Project: p1, Kind: reconcile.ObjectSession, ID: "s1"}
	queue := wait(reconcile.WaitSessionQueue, session, at(-40))
	report := reconcile.Object{Project: p1, Kind: reconcile.ObjectReport, ID: "r1"}
	stallKey := k(reconcile.StallKey("report", "r1"))
	r.flow.Result.Items = []reconcile.FlowItem{
		flowUnit("u1"),
		flowUnit("u3", wait(reconcile.WaitDependency, item("u4"), at(-50))),
		flowUnit("u4", wait(reconcile.WaitDependency, item("u3"), at(-50))),
		flowUnit("u5", queue),
	}
	r.flow.Result.Actions = []reconcile.FlowAction{action("a1", "u1", at(-60), false)}
	r.ledger.Result.Open = []reconcile.OpenItemFact{openUnit("u2", at(-90)), openUnit("u5", at(-80))}
	r.agent.Result.Sessions = []reconcile.SessionFact{{Object: session, Kind: "engineer", State: "idle"}}
	r.stall(reconcile.StallFact{
		Key: stallKey, Object: report, Since: at(-30),
		Affected: []reconcile.Affected{{Object: report, Since: at(-30)}},
	})
	r.external.Result.Projects = []reconcile.ExternalProjectFact{
		{Project: p1, LastSuccessAt: ptr(at(-10)), LastRoundOK: true},
	}
	r.sandboxes.Unreachable = true

	r.check(t)

	got := r.stored(t)
	want := map[reconcile.CauseKey]reconcile.Source{
		k(reconcile.ActionPendingKey("a1")):                 reconcile.SourceReconcile,
		k(reconcile.ItemUnexplainedKey("u2")):               reconcile.SourceReconcile,
		k(reconcile.ItemUnexplainedKey("u5")):               reconcile.SourceReconcile,
		k(reconcile.WaitCycleKey([]ids.ItemID{"u3", "u4"})): reconcile.SourceReconcile,
		stallKey: reconcile.SourceStallRecord,
	}
	if s := sources(got.current.Anomalies); !reflect.DeepEqual(s, want) {
		t.Errorf("anomalies by source:\n got %v\nwant %v", s, want)
	}
	dead, _ := got.anomaly(k(reconcile.ItemUnexplainedKey("u5")))
	wantDead := []reconcile.Affected{{Object: item("u5"), Waiting: []reconcile.WaitFact{queue}, Since: at(-80)}}
	if !reflect.DeepEqual(dead.Affected, wantDead) {
		t.Errorf("dead-end anomaly affects:\n got %+v\nwant %+v", dead.Affected, wantDead)
	}
	if !got.current.CheckedAt.Equal(t0) || !got.waiting.CheckedAt.Equal(t0) {
		t.Errorf("check time: current %v, waiting units %v, want %v", got.current.CheckedAt, got.waiting.CheckedAt, t0)
	}
	var units []string
	for _, u := range got.waiting.Units {
		units = append(units, u.Unit.ID)
	}
	if want := []string{"u1", "u3", "u4", "u5"}; !slices.Equal(units, want) {
		t.Errorf("waiting units %v, want %v", units, want)
	}
	wantPeriods := []reconcile.Period{
		platformUnreadable(at(-180), ptr(at(-10))),
		{Kind: reconcile.PeriodSandboxBackendUnreachable, Start: t0},
	}
	if !reflect.DeepEqual(got.periods, wantPeriods) {
		t.Errorf("periods:\n got %+v\nwant %+v", got.periods, wantPeriods)
	}
}

// TestCheckInstantIncreases checks that a check after the clock was set back
// takes the previous check's instant plus one nanosecond, and that a period
// the first check closed and the second reopens is stored.
func TestCheckInstantIncreases(t *testing.T) {
	r := newRig(t)
	r.seedOpen(t, at(-120), platformUnreadable(at(-180), nil))
	r.external.Result.Projects = []reconcile.ExternalProjectFact{{Project: p1, LastRoundOK: true}}
	r.check(t)
	if got := r.stored(t).current.CheckedAt; !got.Equal(t0) {
		t.Fatalf("first check time %v, want %v", got, t0)
	}

	r.clock.Set(at(-30))
	r.external.Result.Projects = []reconcile.ExternalProjectFact{{Project: p1, Failure: reconcile.PlatformUnreadable}}
	r.check(t)

	got := r.stored(t)
	next := t0.Add(time.Nanosecond)
	if !got.current.CheckedAt.Equal(next) {
		t.Errorf("second check time %v, want %v", got.current.CheckedAt, next)
	}
	want := []reconcile.Period{platformUnreadable(at(-180), ptr(t0)), platformUnreadable(next, nil)}
	if !reflect.DeepEqual(got.periods, want) {
		t.Errorf("periods:\n got %+v\nwant %+v", got.periods, want)
	}
}

// TestCheckMergesTrackedPeriods checks that the period a check opens already
// counts in that check: an action that needs the platform, blocked past its
// limit in wall time but within the time the platform could be read, is not
// reported, while the same wait of an action that does not need it is.
func TestCheckMergesTrackedPeriods(t *testing.T) {
	r := newRig(t)
	k := key(t)
	r.external.Result.Projects = []reconcile.ExternalProjectFact{
		{Project: p1, LastSuccessAt: ptr(at(-30)), Failure: reconcile.PlatformUnreadable},
	}
	r.flow.Result.Actions = []reconcile.FlowAction{
		action("a1", "u1", at(-20), true),
		action("a2", "u2", at(-20), false),
	}

	r.check(t)

	got := sources(r.stored(t).current.Anomalies)
	want := map[reconcile.CauseKey]reconcile.Source{k(reconcile.ActionPendingKey("a2")): reconcile.SourceReconcile}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("anomalies %v, want %v", got, want)
	}
}

// TestCheckKeepsFirstSinceOfOnReadAnomalies checks that an anomaly reported
// on read keeps the Since of the first check that found it.
func TestCheckKeepsFirstSinceOfOnReadAnomalies(t *testing.T) {
	r := newRig(t)
	k := key(t)(reconcile.ItemUnexplainedKey("u2"))
	r.ledger.Result.Open = []reconcile.OpenItemFact{openUnit("u2", at(-90))}
	r.check(t)
	r.clock.Advance(5 * time.Minute)
	r.check(t)

	got := r.stored(t)
	a, ok := got.anomaly(k)
	if !ok || !a.Since.Equal(t0) || !got.current.CheckedAt.Equal(at(5)) {
		t.Errorf("after two checks: %s found %v since %v, checked at %v; want since %v, checked at %v",
			k, ok, a.Since, got.current.CheckedAt, t0, at(5))
	}
}

// TestCheckChasesDirectWaits checks that the chase follows the waits that
// DirectWaits derives from ledger facts, and exempts managed items from
// cycles.
func TestCheckChasesDirectWaits(t *testing.T) {
	k := key(t)
	cycle := k(reconcile.WaitCycleKey([]ids.ItemID{"u1", "u2"}))
	setup := func(t *testing.T) *rig {
		r := newRig(t)
		r.flow.Result.Items = []reconcile.FlowItem{
			flowUnit("u1", wait(reconcile.WaitDependency, item("u2"), at(-30))),
			flowUnit("u2"),
		}
		r.ledger.Result.Holds = []reconcile.HoldFact{{Project: p1, Item: "u2", Counterpart: ptr(ids.ItemID("u1")), At: at(-20)}}
		return r
	}

	t.Run("hold counterpart closes the cycle", func(t *testing.T) {
		r := setup(t)
		r.check(t)
		if _, ok := r.stored(t).anomaly(cycle); !ok {
			t.Errorf("%s not reported", cycle)
		}
	})
	t.Run("managed item on the cycle", func(t *testing.T) {
		r := setup(t)
		r.flow.Result.Actions = []reconcile.FlowAction{action("a1", "u2", at(-1), false)}
		r.check(t)
		if a, ok := r.stored(t).anomaly(cycle); ok {
			t.Errorf("%s reported: %+v", cycle, a)
		}
	})
}

// TestCheckFailureKeepsStore checks that a check failing in the collector, in
// a judge or in saving returns an error naming the step and leaves the store
// as the previous check left it.
func TestCheckFailureKeepsStore(t *testing.T) {
	down := errors.New("flow is down")
	refused := errors.New("save refused")
	cases := []struct {
		name  string
		step  string
		cause error
		fail  func(*rig)
		saves int
	}{
		{"collector", "collecting the snapshot", down, func(r *rig) { r.flow.Err = down }, 0},
		{"judge", "judging the rows reported on read", reconcile.ErrInvalidCauseKey, func(r *rig) {
			r.ledger.Result.Open = append(r.ledger.Result.Open, openUnit("bad id", at(-5)))
		}, 0},
		{"save", "saving the result", refused, func(r *rig) { r.store.saveErr = refused }, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.flow.Result.Items = []reconcile.FlowItem{flowUnit("u1")}
			r.flow.Result.Actions = []reconcile.FlowAction{action("a1", "u1", at(-60), false)}
			r.ledger.Result.Open = []reconcile.OpenItemFact{openUnit("u2", at(-90))}
			r.check(t)
			before := r.stored(t)

			r.clock.Advance(5 * time.Minute)
			r.flow.Result.Actions = nil
			r.ledger.Result.Open = []reconcile.OpenItemFact{openUnit("u3", at(-1))}
			r.store.saves = 0
			tc.fail(r)
			err := r.checker.Check(r.ctx)
			if !errors.Is(err, tc.cause) || !strings.Contains(err.Error(), tc.step) {
				t.Errorf("Check: %v, want an error naming %q and matching %v", err, tc.step, tc.cause)
			}
			if r.store.saves != tc.saves {
				t.Errorf("SaveCheck called %d times, want %d", r.store.saves, tc.saves)
			}
			if after := r.stored(t); !reflect.DeepEqual(after, before) {
				t.Errorf("store changed:\n got %+v\nwant %+v", after, before)
			}
		})
	}
}
