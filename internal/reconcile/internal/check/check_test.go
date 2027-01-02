package check_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtest"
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

// grace is the sandbox grace of every rig.
const grace = 10 * time.Minute

// hostPath stands for a host path in the text of a lower module's error; no
// log record may carry it.
const hostPath = "/srv/deepflow/tenants/tenant-a/state"

// effects traces, in order, the saves, stall calls and destroys of a rig's
// checks; a call named in fail returns that error after it is traced, and
// after, when set, runs on each call once it is traced.
type effects struct {
	calls []string
	fail  map[string]error
	after func(call string)
}

func (e *effects) call(format string, args ...any) error {
	c := fmt.Sprintf(format, args...)
	e.calls = append(e.calls, c)
	if e.after != nil {
		e.after(c)
	}
	return e.fail[c]
}

func (e *effects) ProposeStall(_ context.Context, run ids.RunID, s reconcile.Situation) error {
	return e.call("propose %s %s", run, s)
}

func (e *effects) ClearStall(_ context.Context, run ids.RunID, s reconcile.Situation) error {
	return e.call("clear %s %s", run, s)
}

// destroyer is the fake sandbox backend with Destroy traced in effects.
type destroyer struct {
	*reconciletest.FakeSandboxes
	effects *effects
}

func (d destroyer) Destroy(_ context.Context, id ids.SandboxID) error {
	return d.effects.call("destroy %s", id)
}

// recordingStore is the real store with its SaveCheck calls counted and
// traced, failing with saveErr when that is set.
type recordingStore struct {
	*store.Store
	effects *effects
	saves   int
	saveErr error
}

func (s *recordingStore) SaveCheck(ctx context.Context, r store.CheckResult) error {
	s.saves++
	if err := s.effects.call("save"); err != nil {
		return err
	}
	if s.saveErr != nil {
		return s.saveErr
	}
	return s.Store.SaveCheck(ctx, r)
}

// rig is a checker of tenant-a over the real store on SQLite, with fake
// sources, a manual clock at t0 and its log in logs.
type rig struct {
	ctx       context.Context
	logs      *bytes.Buffer
	clock     *clocktest.Manual
	store     *recordingStore
	effects   effects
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
	handle := dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true, Log: t}, catalog.Module(), module).DB()
	logs := &bytes.Buffer{}
	ctx := log.WithLogger(tenanttest.Enter(t, context.Background(), "tenant-a"), slog.New(slog.NewJSONHandler(logs, nil)))
	r := &rig{ctx: ctx, logs: logs, clock: clocktest.New(t0)}
	s, err := store.New(store.Config{DB: handle, Seq: changeseq.New(), Stalls: &r.stalls, Clock: r.clock})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	r.store = &recordingStore{Store: s, effects: &r.effects}
	collector, err := reconcile.NewCollector(reconcile.CollectorConfig{
		DB: handle, Flow: &r.flow, Ledger: &r.ledger, Agent: &r.agent, Train: &r.train,
		External: &r.external, Sandboxes: &r.sandboxes, Periods: s, Clock: r.clock,
		Interval: 5 * time.Minute, DefaultLimits: limits,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	r.checker, err = check.New(check.Config{
		Collector: collector, Store: r.store, Sink: &r.effects,
		Sandboxes: destroyer{FakeSandboxes: &r.sandboxes, effects: &r.effects}, Grace: grace,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r
}

// records returns the rig's log records without their time.
func (r *rig) records(t *testing.T) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.Lines(r.logs.String()) {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		delete(rec, slog.TimeKey)
		out = append(out, rec)
	}
	return out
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

// TestNewCheckerRequiresFields checks that New names every missing field and
// a grace that is not positive.
func TestNewCheckerRequiresFields(t *testing.T) {
	_, err := check.New(check.Config{})
	for _, name := range []string{"Collector", "Store", "Sink", "Sandboxes", "Grace"} {
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("New of an empty config: %v, want an error naming %s", err, name)
		}
	}
	_, err = check.New(check.Config{
		Collector: &reconcile.Collector{}, Store: &recordingStore{}, Sink: &effects{},
		Sandboxes: &reconciletest.FakeSandboxes{}, Grace: -time.Minute,
	})
	if err == nil || !strings.Contains(err.Error(), "Grace") {
		t.Errorf("New with a negative grace: %v, want an error naming Grace", err)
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

// silentRun is a run of p1 that started at start and has had no output.
func silentRun(id string, start time.Time) reconcile.RunFact {
	return reconcile.RunFact{ID: ids.RunID(id), Project: p1, Session: "s1", StartedAt: start}
}

// runStall is flow's record of the run under the key that of makes.
func runStall(t *testing.T, of func(ids.RunID) (reconcile.CauseKey, error), run string, since time.Time) reconcile.StallFact {
	t.Helper()
	o := reconcile.Object{Project: p1, Kind: reconcile.ObjectRun, ID: run}
	return reconcile.StallFact{
		Key: key(t)(of(ids.RunID(run))), Object: o, Since: since,
		Affected: []reconcile.Affected{{Object: o, Since: since}},
	}
}

// afterSaveRig is a rig whose check proposes r1 and r2, clears r3 and
// destroys sb1 and sb2.
func afterSaveRig(t *testing.T) *rig {
	t.Helper()
	r := newRig(t)
	quiet := silentRun("r3", at(-120))
	quiet.LastOutputAt = ptr(at(-5))
	r.agent.Result.Runs = []reconcile.RunFact{silentRun("r1", at(-120)), silentRun("r2", at(-120)), quiet}
	r.stall(runStall(t, reconcile.RunSilentKey, "r3", at(-30)))
	r.sandboxes.Sandboxes = []reconcile.SandboxFact{
		{ID: "sb1", State: reconcile.SandboxRecordDestroyed, DestroyedAt: ptr(at(-60))},
		{ID: "sb2", State: reconcile.SandboxRecordDestroyed, DestroyedAt: ptr(at(-60))},
	}
	return r
}

// TestCheckOrderAndFailure checks that stalled runs go to flow and leftover
// sandboxes are destroyed only after a successful save, in that order, and
// that a failing call is logged without stopping the others or failing the
// check.
func TestCheckOrderAndFailure(t *testing.T) {
	all := []string{
		"save", "propose r1 no-output", "propose r2 no-output", "clear r3 no-output", "destroy sb1", "destroy sb2",
	}

	t.Run("order", func(t *testing.T) {
		r := afterSaveRig(t)
		r.check(t)
		if !slices.Equal(r.effects.calls, all) {
			t.Errorf("calls:\n got %q\nwant %q", r.effects.calls, all)
		}
	})

	for _, tc := range []struct {
		name  string
		fail  func(*rig)
		calls []string
	}{
		{"collector fails", func(r *rig) { r.flow.Err = errors.New("flow is down") }, nil},
		{"save fails", func(r *rig) { r.store.saveErr = errors.New("save refused") }, []string{"save"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := afterSaveRig(t)
			tc.fail(r)
			if err := r.checker.Check(r.ctx); err == nil {
				t.Fatal("Check succeeded, want an error")
			}
			if !slices.Equal(r.effects.calls, tc.calls) {
				t.Errorf("calls %q, want %q", r.effects.calls, tc.calls)
			}
		})
	}

	t.Run("failed calls", func(t *testing.T) {
		r := afterSaveRig(t)
		r.effects.fail = map[string]error{
			"propose r1 no-output": errors.New("proposal refused"),
			"clear r3 no-output":   errors.New("clearing refused"),
			"destroy sb1":          errors.New("destroy refused"),
		}
		if err := r.checker.Check(r.ctx); err != nil {
			t.Fatalf("Check: %v, want nil", err)
		}
		if !slices.Equal(r.effects.calls, all) {
			t.Errorf("calls:\n got %q\nwant %q", r.effects.calls, all)
		}
		const msg = "reconcile check: a call after saving failed"
		want := []map[string]any{
			{
				"level": "WARN", "msg": msg, "step": "proposing a stalled run",
				"run": "r1", "situation": "no-output", "error": "failed",
			},
			{
				"level": "WARN", "msg": msg, "step": "clearing a stalled run",
				"run": "r3", "situation": "no-output", "error": "failed",
			},
			{"level": "WARN", "msg": msg, "step": "destroying a leftover sandbox", "sandbox": "sb1", "error": "failed"},
		}
		if got := r.records(t); !reflect.DeepEqual(got, want) {
			t.Errorf("log records:\n got %v\nwant %v", got, want)
		}
	})
}

// TestCheckLogsNoErrorText checks that a failed call after saving is logged
// with the class of its error, never with the error's text.
func TestCheckLogsNoErrorText(t *testing.T) {
	r := afterSaveRig(t)
	r.effects.fail = map[string]error{
		"propose r1 no-output": fmt.Errorf("open %s/r1: permission denied", hostPath),
		"destroy sb1": fmt.Errorf("%w: dial unix %s/backend.sock: connection refused",
			reconcile.ErrSandboxBackendUnreachable, hostPath),
	}
	if err := r.checker.Check(r.ctx); err != nil {
		t.Fatalf("Check: %v, want nil", err)
	}
	if strings.Contains(r.logs.String(), hostPath) {
		t.Errorf("the log carries the error text %q:\n%s", hostPath, r.logs)
	}
	var classes []any
	for _, rec := range r.records(t) {
		classes = append(classes, rec["error"])
	}
	if want := []any{"failed", "sandbox backend unreachable"}; !reflect.DeepEqual(classes, want) {
		t.Errorf("error attributes %v, want %v", classes, want)
	}
}

// TestCheckLogsNothingAfterContextEnds checks that a call after saving that
// fails once the check's context has ended, as when the runner stops during
// the check, leaves no log record, while one that failed before is logged.
func TestCheckLogsNothingAfterContextEnds(t *testing.T) {
	r := afterSaveRig(t)
	ctx, cancel := context.WithCancel(r.ctx)
	defer cancel()
	r.effects.after = func(call string) {
		if call == "propose r2 no-output" {
			cancel()
		}
	}
	r.effects.fail = map[string]error{
		"propose r1 no-output": errors.New("proposal refused"),
		"propose r2 no-output": context.Canceled,
		"clear r3 no-output":   context.Canceled,
		"destroy sb1":          errors.New("destroy refused"),
	}
	if err := r.checker.Check(ctx); err != nil {
		t.Fatalf("Check: %v, want nil", err)
	}
	want := []map[string]any{{
		"level": "WARN", "msg": "reconcile check: a call after saving failed", "step": "proposing a stalled run",
		"run": "r1", "situation": "no-output", "error": "failed",
	}}
	if got := r.records(t); !reflect.DeepEqual(got, want) {
		t.Errorf("log records:\n got %v\nwant %v", got, want)
	}
}

// TestReportStalledRuns checks which runs a check proposes to flow as stalled
// and which of flow's records of stalled runs it clears.
func TestReportStalledRuns(t *testing.T) {
	r := newRig(t)
	notStopping := func(id string) reconcile.RunFact {
		f := silentRun(id, at(-120))
		f.LastOutputAt, f.StopSentAt = ptr(at(-1)), ptr(at(-90))
		return f
	}
	quiet := silentRun("r3", at(-120))
	quiet.LastOutputAt = ptr(at(-5))
	r.agent.Result.Runs = []reconcile.RunFact{
		silentRun("r1", at(-120)), notStopping("r2"), quiet, silentRun("r4", at(-120)), notStopping("r5"),
	}
	r.stall(runStall(t, reconcile.RunSilentKey, "r3", at(-30)))
	r.stall(runStall(t, reconcile.RunSilentKey, "r4", at(-50)))
	r.stall(runStall(t, reconcile.RunNotStoppingKey, "r5", at(-20)))

	r.check(t)

	want := []string{"save", "propose r1 no-output", "propose r2 not-stopping", "clear r3 no-output"}
	if !slices.Equal(r.effects.calls, want) {
		t.Errorf("calls:\n got %q\nwant %q", r.effects.calls, want)
	}
}
