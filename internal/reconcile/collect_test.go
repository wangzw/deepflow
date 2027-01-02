package reconcile_test

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/reconciletest"
)

// The names under which rig records the calls of the sources.
const (
	callSandboxes         = "sandboxes"
	callFlowFacts         = "flow facts"
	callLedgerFacts       = "ledger facts"
	callAgentFacts        = "agent facts"
	callTrainFacts        = "train facts"
	callExternalFacts     = "external facts"
	callLedgerUnprocessed = "ledger unprocessed"
	callAgentUnprocessed  = "agent unprocessed"
	callTrainUnprocessed  = "train unprocessed"
	callStoredPeriods     = "stored periods"
)

// rig holds the sources of one collector. Every call of a source is recorded
// in calls, with its transaction in txs, and then passed to hook when set.
type rig struct {
	flow      reconciletest.FakeFlow
	ledger    reconciletest.FakeLedger
	agent     reconciletest.FakeAgent
	train     reconciletest.FakeTrain
	external  reconciletest.FakeExternal
	sandboxes reconciletest.FakeSandboxes
	store     storeDouble
	clock     *clocktest.Manual
	// after is passed to Collect as the previous check's instant.
	after time.Time

	calls []string
	txs   map[string]*gorm.DB
	hook  func(call string, tx *gorm.DB)
}

func newRig() *rig {
	return &rig{
		clock: clocktest.New(time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)),
		txs:   make(map[string]*gorm.DB),
	}
}

func (r *rig) called(call string, tx *gorm.DB) {
	r.calls = append(r.calls, call)
	r.txs[call] = tx
	if r.hook != nil {
		r.hook(call, tx)
	}
}

func (r *rig) config(db *gorm.DB) reconcile.CollectorConfig {
	return reconcile.CollectorConfig{
		DB:        db,
		Flow:      flowProbe{&r.flow, r},
		Ledger:    ledgerProbe{&r.ledger, r},
		Agent:     agentProbe{&r.agent, r},
		Train:     trainProbe{&r.train, r},
		External:  externalProbe{&r.external, r},
		Sandboxes: sandboxProbe{&r.sandboxes, r},
		Periods:   storeProbe{&r.store, r},
		Clock:     r.clock,
		Interval:  5 * time.Minute,
	}
}

func (r *rig) collect(t *testing.T, ctx context.Context, db *gorm.DB) (reconcile.Snapshot, error) {
	t.Helper()
	c, err := reconcile.NewCollector(r.config(db))
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	return c.Collect(ctx, r.after)
}

type flowProbe struct {
	*reconciletest.FakeFlow
	r *rig
}

func (p flowProbe) Facts(ctx context.Context, tx *gorm.DB) (reconcile.FlowFacts, error) {
	p.r.called(callFlowFacts, tx)
	return p.FakeFlow.Facts(ctx, tx)
}

type ledgerProbe struct {
	*reconciletest.FakeLedger
	r *rig
}

func (p ledgerProbe) Facts(ctx context.Context, tx *gorm.DB) (reconcile.LedgerFacts, error) {
	p.r.called(callLedgerFacts, tx)
	return p.FakeLedger.Facts(ctx, tx)
}

func (p ledgerProbe) Unprocessed(ctx context.Context, tx *gorm.DB, pos reconcile.Positions) ([]reconcile.Object, error) {
	p.r.called(callLedgerUnprocessed, tx)
	return p.FakeLedger.Unprocessed(ctx, tx, pos)
}

type agentProbe struct {
	*reconciletest.FakeAgent
	r *rig
}

func (p agentProbe) Facts(ctx context.Context, tx *gorm.DB, sandboxes []ids.SandboxID) (reconcile.AgentFacts, error) {
	p.r.called(callAgentFacts, tx)
	return p.FakeAgent.Facts(ctx, tx, sandboxes)
}

func (p agentProbe) Unprocessed(ctx context.Context, tx *gorm.DB, pos reconcile.Positions) ([]reconcile.Object, error) {
	p.r.called(callAgentUnprocessed, tx)
	return p.FakeAgent.Unprocessed(ctx, tx, pos)
}

type trainProbe struct {
	*reconciletest.FakeTrain
	r *rig
}

func (p trainProbe) Facts(ctx context.Context, tx *gorm.DB) (reconcile.TrainFacts, error) {
	p.r.called(callTrainFacts, tx)
	return p.FakeTrain.Facts(ctx, tx)
}

func (p trainProbe) Unprocessed(ctx context.Context, tx *gorm.DB, pos reconcile.Positions) ([]reconcile.Object, error) {
	p.r.called(callTrainUnprocessed, tx)
	return p.FakeTrain.Unprocessed(ctx, tx, pos)
}

type externalProbe struct {
	*reconciletest.FakeExternal
	r *rig
}

func (p externalProbe) Facts(ctx context.Context, tx *gorm.DB, changesAfter reconcile.Positions) (reconcile.ExternalFacts, error) {
	p.r.called(callExternalFacts, tx)
	return p.FakeExternal.Facts(ctx, tx, changesAfter)
}

type sandboxProbe struct {
	*reconciletest.FakeSandboxes
	r *rig
}

func (p sandboxProbe) List(ctx context.Context) ([]reconcile.SandboxFact, error) {
	p.r.called(callSandboxes, nil)
	return p.FakeSandboxes.List(ctx)
}

// storeDouble stands in for reconcile's store of its own periods.
type storeDouble struct {
	periods    []reconcile.Period
	periodsErr error
	endedAfter []time.Time
}

type storeProbe struct {
	*storeDouble
	r *rig
}

func (p storeProbe) Periods(_ context.Context, tx *gorm.DB, endedAfter time.Time) ([]reconcile.Period, error) {
	p.r.called(callStoredPeriods, tx)
	p.endedAfter = append(p.endedAfter, endedAfter)
	return p.periods, p.periodsErr
}

func openDB(t *testing.T) *gorm.DB {
	t.Helper()
	return dbtest.Open(t).DB()
}

func ptr(t time.Time) *time.Time { return &t }

// TestCollectSingleReadOnlyTx checks that every read of a collection runs in
// one read-only transaction that is finished when Collect returns, and that
// the sandboxes are listed before it.
func TestCollectSingleReadOnlyTx(t *testing.T) {
	db := dbtest.OpenWith(t, sqlitetest.Options{Log: t}).DB()
	if err := db.Exec("CREATE TABLE reconcile_scratch (id INTEGER PRIMARY KEY)").Error; err != nil {
		t.Fatalf("create table: %v", err)
	}
	r := newRig()
	var writeErr error
	r.hook = func(call string, tx *gorm.DB) {
		if call == callExternalFacts {
			writeErr = tx.Exec("INSERT INTO reconcile_scratch (id) VALUES (1)").Error
		}
	}

	if _, err := r.collect(t, context.Background(), db); err != nil {
		t.Fatalf("Collect: %v", err)
	}

	wantCalls := []string{
		callSandboxes,
		callFlowFacts, callLedgerFacts, callAgentFacts, callTrainFacts, callExternalFacts,
		callLedgerUnprocessed, callAgentUnprocessed, callTrainUnprocessed,
		callStoredPeriods,
	}
	if !reflect.DeepEqual(r.calls, wantCalls) {
		t.Fatalf("calls = %v, want %v", r.calls, wantCalls)
	}
	tx := r.txs[callFlowFacts]
	if tx == nil {
		t.Fatal("flow facts got a nil transaction")
	}
	for _, call := range wantCalls[1:] {
		if r.txs[call] != tx {
			t.Errorf("%s got a transaction other than flow facts'", call)
		}
	}
	for name, txs := range map[string][]*gorm.DB{
		"flow":     r.flow.Txs(),
		"ledger":   r.ledger.Txs(),
		"agent":    r.agent.Txs(),
		"train":    r.train.Txs(),
		"external": r.external.Txs(),
	} {
		for _, got := range txs {
			if got != tx {
				t.Errorf("fake %s recorded a transaction other than flow facts'", name)
			}
		}
	}

	if writeErr == nil {
		t.Error("a write through the collection's transaction succeeded")
	}
	var rows int64
	if err := db.Raw("SELECT COUNT(*) FROM reconcile_scratch").Scan(&rows).Error; err != nil {
		t.Fatalf("count: %v", err)
	}
	if rows != 0 {
		t.Errorf("rows after the refused write = %d, want 0", rows)
	}
	if err := tx.Exec("SELECT 1").Error; !errors.Is(err, sql.ErrTxDone) {
		t.Errorf("statement after Collect returned: err = %v, want %v", err, sql.ErrTxDone)
	}
}

// TestCollectNowBeforeTransaction checks that Snapshot.Now is the clock's
// reading after the sandboxes are listed and before any source is read, in
// UTC and without a monotonic reading.
func TestCollectNowBeforeTransaction(t *testing.T) {
	start := time.Now()
	r := newRig()
	r.clock = clocktest.New(start)
	r.hook = func(call string, _ *gorm.DB) {
		switch call {
		case callSandboxes:
			r.clock.Advance(time.Minute)
		case callFlowFacts:
			r.clock.Advance(time.Hour)
		}
	}

	s, err := r.collect(t, context.Background(), openDB(t))
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if want := start.Add(time.Minute); !s.Now.Equal(want) {
		t.Fatalf("Now = %v, want %v", s.Now, want)
	}
	if s.Now.Location() != time.UTC {
		t.Errorf("Now is in %v, want UTC", s.Now.Location())
	}
	if strings.Contains(s.Now.String(), "m=") {
		t.Errorf("Now %v carries a monotonic reading", s.Now)
	}
}

// TestCollectNowAfterPrevious checks that Now is the later of the clock's
// reading and the previous check's instant plus one nanosecond, in UTC.
func TestCollectNowAfterPrevious(t *testing.T) {
	db := openDB(t)
	clockAt := newRig().clock.Now()
	east := time.FixedZone("east", 3600)
	for _, tc := range []struct {
		name  string
		after time.Time
		want  time.Time
	}{
		{"clock behind", clockAt.Add(time.Minute).In(east), clockAt.Add(time.Minute + time.Nanosecond)},
		{"clock equal", clockAt, clockAt.Add(time.Nanosecond)},
		{"clock ahead", clockAt.Add(-time.Nanosecond), clockAt},
		{"no previous check", time.Time{}, clockAt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig()
			r.after = tc.after
			s, err := r.collect(t, context.Background(), db)
			if err != nil {
				t.Fatalf("Collect: %v", err)
			}
			if !s.Now.Equal(tc.want) {
				t.Errorf("Now = %v, want %v", s.Now, tc.want)
			}
			if s.Now.Location() != time.UTC {
				t.Errorf("Now is in %v, want UTC", s.Now.Location())
			}
		})
	}
}

// TestCollectPassesListedSandboxes checks that the agent source receives the
// ids of the listed sandboxes in id order, and none when the backend cannot be
// reached.
func TestCollectPassesListedSandboxes(t *testing.T) {
	db := openDB(t)
	listed := []reconcile.SandboxFact{
		{ID: "sb-c"},
		{ID: "sb-a", State: reconcile.SandboxRecordValid},
		{ID: "sb-b", State: reconcile.SandboxRecordDestroyed, DestroyedAt: ptr(time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC))},
	}

	r := newRig()
	r.sandboxes.Sandboxes = listed
	if _, err := r.collect(t, context.Background(), db); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if got, want := r.agent.Sandboxes(), [][]ids.SandboxID{{"sb-a", "sb-b", "sb-c"}}; !reflect.DeepEqual(got, want) {
		t.Errorf("agent got sandboxes %v, want %v", got, want)
	}

	r = newRig()
	r.sandboxes.Sandboxes = listed
	r.sandboxes.Unreachable = true
	if _, err := r.collect(t, context.Background(), db); err != nil {
		t.Fatalf("Collect with the backend unreachable: %v", err)
	}
	if got := r.agent.Sandboxes(); len(got) != 1 || len(got[0]) != 0 {
		t.Errorf("agent got sandboxes %v with the backend unreachable, want one call with none", got)
	}
}

// TestCollectPassesExternalPositions checks that the external source receives
// flow's processing positions of external changes, read earlier in the same
// transaction of the same collection.
func TestCollectPassesExternalPositions(t *testing.T) {
	r := newRig()
	c, err := reconcile.NewCollector(r.config(openDB(t)))
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	var want []reconcile.Positions
	for _, external := range []reconcile.Positions{{"p1": 21, "p2": 22}, {"p1": 23}} {
		r.calls, r.txs = nil, make(map[string]*gorm.DB)
		r.flow.Result = reconcile.FlowFacts{Positions: reconcile.ProcessingPositions{
			Ledger:   reconcile.Positions{"p1": 1},
			External: external,
		}}
		want = append(want, external)
		if _, err := c.Collect(context.Background(), time.Time{}); err != nil {
			t.Fatalf("Collect: %v", err)
		}
		flowAt, externalAt := slices.Index(r.calls, callFlowFacts), slices.Index(r.calls, callExternalFacts)
		if flowAt < 0 || externalAt < flowAt {
			t.Errorf("calls = %v, want flow facts before external facts", r.calls)
		}
		if tx := r.txs[callFlowFacts]; tx == nil || r.txs[callExternalFacts] != tx {
			t.Error("external facts were not read in flow facts' transaction")
		}
	}
	if got := r.external.Positions(); !reflect.DeepEqual(got, want) {
		t.Errorf("external got positions %v, want %v", got, want)
	}
}

// TestCollectPlacesFacts checks that the facts of every source, the listed
// sandboxes, the unprocessed items, the interval and the limits reach the
// Snapshot unchanged.
func TestCollectPlacesFacts(t *testing.T) {
	at := time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)
	item := func(p ids.ProjectID, id string) reconcile.Object {
		return reconcile.Object{Project: p, Kind: reconcile.ObjectItem, ID: id}
	}
	r := newRig()
	r.flow.Result = reconcile.FlowFacts{
		Items:   []reconcile.FlowItem{{Object: item("p1", "i1"), State: "developing", Since: at}},
		Actions: []reconcile.FlowAction{{ID: "a1", Item: item("p1", "i1"), CreatedAt: at, NeedsSandbox: true}},
		Positions: reconcile.ProcessingPositions{
			Ledger: reconcile.Positions{"p1": 11},
			Agent:  reconcile.Positions{"p1": 12},
			Train:  reconcile.Positions{"p2": 13},
		},
		Limits: map[ids.ProjectID]reconcile.Limits{
			"p1": {SilentFor: reconcile.LimitSpec{Fixed: time.Hour}},
		},
	}
	r.ledger.Result = reconcile.LedgerFacts{Open: []reconcile.OpenItemFact{{Object: item("p1", "i1"), State: "open", Since: at}}}
	r.ledger.UnprocessedItems = []reconcile.Object{item("p1", "i2")}
	r.agent.Result = reconcile.AgentFacts{Runs: []reconcile.RunFact{{ID: "r1", Project: "p1", StartedAt: at}}}
	r.agent.UnprocessedItems = []reconcile.Object{item("p1", "i1")}
	r.train.Result = reconcile.TrainFacts{
		Segments: []reconcile.SegmentFact{{
			Object:         reconcile.Object{Project: "p2", Kind: reconcile.ObjectMergeSegment, ID: "s1"},
			CheckStartedAt: ptr(at),
		}},
		History: []reconcile.ProjectHistory{{Project: "p2", Build: []time.Duration{time.Minute, 2 * time.Minute}}},
	}
	r.train.UnprocessedItems = []reconcile.Object{item("p2", "i3")}
	r.external.Result = reconcile.ExternalFacts{Projects: []reconcile.ExternalProjectFact{
		{Project: "p1", LastSuccessAt: ptr(at), LastRoundOK: true},
	}}
	r.sandboxes.Sandboxes = []reconcile.SandboxFact{{ID: "sb-b"}, {ID: "sb-a", State: reconcile.SandboxRecordValid}}
	cfg := r.config(openDB(t))
	cfg.DefaultLimits = reconcile.Limits{SilentFor: reconcile.LimitSpec{Fixed: 2 * time.Hour}}
	c, err := reconcile.NewCollector(cfg)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	s, err := c.Collect(context.Background(), time.Time{})
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if !reflect.DeepEqual(s.Flow, r.flow.Result) {
		t.Errorf("Flow = %+v, want %+v", s.Flow, r.flow.Result)
	}
	if !reflect.DeepEqual(s.Ledger, r.ledger.Result) {
		t.Errorf("Ledger = %+v, want %+v", s.Ledger, r.ledger.Result)
	}
	if !reflect.DeepEqual(s.Agent, r.agent.Result) {
		t.Errorf("Agent = %+v, want %+v", s.Agent, r.agent.Result)
	}
	if !reflect.DeepEqual(s.Train, r.train.Result) {
		t.Errorf("Train = %+v, want %+v", s.Train, r.train.Result)
	}
	if !reflect.DeepEqual(s.External, r.external.Result) {
		t.Errorf("External = %+v, want %+v", s.External, r.external.Result)
	}
	if s.Interval != cfg.Interval {
		t.Errorf("Interval = %v, want %v", s.Interval, cfg.Interval)
	}
	wantSandboxes := reconcile.SandboxFacts{
		Sandboxes:        []reconcile.SandboxFact{{ID: "sb-a", State: reconcile.SandboxRecordValid}, {ID: "sb-b"}},
		BackendReachable: true,
	}
	if !reflect.DeepEqual(s.Sandboxes, wantSandboxes) {
		t.Errorf("Sandboxes = %+v, want %+v", s.Sandboxes, wantSandboxes)
	}
	wantUnprocessed := map[ids.ProjectID][]reconcile.Object{
		"p1": {item("p1", "i1"), item("p1", "i2")},
		"p2": {item("p2", "i3")},
	}
	if !reflect.DeepEqual(s.Unprocessed, wantUnprocessed) {
		t.Errorf("Unprocessed = %v, want %v", s.Unprocessed, wantUnprocessed)
	}
	for name, p := range map[string]struct{ got, want []reconcile.Positions }{
		"ledger": {r.ledger.Positions(), []reconcile.Positions{r.flow.Result.Positions.Ledger}},
		"agent":  {r.agent.Positions(), []reconcile.Positions{r.flow.Result.Positions.Agent}},
		"train":  {r.train.Positions(), []reconcile.Positions{r.flow.Result.Positions.Train}},
	} {
		if !reflect.DeepEqual(p.got, p.want) {
			t.Errorf("%s unprocessed got positions %v, want %v", name, p.got, p.want)
		}
	}
	if s.Limits.Default != cfg.DefaultLimits {
		t.Errorf("Limits.Default = %+v, want %+v", s.Limits.Default, cfg.DefaultLimits)
	}
	if !reflect.DeepEqual(s.Limits.Projects, r.flow.Result.Limits) {
		t.Errorf("Limits.Projects = %+v, want %+v", s.Limits.Projects, r.flow.Result.Limits)
	}
	s.Limits.Projects["p9"] = reconcile.Limits{}
	if _, shared := r.flow.Result.Limits["p9"]; shared {
		t.Error("Limits.Projects shares its map with the flow facts")
	}

	r.flow.Result = reconcile.FlowFacts{}
	empty, err := c.Collect(context.Background(), time.Time{})
	if err != nil {
		t.Fatalf("Collect without flow limits: %v", err)
	}
	if empty.Limits.Projects == nil || len(empty.Limits.Projects) != 0 {
		t.Errorf("Limits.Projects without flow limits = %#v, want an empty map", empty.Limits.Projects)
	}
}

// TestCollectReadsStoredPeriods checks that the stored periods are read from
// the earliest start the facts hold and reach the Snapshot unchanged and in
// order.
func TestCollectReadsStoredPeriods(t *testing.T) {
	early := time.Date(2027, 1, 1, 6, 0, 0, 0, time.UTC)
	late := time.Date(2027, 1, 1, 10, 0, 0, 0, time.UTC)
	r := newRig()
	r.agent.Result = reconcile.AgentFacts{Runs: []reconcile.RunFact{{ID: "r1", StartedAt: late, LastOutputAt: ptr(late)}}}
	r.train.Result = reconcile.TrainFacts{Entries: []reconcile.TrainEntryFact{{Since: early}}}
	r.external.Result = reconcile.ExternalFacts{Projects: []reconcile.ExternalProjectFact{{Project: "p1", LastSuccessAt: ptr(late)}}}
	r.store.periods = []reconcile.Period{
		{Kind: reconcile.PeriodServiceNotRunning, Start: early.Add(-time.Hour), End: ptr(early.Add(time.Minute))},
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: reconcile.Object{Project: "p1", Kind: reconcile.ObjectProject}, Start: late},
		{Kind: reconcile.PeriodSandboxBackendUnreachable, Start: early, End: ptr(late)},
	}

	s, err := r.collect(t, context.Background(), openDB(t))
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if want := []time.Time{early}; !reflect.DeepEqual(r.store.endedAfter, want) {
		t.Errorf("endedAfter = %v, want %v", r.store.endedAfter, want)
	}
	if !reflect.DeepEqual(s.Periods, r.store.periods) {
		t.Errorf("Periods = %+v, want %+v", s.Periods, r.store.periods)
	}
}

// TestCollectFailsAsWhole checks that a failure of any step gives the zero
// Snapshot and an error naming the step and reaching the cause, and that an
// unreachable sandbox backend is not a failure.
func TestCollectFailsAsWhole(t *testing.T) {
	db := openDB(t)
	boom := errors.New("boom")
	cases := []struct {
		step   string
		inject func(r *rig, cancel context.CancelFunc)
		want   error
	}{
		{"sandboxes", func(r *rig, _ context.CancelFunc) { r.sandboxes.ListErr = boom }, boom},
		{"read transaction", func(r *rig, cancel context.CancelFunc) {
			r.hook = func(call string, _ *gorm.DB) {
				if call == callSandboxes {
					cancel()
				}
			}
		}, context.Canceled},
		{"flow facts", func(r *rig, _ context.CancelFunc) { r.flow.Err = boom }, boom},
		{"ledger facts", func(r *rig, _ context.CancelFunc) { r.ledger.Err = boom }, boom},
		{"agent facts", func(r *rig, _ context.CancelFunc) { r.agent.Err = boom }, boom},
		{"train facts", func(r *rig, _ context.CancelFunc) { r.train.Err = boom }, boom},
		{"external facts", func(r *rig, _ context.CancelFunc) { r.external.Err = boom }, boom},
		{"ledger unprocessed", func(r *rig, _ context.CancelFunc) { r.ledger.UnprocessedErr = boom }, boom},
		{"agent unprocessed", func(r *rig, _ context.CancelFunc) { r.agent.UnprocessedErr = boom }, boom},
		{"train unprocessed", func(r *rig, _ context.CancelFunc) { r.train.UnprocessedErr = boom }, boom},
		{"stored periods", func(r *rig, _ context.CancelFunc) { r.store.periodsErr = boom }, boom},
	}
	for _, c := range cases {
		t.Run(c.step, func(t *testing.T) {
			r := filledRig()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			c.inject(r, cancel)

			s, err := r.collect(t, ctx, db)
			if !errors.Is(err, c.want) {
				t.Fatalf("err = %v, want one reaching %v", err, c.want)
			}
			if !strings.Contains(err.Error(), c.step) {
				t.Errorf("err %q does not name the step %q", err, c.step)
			}
			if !reflect.DeepEqual(s, reconcile.Snapshot{}) {
				t.Errorf("Snapshot = %+v, want the zero Snapshot", s)
			}
		})
	}

	t.Run("unreachable backend", func(t *testing.T) {
		r := filledRig()
		r.sandboxes.Unreachable = true
		s, err := r.collect(t, context.Background(), db)
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if !reflect.DeepEqual(s.Sandboxes, reconcile.SandboxFacts{}) {
			t.Errorf("Sandboxes = %+v, want unreachable and none", s.Sandboxes)
		}
		if !reflect.DeepEqual(s.Flow, r.flow.Result) {
			t.Errorf("Flow = %+v, want %+v", s.Flow, r.flow.Result)
		}
	})
}

// filledRig returns a rig whose sources all return something, so that a
// half-built Snapshot would not be zero.
func filledRig() *rig {
	at := time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)
	item := reconcile.Object{Project: "p1", Kind: reconcile.ObjectItem, ID: "i1"}
	r := newRig()
	r.flow.Result = reconcile.FlowFacts{Items: []reconcile.FlowItem{{Object: item, Since: at}}}
	r.ledger.Result = reconcile.LedgerFacts{Open: []reconcile.OpenItemFact{{Object: item}}}
	r.ledger.UnprocessedItems = []reconcile.Object{item}
	r.agent.Result = reconcile.AgentFacts{Runs: []reconcile.RunFact{{ID: "r1", StartedAt: at}}}
	r.train.Result = reconcile.TrainFacts{Entries: []reconcile.TrainEntryFact{{Since: at}}}
	r.external.Result = reconcile.ExternalFacts{Projects: []reconcile.ExternalProjectFact{{Project: "p1"}}}
	r.sandboxes.Sandboxes = []reconcile.SandboxFact{{ID: "sb-a"}}
	r.store.periods = []reconcile.Period{{Kind: reconcile.PeriodServiceNotRunning, Start: at}}
	return r
}

// TestNewCollectorRequiresFields checks that NewCollector names every missing
// field and a non-positive interval, and accepts a complete configuration.
func TestNewCollectorRequiresFields(t *testing.T) {
	fields := []string{"DB", "Flow", "Ledger", "Agent", "Train", "External", "Sandboxes", "Periods", "Clock"}
	complete := newRig().config(&gorm.DB{})
	if _, err := reconcile.NewCollector(complete); err != nil {
		t.Fatalf("complete configuration: %v", err)
	}

	_, err := reconcile.NewCollector(reconcile.CollectorConfig{})
	if err == nil {
		t.Fatal("empty configuration accepted")
	}
	for _, f := range append(fields, "Interval") {
		if !strings.Contains(err.Error(), f+" ") {
			t.Errorf("empty configuration: err %q does not name %s", err, f)
		}
	}

	unset := map[string]func(*reconcile.CollectorConfig){
		"DB":        func(c *reconcile.CollectorConfig) { c.DB = nil },
		"Flow":      func(c *reconcile.CollectorConfig) { c.Flow = nil },
		"Ledger":    func(c *reconcile.CollectorConfig) { c.Ledger = nil },
		"Agent":     func(c *reconcile.CollectorConfig) { c.Agent = nil },
		"Train":     func(c *reconcile.CollectorConfig) { c.Train = nil },
		"External":  func(c *reconcile.CollectorConfig) { c.External = nil },
		"Sandboxes": func(c *reconcile.CollectorConfig) { c.Sandboxes = nil },
		"Periods":   func(c *reconcile.CollectorConfig) { c.Periods = nil },
		"Clock":     func(c *reconcile.CollectorConfig) { c.Clock = nil },
	}
	for _, missing := range fields {
		t.Run(missing, func(t *testing.T) {
			cfg := complete
			unset[missing](&cfg)
			c, err := reconcile.NewCollector(cfg)
			if err == nil || c != nil {
				t.Fatalf("got %v, %v; want an error", c, err)
			}
			for _, f := range fields {
				named := strings.Contains(err.Error(), f+" is required")
				if named != (f == missing) {
					t.Errorf("err %q: names %s = %v", err, f, named)
				}
			}
		})
	}

	for _, interval := range []time.Duration{0, -time.Second} {
		cfg := complete
		cfg.Interval = interval
		if _, err := reconcile.NewCollector(cfg); err == nil || !strings.Contains(err.Error(), "Interval") {
			t.Errorf("interval %v: err = %v, want one naming Interval", interval, err)
		}
	}
}
