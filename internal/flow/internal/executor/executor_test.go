package executor_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/executor"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storefake"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

// TestNewConfig checks the defaults New accepts and that it names every
// invalid field.
func TestNewConfig(t *testing.T) {
	valid := executor.Config{
		Repo: storefake.NewFailing(nil), Handlers: &core.Handlers{}, Lines: &rigLines{}, Snapshots: &rigLoader{},
		Ledger: &porttest.Ledger{}, Tenants: &rigRoster{},
	}
	if _, err := executor.New(valid); err != nil {
		t.Errorf("New with the zero numbers: %v", err)
	}
	above := valid
	above.RetryMin = 20 * time.Minute
	if _, err := executor.New(above); !errors.Is(err, executor.ErrInvalid) || !strings.Contains(err.Error(), "RetryMin is above RetryMax") {
		t.Errorf("New with RetryMin above the default RetryMax: %v", err)
	}
	_, err := executor.New(executor.Config{Parallel: -1, RetryMin: -1, RetryMax: -1, DefaultActionRetries: -1})
	if !errors.Is(err, executor.ErrInvalid) {
		t.Fatalf("New with every field invalid: %v, want ErrInvalid", err)
	}
	for _, field := range []string{"Repo", "Handlers", "Lines", "Snapshots", "Ledger", "Tenants", "Parallel", "RetryMin", "RetryMax", "DefaultActionRetries"} {
		if !strings.Contains(err.Error(), field) {
			t.Errorf("error %q does not name %s", err, field)
		}
	}
}

// TestRetryRunsAtNextTryAt checks that an action that failed runs again when
// the clock reaches its NextTryAt, not before.
func TestRetryRunsAtNextTryAt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		h := r.handler(core.ActionCloseUnitIssue)
		h.outcomes = []core.ActionOutcome{{Status: core.StatusFailed}, rigDone}
		a := rigAction(core.ActionCloseUnitIssue, "unit-1")
		r.record(r.ctx, a)
		start := r.clock.Now()
		r.start()

		next := r.get(a.Key).NextTryAt
		if next == nil || !next.Equal(start.Add(rigRetryMin)) || !slices.ContainsFunc(r.clock.Deadlines(), next.Equal) {
			t.Fatalf("NextTryAt %v, clock armed at %v; want %v", next, r.clock.Deadlines(), start.Add(rigRetryMin))
		}
		r.clock.Advance(rigRetryMin - time.Nanosecond)
		synctest.Wait()
		if n := len(h.called()); n != 1 {
			t.Errorf("executions before NextTryAt: %d, want 1", n)
		}
		r.clock.Advance(time.Nanosecond)
		synctest.Wait()
		key := string(a.Key)
		r.wantResults(key+"#1 failed", key+"#2 done")
	})
}

// TestRetryLimitEndsAction checks that the counted failures of an action end
// its automatic execution at the project's limit, leaving it unfinished.
func TestRetryLimitEndsAction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		err := r.store.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error {
			return r.store.PutPolicy(ctx, tx, store.Policy{Project: rigProject, Document: json.RawMessage(`{"Loops":{"ActionRetries":1}}`)})
		})
		if err != nil {
			t.Fatalf("PutPolicy: %v", err)
		}
		h := r.handler(core.ActionCloseUnitIssue)
		h.outcomes = []core.ActionOutcome{{Status: core.StatusFailed, Detail: "refused"}}
		a := rigAction(core.ActionCloseUnitIssue, "unit-1")
		r.record(r.ctx, a)
		r.start()
		r.at(a.Key)
		r.clock.Advance(time.Hour)
		synctest.Wait()

		if n := len(h.called()); n != 2 {
			t.Errorf("executions: %d, want 2", n)
		}
		if s := r.get(a.Key); s.Status != "retry-limit" || s.Counted != 2 || s.NextTryAt != nil || s.FinishedAt != nil {
			t.Errorf("record: %+v; want retry-limit, Counted 2, no retry, unfinished", s)
		}
		key := string(a.Key)
		r.wantResults(key+"#1 failed refused", key+"#2 retry-limit refused")
	})
}

// TestPlaceReleaseAfterSessionEnd checks that a done end-session lets the
// head of the place queue run at once, that a head ending neither done nor
// without a place passes the place on, and that a later waiter keeps
// waiting. The head is a priority unit's session start, or the longest
// waiting one when the priorities cannot be read.
func TestPlaceReleaseAfterSessionEnd(t *testing.T) {
	for _, c := range []struct {
		name     string
		readFail bool
		want     []string
	}{
		{"priority first", false, []string{"unit-2", "unit-1"}},
		{"priorities unread", true, []string{"unit-1", "unit-2"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { placeRelease(t, c.readFail, c.want) })
		})
	}
}

func placeRelease(t *testing.T, readFail bool, want []string) {
	r := newRig(t)
	r.ledger.UnitsFunc = func(_ context.Context, _ *gorm.DB, units []ids.ItemID) ([]port.UnitValues, error) {
		if readFail {
			return nil, errors.New("ledger: /var/lib/deepflow/ledger.db is locked")
		}
		var vs []port.UnitValues
		for _, u := range units {
			p := port.PriorityNormal
			if u == "unit-2" {
				p = port.PriorityHigh
			}
			vs = append(vs, port.UnitValues{ID: u, Priority: p})
		}
		return vs, nil
	}
	ends := r.handler(core.ActionEndSession)
	starts := r.handler(core.ActionStartEngineer)
	starts.outcomes = []core.ActionOutcome{{Status: core.StatusFailed}, rigDone}
	end := rigAction(core.ActionEndSession, "session-1")
	now := r.clock.Now()
	later := now.Add(time.Hour)
	for i, unit := range []string{"unit-1", "unit-2", "unit-3"} {
		a := rigAction(core.ActionStartEngineer, unit)
		r.record(r.ctx, a)
		since := now.Add(-time.Duration(3-i) * time.Minute)
		r.put(a.Key, func(s *store.Action) {
			s.Status, s.Tries, s.NextTryAt, s.FirstFailureAt = string(core.StatusNoSandboxPlace), 1, &later, &since
		})
	}
	r.record(r.ctx, end)
	r.start()

	if got := ends.keys(); !slices.Equal(got, []ids.IdempotencyKey{end.Key}) {
		t.Errorf("end-session executions %v, want %s", got, end.Key)
	}
	var wantKeys []ids.IdempotencyKey
	for _, unit := range want {
		wantKeys = append(wantKeys, rigAction(core.ActionStartEngineer, unit).Key)
	}
	if got := starts.keys(); !slices.Equal(got, wantKeys) {
		t.Errorf("session starts %v, want %v", got, wantKeys)
	}
	calls := r.ledger.Calls()
	if len(calls) == 0 || slices.ContainsFunc(calls, func(c porttest.Call) bool { return c.Method != "Units" || c.Tx != nil }) {
		t.Errorf("ledger calls %+v, want Units outside a transaction", calls)
	}
	recs := r.logs.records(t, "flow executor: reading the priorities of the waiting units failed; ordering them by waiting time")
	if readFail && (len(recs) == 0 || recs[0]["class"] != "failed") || !readFail && len(recs) != 0 {
		t.Errorf("records of the failed priority read %v, want one with its class when it fails", recs)
	}
	if strings.Contains(r.logs.String(), "/var/lib") {
		t.Errorf("the log carries the ledger's text:\n%s", r.logs.String())
	}
}

// TestTrainOperationsSerialised checks that a release on the train recorded
// after a hold on the same unit is not executed until the hold is done.
func TestTrainOperationsSerialised(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		holds := r.handler(core.ActionHoldOnTrain)
		holds.gate = make(chan core.ActionOutcome)
		releases := r.handler(core.ActionReleaseOnTrain)
		hold := rigAction(core.ActionHoldOnTrain, "unit-1")
		release := rigAction(core.ActionReleaseOnTrain, "unit-1")
		r.record(r.ctx, hold, release)
		r.start()

		holds.gate <- core.ActionOutcome{Status: core.StatusFailed}
		synctest.Wait()
		r.at(hold.Key)
		if n := len(releases.called()); n != 0 {
			t.Fatalf("release executed %d times while the hold is not done", n)
		}
		holds.gate <- rigDone
		synctest.Wait()
		if got := releases.keys(); !slices.Equal(got, []ids.IdempotencyKey{release.Key}) {
			t.Errorf("release executions %v after the hold is done, want one", got)
		}
		h, rel := string(hold.Key), string(release.Key)
		r.wantResults(h+"#1 failed", h+"#2 done", rel+"#1 done")
	})
}

// TestParallelExecutions checks that actions on different objects run at
// the same time, at most Parallel at once.
func TestParallelExecutions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, func(c *executor.Config) { c.Parallel = 2 })
		h := r.handler(core.ActionCloseUnitIssue)
		h.gate = make(chan core.ActionOutcome)
		a1, a2, a3 := rigAction(core.ActionCloseUnitIssue, "unit-1"), rigAction(core.ActionCloseUnitIssue, "unit-2"),
			rigAction(core.ActionCloseUnitIssue, "unit-3")
		r.record(r.ctx, a1, a2, a3)
		r.start()

		if got := sortedKeys(h.keys()...); !slices.Equal(got, sortedKeys(a1.Key, a2.Key)) {
			t.Fatalf("running at once %v, want the two oldest", got)
		}
		h.gate <- rigDone
		synctest.Wait()
		if got := h.keys(); len(got) != 3 || got[2] != a3.Key {
			t.Fatalf("executions %v, want the third started once one ended", got)
		}
		h.gate <- rigDone
		h.gate <- rigDone
		synctest.Wait()
		if got := r.results(); len(got) != 3 {
			t.Errorf("results %q, want three", got)
		}
	})
}

// TestTimersFiredByLoop checks that a run turns a due timer into an input
// and arms the clock at the next timer.
func TestTimersFiredByLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		now := r.clock.Now()
		first := store.Timer{
			Project: rigProject, Key: "revisit-unit-1", Kind: string(core.InputTimerRevisit),
			Object: store.Object{Kind: string(core.ObjectUnit), ID: "unit-1"}, DueAt: now, CreatedAt: now,
		}
		second := first
		second.Key, second.DueAt = "revisit-unit-2", now.Add(time.Hour)
		err := r.store.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error {
			return errors.Join(r.store.PutTimer(ctx, tx, first), r.store.PutTimer(ctx, tx, second))
		})
		if err != nil {
			t.Fatalf("PutTimer: %v", err)
		}
		identities := func() []string {
			ins, err := r.store.Inputs(r.ctx, nil, rigProject, 0, 10)
			if err != nil {
				t.Fatalf("Inputs: %v", err)
			}
			var got []string
			for _, in := range ins {
				got = append(got, in.Identity)
			}
			return got
		}
		id := func(tm store.Timer) string { return core.TimerInput{Key: tm.Key, Due: tm.DueAt}.Identity() }
		r.start()

		if got := identities(); !slices.Equal(got, []string{id(first)}) {
			t.Errorf("inputs %q, want the due timer's", got)
		}
		if !slices.ContainsFunc(r.clock.Deadlines(), second.DueAt.Equal) {
			t.Errorf("clock armed at %v, want %v", r.clock.Deadlines(), second.DueAt)
		}
		r.clock.Advance(time.Hour)
		synctest.Wait()
		if got := identities(); !slices.Equal(got, []string{id(first), id(second)}) {
			t.Errorf("inputs %q, want both timers'", got)
		}
	})
}

// TestLoopErrorCarriesNoText checks that the error a failed run returns to
// speed's loop carries a class and nothing of the store's text.
func TestLoopErrorCarriesNoText(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.repo.Fail("Actions", errors.New("open /var/lib/deepflow/flow.db: disk I/O error"), 0)
		r.start()

		recs := r.logs.records(t, "loop: a run failed")
		if len(recs) == 0 {
			t.Fatalf("no failed run logged:\n%s", r.logs.String())
		}
		if msg, _ := recs[0]["error"].(string); !strings.Contains(msg, "class failed") {
			t.Errorf("run error %q, want a class", msg)
		}
		if logs := r.logs.String(); strings.Contains(logs, "/var/lib") || strings.Contains(logs, "disk I/O") {
			t.Errorf("the log carries the store's text:\n%s", logs)
		}
	})
}

// TestLogsGoToStartContextLogger checks that an execution's log record goes
// to the logger of Start's context, with the tenant.
func TestLogsGoToStartContextLogger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.handler(core.ActionCloseUnitIssue)
		a := rigAction(core.ActionCloseUnitIssue, "unit-1")
		r.record(r.ctx, a)
		r.start()

		recs := r.logs.records(t, "flow executor: recorded an action outcome")
		if len(recs) != 1 {
			t.Fatalf("outcome records %v, want one", recs)
		}
		want := map[string]any{
			"tenant_id": string(rigTenant), "kind": string(a.Kind), "project": string(rigProject),
			"key": string(a.Key), "status": "done", "tries": float64(1), "cause": "",
		}
		for k, v := range want {
			if recs[0][k] != v {
				t.Errorf("record's %s = %v, want %v", k, recs[0][k], v)
			}
		}
	})
}

// TestTenantsFromRoster checks that a run executes the actions of every
// tenant the roster lists except the deleted ones, each in its tenant.
func TestTenantsFromRoster(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.roster.tenants = []tenant.Tenant{{ID: rigTenant}, {ID: "tenant-two"}, {ID: "tenant-gone", Status: tenant.StatusDeleted}}
		h := r.handler(core.ActionCloseUnitIssue)
		for _, tn := range r.roster.tenants {
			r.record(tenanttest.Enter(t, context.Background(), tn.ID), rigAction(core.ActionCloseUnitIssue, "unit-1"))
		}
		r.start()

		var got []tenant.ID
		for _, c := range h.called() {
			got = append(got, c.tenant)
		}
		if slices.Sort(got); !slices.Equal(got, []tenant.ID{rigTenant, "tenant-two"}) {
			t.Errorf("executed in tenants %v, want %s and tenant-two", got, rigTenant)
		}
	})
}

// TestQuiescent checks that the executor is quiescent only when no execution
// runs and the clock is not due to wake it.
func TestQuiescent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		h := r.handler(core.ActionCloseUnitIssue)
		h.gate = make(chan core.ActionOutcome)
		a := rigAction(core.ActionCloseUnitIssue, "unit-1")
		r.record(r.ctx, a)
		if !r.exec.Quiescent() {
			t.Errorf("not quiescent before Start")
		}
		r.start()
		if r.exec.Quiescent() {
			t.Errorf("quiescent while an execution runs")
		}
		h.gate <- core.ActionOutcome{Status: core.StatusFailed}
		synctest.Wait()
		if !r.exec.Quiescent() {
			t.Errorf("not quiescent while waiting for the retry")
		}
		r.clock.Advance(rigRetryMin)
		synctest.Wait()
		if r.exec.Quiescent() {
			t.Errorf("quiescent while the retry runs")
		}
		h.gate <- rigDone
		synctest.Wait()
		if !r.exec.Quiescent() {
			t.Errorf("not quiescent after the retry")
		}
	})
}
