package executor_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/executor"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storefake"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storetest"
)

const (
	timerTenant   tenant.ID     = "tenant-one"
	timerProjectA ids.ProjectID = "00000000-0000-4000-8000-00000000000a"
	timerProjectB ids.ProjectID = "00000000-0000-4000-8000-00000000000b"
)

var (
	timerOnProject = store.Object{Kind: string(core.ObjectProject)}
	timerOnUnit    = store.Object{Kind: string(core.ObjectUnit), ID: "unit-1"}
)

// timerFixture is the real store on a fresh database, a manual clock, a
// recording line waker and a tenant context whose logger writes to logs.
type timerFixture struct {
	store *store.Store
	clock *clocktest.Manual
	lines *timerWaker
	logs  *bytes.Buffer
	ctx   context.Context
}

func newTimerFixture(t *testing.T) *timerFixture {
	t.Helper()
	s, err := store.New(store.Config{DB: storetest.Open(t), Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	logs := new(bytes.Buffer)
	ctx := log.WithLogger(t.Context(), slog.New(slog.NewJSONHandler(logs, nil)))
	return &timerFixture{
		store: s,
		clock: clocktest.New(time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)),
		lines: new(timerWaker),
		logs:  logs,
		ctx:   tenanttest.Enter(t, ctx, timerTenant),
	}
}

func timerOf(project ids.ProjectID, key string, kind core.InputKind, object store.Object, due time.Time) store.Timer {
	return store.Timer{Project: project, Key: key, Kind: string(kind), Object: object, DueAt: due, CreatedAt: due.Add(-time.Hour)}
}

func (f *timerFixture) arm(t *testing.T, timers ...store.Timer) {
	t.Helper()
	err := f.store.Transact(f.ctx, func(ctx context.Context, tx *gorm.DB) error {
		for _, tm := range timers {
			if err := f.store.PutTimer(ctx, tx, tm); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("arming timers: %v", err)
	}
}

func (f *timerFixture) fire(t *testing.T) {
	t.Helper()
	if err := executor.FireTimers(f.ctx, f.store, f.lines, f.clock.Now()); err != nil {
		t.Fatalf("FireTimers: %v", err)
	}
}

// firedText is one input as the tests compare it.
func firedText(kind, identity string, at time.Time, p core.TimerInput) string {
	return fmt.Sprintf("%s %s at %s: key %s, object %s/%s, due %s, payload %q", kind, identity,
		at.UTC().Format(time.RFC3339Nano), p.Key, p.Object.Kind, p.Object.ID, p.Due.UTC().Format(time.RFC3339Nano), string(p.Payload))
}

// fired is the input tm must become when it fires at at.
func fired(tm store.Timer, at time.Time) string {
	return firedText(tm.Kind, tm.Key+"@"+tm.DueAt.UTC().Format(time.RFC3339Nano), at, core.TimerInput{
		Key:     tm.Key,
		Object:  core.ObjectRef{Kind: core.ObjectKind(tm.Object.Kind), ID: tm.Object.ID},
		Due:     tm.DueAt,
		Payload: tm.Payload,
	})
}

func (f *timerFixture) wantFired(t *testing.T, project ids.ProjectID, want ...string) {
	t.Helper()
	ins, err := f.store.Inputs(f.ctx, nil, project, 0, 100)
	if err != nil {
		t.Fatalf("Inputs(%s): %v", project, err)
	}
	var got []string
	for _, in := range ins {
		var p core.TimerInput
		if err := json.Unmarshal(in.Payload, &p); err != nil {
			t.Fatalf("input %d of %s: payload %s: %v", in.Seq, project, in.Payload, err)
		}
		got = append(got, firedText(in.Kind, in.Identity, in.At, p))
	}
	if !slices.Equal(got, want) {
		t.Errorf("inputs of %s:\n got %q\nwant %q", project, got, want)
	}
}

func (f *timerFixture) wantTimers(t *testing.T, want ...string) {
	t.Helper()
	timers, err := f.store.Timers(f.ctx, nil, store.TimerFilter{})
	if err != nil {
		t.Fatalf("Timers: %v", err)
	}
	var got []string
	for _, tm := range timers {
		got = append(got, string(tm.Project)+"/"+tm.Key)
	}
	if !slices.Equal(got, want) {
		t.Errorf("timers left: %q, want %q", got, want)
	}
}

func (f *timerFixture) wantWakes(t *testing.T, projects ...ids.ProjectID) {
	t.Helper()
	var want []timerWake
	for _, p := range projects {
		want = append(want, timerWake{tenant: timerTenant, project: p})
	}
	got := slices.Clone(f.lines.got)
	slices.SortFunc(got, func(a, b timerWake) int { return strings.Compare(string(a.project), string(b.project)) })
	if !slices.Equal(got, want) {
		t.Errorf("wakes: %+v, want %+v", got, want)
	}
}

// timerWake is one call of LineWaker.Wake: the tenant of its ctx and the
// project.
type timerWake struct {
	tenant  tenant.ID
	project ids.ProjectID
}

// timerWaker records the wakes of the processing lines.
type timerWaker struct{ got []timerWake }

func (w *timerWaker) Wake(ctx context.Context, project ids.ProjectID) {
	id, _ := tenant.FromContext(ctx)
	w.got = append(w.got, timerWake{tenant: id, project: project})
}

// timerTxLog is a store.Repository that counts transactions and records the
// transaction of each input added and each timer deleted, per project.
type timerTxLog struct {
	store.Repository
	transacts int
	writes    map[ids.ProjectID][]*gorm.DB
}

func (r *timerTxLog) Transact(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) error {
	r.transacts++
	return r.Repository.Transact(ctx, fn)
}

func (r *timerTxLog) AddInput(ctx context.Context, tx *gorm.DB, in store.Input) (store.Input, bool, error) {
	r.writes[in.Project] = append(r.writes[in.Project], tx)
	return r.Repository.AddInput(ctx, tx, in)
}

func (r *timerTxLog) DeleteTimer(ctx context.Context, tx *gorm.DB, project ids.ProjectID, key string) (bool, error) {
	r.writes[project] = append(r.writes[project], tx)
	return r.Repository.DeleteTimer(ctx, tx, project, key)
}

func TestTimersBecomeInputs(t *testing.T) {
	f := newTimerFixture(t)
	now := f.clock.Now()
	revisit := timerOf(timerProjectA, "revisit-unit-1", core.InputTimerRevisit, timerOnUnit, now.Add(-time.Minute))
	fetch := timerOf(timerProjectA, "fetch-main", core.InputTimerFetchTargetBranch, timerOnProject, now)
	fetch.Payload = json.RawMessage(`{"branch":"main"}`)
	idle := timerOf(timerProjectA, "sandbox-idle", core.InputTimerSandboxIdle, timerOnProject, now.Add(time.Minute))
	expired := timerOf(timerProjectB, "records-expired", core.InputTimerActionRecordsExpired, timerOnProject, now.Add(-time.Second))
	f.arm(t, revisit, fetch, idle, expired)
	repo := &timerTxLog{Repository: f.store, writes: map[ids.ProjectID][]*gorm.DB{}}

	if err := executor.FireTimers(f.ctx, repo, f.lines, now); err != nil {
		t.Fatalf("FireTimers: %v", err)
	}

	f.wantFired(t, timerProjectA, fired(revisit, now), fired(fetch, now))
	f.wantFired(t, timerProjectB, fired(expired, now))
	f.wantTimers(t, string(timerProjectA)+"/sandbox-idle")
	f.wantWakes(t, timerProjectA, timerProjectB)
	if repo.transacts != 2 {
		t.Errorf("transactions: %d, want one per project with due timers", repo.transacts)
	}
	a, b := repo.writes[timerProjectA], repo.writes[timerProjectB]
	oneTx := func(txs []*gorm.DB) bool { return len(slices.Compact(slices.Clone(txs))) == 1 }
	if len(a) != 4 || len(b) != 2 || !oneTx(a) || !oneTx(b) || a[0] == b[0] {
		t.Errorf("writes: %d of project A (one transaction: %t), %d of project B (%t); "+
			"want 4 and 2, each project's in its own one transaction", len(a), oneTx(a), len(b), oneTx(b))
	}
}

func TestTimerRefiredWithSameKey(t *testing.T) {
	f := newTimerFixture(t)
	first := timerOf(timerProjectA, "fetch-main", core.InputTimerFetchTargetBranch, timerOnProject, f.clock.Now())
	f.arm(t, first)
	f.fire(t)
	firstAt := f.clock.Now()

	f.clock.Advance(time.Hour)
	again := first
	again.DueAt = f.clock.Now()
	f.arm(t, again)
	f.fire(t)

	f.wantFired(t, timerProjectA, fired(first, firstAt), fired(again, f.clock.Now()))
	f.wantTimers(t)
	f.wantWakes(t, timerProjectA, timerProjectA)
}

func TestInvalidTimerDropped(t *testing.T) {
	f := newTimerFixture(t)
	now := f.clock.Now()
	valid := timerOf(timerProjectA, "revisit-unit-1", core.InputTimerRevisit, timerOnUnit, now)
	retired := timerOf(timerProjectA, "action-retry", core.InputKind("timer-action-retry"), timerOnUnit, now)
	notTimer := timerOf(timerProjectA, "action-result", core.InputActionResult, timerOnUnit, now)
	noID := timerOf(timerProjectB, "revisit-nothing", core.InputTimerRevisit, store.Object{Kind: string(core.ObjectUnit)}, now)
	f.arm(t, valid, retired, notTimer, noID)

	f.fire(t)

	f.wantFired(t, timerProjectA, fired(valid, now))
	f.wantFired(t, timerProjectB)
	f.wantTimers(t)
	f.wantWakes(t, timerProjectA)
	var got []string
	for line := range strings.Lines(f.logs.String()) {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log record %q: %v", line, err)
		}
		got = append(got, fmt.Sprintf("%v %v %v", rec["class"], rec["project"], rec["key"]))
	}
	slices.Sort(got)
	a, b := string(timerProjectA), string(timerProjectB)
	want := []string{"invalid " + a + " action-result", "invalid " + a + " action-retry", "invalid " + b + " revisit-nothing"}
	if !slices.Equal(got, want) {
		t.Errorf("log records (class project key):\n got %q\nwant %q", got, want)
	}
}

func TestTimerFiringFailure(t *testing.T) {
	f := newTimerFixture(t)
	now := f.clock.Now()
	first := timerOf(timerProjectA, "revisit-unit-1", core.InputTimerRevisit, timerOnUnit, now.Add(-time.Minute))
	next := timerOf(timerProjectB, "fetch-main", core.InputTimerFetchTargetBranch, timerOnProject, now)
	f.arm(t, first, next)
	failing := storefake.NewFailing(f.store)
	const injected = "open /var/lib/deepflow/flow.db: permission denied"
	failing.Fail("AddInput", errors.New(injected), 1)

	err := executor.FireTimers(f.ctx, failing, f.lines, now)

	if err == nil || strings.Contains(err.Error(), "/var/lib") || strings.Contains(err.Error(), "permission") ||
		!strings.Contains(err.Error(), "class failed") || !strings.Contains(err.Error(), string(timerProjectA)) {
		t.Errorf("FireTimers error %v; want fixed text naming project A and class failed, nothing of %q", err, injected)
	}
	f.wantFired(t, timerProjectA)
	f.wantFired(t, timerProjectB, fired(next, now))
	f.wantTimers(t, string(timerProjectA)+"/revisit-unit-1")
	f.wantWakes(t, timerProjectB)
}
