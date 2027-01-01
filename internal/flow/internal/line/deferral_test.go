package line_test

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/internal/inputs"
	"github.com/wangzw/deepflow/internal/flow/internal/line"
	"github.com/wangzw/deepflow/internal/flow/internal/line/linetest"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

const retryKey = "deferred-input-retry/own/1"

// retry is what a retry timer's payload tells the query about a deferred
// input.
type retry struct {
	Source   flow.InputSource `json:"source"`
	Position int64            `json:"position"`
	Attempts int              `json:"attempts"`
	Delay    time.Duration    `json:"delay"`
}

// deferOwnInput starts lines on a rig whose own input 1 routes to unit,
// whose cell has no rule, and drives its three failures until it is deferred
// and own input 2 is handled.
func deferOwnInput(t *testing.T, r *linesRig) *line.Lines {
	t.Helper()
	r.addPolicy(t, project)
	r.addInputs(t, pauseControl(1), pauseControl(2))
	tries := newCounter()
	r.router.Func = func(_ context.Context, _ *gorm.DB, in core.Input) ([]core.Route, error) {
		if in.Identity != pauseControl(1).Identity {
			return nil, nil
		}
		tries.hit()
		return []core.Route{unitRoute(unitRef, 0)}, nil
	}
	r.loader.Func = func(_ context.Context, _ *gorm.DB, p ids.ProjectID, _ core.Scope, now time.Time) (*core.Snapshot, error) {
		return snapshot(p, now, flow.UnitImplementing), nil
	}
	l := r.start(t)
	for range 2 {
		tries.wait(t, "a try of input 1")
		l.Wake(r.ctx, project)
	}
	r.await(t, "input 2 after the deferral", func() bool { return r.own(t, project) == 2 })
	return l
}

func (r *linesRig) retryTimer(t *testing.T) (store.Timer, retry) {
	t.Helper()
	x := r.timer(t, retryKey)
	if x == nil {
		t.Fatalf("no timer %s", retryKey)
	}
	var p retry
	if err := json.Unmarshal(x.Payload, &p); err != nil {
		t.Fatalf("payload %s: %v", x.Payload, err)
	}
	return *x, p
}

// fire turns the retry timer into its input, as the executor does, and
// wakes the line.
func (r *linesRig) fire(t *testing.T, l *line.Lines) {
	t.Helper()
	x, _ := r.retryTimer(t)
	p := core.TimerInput{Key: x.Key, Object: projectRef, Due: x.DueAt, Payload: x.Payload}
	in := core.Input{Kind: core.InputTimerDeferredInputRetry, Identity: p.Identity(), Project: project, At: x.DueAt, Payload: p}
	err := r.store.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error {
		rec, err := inputs.Encode(in)
		if err == nil {
			_, _, err = r.store.AddInput(ctx, tx, rec)
		}
		if err == nil {
			_, err = r.store.DeleteTimer(ctx, tx, project, x.Key)
		}
		return err
	})
	if err != nil {
		t.Fatalf("firing the retry: %v", err)
	}
	l.Wake(r.ctx, project)
}

// TestFailingInputDeferred checks that an input failing three times in a row
// is deferred in one transaction, with a stall naming the input, the items
// its routes affect and the class, a retry timer carrying its attempts and
// the position past it, and that the inputs after it are handled.
func TestFailingInputDeferred(t *testing.T) {
	r := newLinesRig(t)
	deferOwnInput(t, r)
	st := r.stalls(t, true)
	if len(st) != 1 {
		t.Fatalf("stalls %+v, want one", st)
	}
	got := st[0]
	want := store.Stall{
		Project: project, No: 1, Key: "deferred-input/project//own/1", Kind: string(flow.StallDeferredInput),
		Object:   store.Object{Kind: string(core.ObjectProject)},
		Deferred: &store.InputRef{Source: string(flow.SourceOwn), Project: project, Position: 1, Identity: pauseControl(1).Identity},
		Affected: []ids.ItemID{unit}, Detail: got.Detail, RecordedAt: got.RecordedAt,
	}
	if !reflect.DeepEqual(got, want) || !got.RecordedAt.Equal(stepAt) || !strings.Contains(got.Detail, "3") || !strings.Contains(got.Detail, "no-rule") {
		t.Errorf("stall %+v, want %+v at %v with the count and the class", got, want, stepAt)
	}
	x, p := r.retryTimer(t)
	if x.Kind != string(core.InputTimerDeferredInputRetry) || x.Object.Kind != string(core.ObjectProject) || !x.DueAt.Equal(stepAt.Add(time.Minute)) ||
		p != (retry{Source: flow.SourceOwn, Position: 1, Attempts: 3, Delay: time.Minute}) {
		t.Errorf("retry timer %+v with %+v", x, p)
	}
	r.awaitLog(t, `"msg":"flow line deferred an input"`)
	if logs := r.logs.String(); !strings.Contains(logs, `"source":"own","position":1,"class":"no-rule"`) {
		t.Errorf("no deferral record with source, position and class in:\n%s", logs)
	}
}

// TestDeferredInputRetried checks that the retry of a deferred input handles
// the input in the retry's transaction and clears its stall, and that a
// failed retry moves past the retry and re-arms it with one attempt more and
// the delay doubled up to the maximum.
func TestDeferredInputRetried(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		r := newLinesRig(t)
		l := deferOwnInput(t, r)
		if err := r.rules.Units.Add(testInput, flow.UnitImplementing, core.WhereOwn, row,
			planRule(core.Plan{Row: row, Verdict: core.VerdictApply, Flow: []core.FlowWrite{stepWrite(unit2Ref)}})); err != nil {
			t.Fatalf("Units.Add: %v", err)
		}
		r.fire(t, l)
		r.await(t, "the retry", func() bool { return r.own(t, project) == 3 })
		if st := r.stalls(t, true); len(st) > 0 {
			t.Errorf("stalls %+v after a successful retry", st)
		}
		if w := r.records.Writes(); !reflect.DeepEqual(w, []linetest.Write{stepOf(unit2Ref)}) {
			t.Errorf("records %+v, want input 1's registration", w)
		}
	})
	t.Run("failure", func(t *testing.T) {
		r := newLinesRig(t)
		r.opts.MaxRetryDelay = 3 * time.Minute
		l := deferOwnInput(t, r)
		for i, want := range []retry{
			{Source: flow.SourceOwn, Position: 1, Attempts: 4, Delay: 2 * time.Minute},
			{Source: flow.SourceOwn, Position: 1, Attempts: 5, Delay: 3 * time.Minute},
		} {
			r.fire(t, l)
			r.await(t, "the failed retry", func() bool { return r.own(t, project) == int64(3+i) })
			if x, p := r.retryTimer(t); p != want || !x.DueAt.Equal(stepAt.Add(want.Delay)) {
				t.Errorf("retry %d re-armed at %v with %+v, want %+v", i+1, x.DueAt, p, want)
			}
		}
		if st := r.stalls(t, true); len(st) != 1 {
			t.Errorf("stalls %+v, want the deferral's", st)
		}
	})
}

// retryOf is the input of a retry timer of project due at stepAt whose
// payload is payload.
func retryOf(payload json.RawMessage) core.Input {
	in := coretest.Timer(core.InputTimerDeferredInputRetry, project, stepAt, "deferred-input-retry/own/9", projectRef)
	p := in.Payload.(core.TimerInput)
	p.Payload = payload
	in.Payload = p
	return in
}

// TestDeferredRetryBounded checks that a retry that cannot be handled does
// not hold the line: one whose payload names no deferred input is passed
// with a stall record about it and no retry of its own, and one naming no
// entry the line reads, with no delay, is re-armed no sooner than the first
// retry delay.
func TestDeferredRetryBounded(t *testing.T) {
	t.Run("empty payload", func(t *testing.T) {
		r := newLinesRig(t)
		r.addPolicy(t, project)
		in := retryOf(nil)
		r.addInputs(t, in)
		r.start(t)
		r.await(t, "the line to pass the retry", func() bool { return r.own(t, project) == 1 })
		want := &store.InputRef{Source: string(flow.SourceOwn), Project: project, Position: 1, Identity: in.Identity}
		if st := r.stalls(t, true); len(st) != 1 || st[0].Kind != string(flow.StallDeferredInput) || !reflect.DeepEqual(st[0].Deferred, want) {
			t.Errorf("stalls %+v, want one about the retry %+v", st, want)
		}
		if x := r.timer(t, retryKey); x != nil {
			t.Errorf("retry timer %+v for a retry that names no deferred input", x)
		}
	})
	t.Run("no delay", func(t *testing.T) {
		r := newLinesRig(t)
		r.addPolicy(t, project)
		r.addInputs(t, retryOf(json.RawMessage(`{"source":"","position":0,"attempts":3,"delay":0}`)))
		r.start(t)
		r.await(t, "the failed retry", func() bool { return r.own(t, project) == 1 })
		const key = "deferred-input-retry//0"
		x := r.timer(t, key)
		if x == nil {
			t.Fatalf("no timer %s", key)
		}
		var p retry
		if err := json.Unmarshal(x.Payload, &p); err != nil {
			t.Fatalf("payload %s: %v", x.Payload, err)
		}
		if earliest := stepAt.Add(time.Minute); x.DueAt.Before(earliest) || p.Attempts != 4 {
			t.Errorf("retry re-armed due at %v with %+v, want due no sooner than %v with 4 attempts", x.DueAt, p, earliest)
		}
	})
}

// TestActionRecordsExpire checks that the start-up pass arms a project's
// retention timer when it has none, and that the timer's input has the
// action recorder prune the finished action records older than the policy's
// retention, deleting none itself, prunes the final control results older
// than it and arms the next one an hour on.
func TestActionRecordsExpire(t *testing.T) {
	r := newLinesRig(t)
	r.addPolicy(t, project)
	r.loader.Func = func(_ context.Context, _ *gorm.DB, p ids.ProjectID, _ core.Scope, now time.Time) (*core.Snapshot, error) {
		s := coretest.NewSnapshot(p, now)
		s.ProjectView.Policy.Retention = 24 * time.Hour
		return s, nil
	}
	old, recent := stepAt.Add(-48*time.Hour), stepAt.Add(-time.Hour)
	err := r.store.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error {
		for _, f := range []*time.Time{&old, &recent} {
			key := ids.IdempotencyKey("expire-test:" + f.Format(time.RFC3339))
			a := store.Action{
				Key: key, Project: project, Kind: string(core.ActionComputeChangeSize), Object: store.Object{Kind: string(core.ObjectUnit), ID: string(unit)},
				Status: "done", RecordedAt: *f, FinishedAt: f,
			}
			c := store.ControlResult{ID: key, Project: project, Kind: string(core.InputControlPauseProject), Final: true, CreatedAt: *f, UpdatedAt: *f}
			if _, _, err := r.store.AddAction(ctx, tx, a); err != nil {
				return err
			}
			if _, _, err := r.store.AddControlResult(ctx, tx, c); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("adding records: %v", err)
	}
	l := r.start(t)
	r.await(t, "the retention timer", func() bool { return r.timer(t, "action-records-expired") != nil })
	if x := r.timer(t, "action-records-expired"); x.Kind != string(core.InputTimerActionRecordsExpired) || !x.DueAt.Equal(stepAt.Add(time.Hour)) {
		t.Errorf("retention timer %+v, want one due an hour after the start", x)
	}
	r.clock.Advance(30 * time.Minute)
	r.addInputs(t, coretest.Timer(core.InputTimerActionRecordsExpired, project, r.clock.Now(), "action-records-expired", projectRef))
	l.Wake(r.ctx, project)
	r.await(t, "the retention input", func() bool { return r.own(t, project) == 1 })
	if p := r.actions.Prunes(); len(p) != 1 || p[0].Project != project || !p[0].Before.Equal(r.clock.Now().Add(-24*time.Hour)) {
		t.Errorf("prunes %+v, want one of %s before %v", p, project, r.clock.Now().Add(-24*time.Hour))
	}
	actions, err := r.store.Actions(r.ctx, nil, store.ActionFilter{Projects: []ids.ProjectID{project}})
	if err != nil || len(actions) != 2 {
		t.Errorf("actions %+v, %v; want both, which only the action recorder prunes", actions, err)
	}
	if _, err := r.store.ControlResult(r.ctx, nil, ids.IdempotencyKey("expire-test:"+old.Format(time.RFC3339))); err == nil {
		t.Error("the old control result is kept")
	}
	if _, err := r.store.ControlResult(r.ctx, nil, ids.IdempotencyKey("expire-test:"+recent.Format(time.RFC3339))); err != nil {
		t.Errorf("the recent control result: %v", err)
	}
	if x := r.timer(t, "action-records-expired"); x == nil || !x.DueAt.Equal(r.clock.Now().Add(time.Hour)) {
		t.Errorf("retention timer %+v, want one due an hour after the input", x)
	}
}
