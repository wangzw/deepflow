package line_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/internal/line"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	task    = ids.ItemID("0190a0b2-0000-7000-8000-00000000000a")
	unit2   = ids.ItemID("0190a0b2-0000-7000-8000-00000000000b")
	pending = ids.PendingID("0190a0b2-0000-7000-8000-00000000000c")
	hold    = port.HoldID("hold-1")
	row     = "design-flow#单元的判定表|测试"
)

var (
	unitRef    = core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}
	projectRef = core.ObjectRef{Kind: core.ObjectProject}
	stepAt     = at(100)
)

// seamCall is one call of the applier to the ledger ("ledger"), the record
// writer ("write") or the action recorder ("record", "finish", "update",
// "prune").
type seamCall struct {
	Seam    string
	Arg     any
	Project ids.ProjectID
	At      time.Time
}

// seams records those calls in one order, with the transaction of each in
// txs. The ledger returns results in turn and fails the write whose index
// fail names; the recorder fails with recordErr and finishErr and finishes
// when finished is set.
type seams struct {
	calls     []seamCall
	txs       []*gorm.DB
	results   []port.WriteResult
	writes    int
	fail      map[int]error
	recordErr error
	finishErr error
	finished  bool
}

func (s *seams) add(tx *gorm.DB, c seamCall) {
	s.calls = append(s.calls, c)
	s.txs = append(s.txs, tx)
}

func (s *seams) Write(_ context.Context, tx *gorm.DB, p ids.ProjectID, w core.FlowWrite, at time.Time) error {
	s.add(tx, seamCall{Seam: "write", Arg: w, Project: p, At: at})
	return nil
}

func (s *seams) Record(_ context.Context, tx *gorm.DB, actions []core.Action, at time.Time) error {
	s.add(tx, seamCall{Seam: "record", Arg: actions, At: at})
	return s.recordErr
}

func (s *seams) Finish(_ context.Context, tx *gorm.DB, in core.Input, at time.Time) (bool, error) {
	s.add(tx, seamCall{Seam: "finish", Arg: in, At: at})
	return s.finished, s.finishErr
}

func (s *seams) Update(_ context.Context, tx *gorm.DB, w core.ActionWrite, at time.Time) error {
	s.add(tx, seamCall{Seam: "update", Arg: w, At: at})
	return nil
}

func (s *seams) PruneActions(_ context.Context, tx *gorm.DB, p ids.ProjectID, before time.Time) (int, error) {
	s.add(tx, seamCall{Seam: "prune", Project: p, At: before})
	return 0, nil
}

func (s *seams) ledgerWrite(_ context.Context, tx *gorm.DB, w port.LedgerWrite) (port.WriteResult, error) {
	i := s.writes
	s.writes++
	s.add(tx, seamCall{Seam: "ledger", Arg: w})
	if err := s.fail[i]; err != nil {
		return port.WriteResult{}, err
	}
	if i < len(s.results) {
		return s.results[i], nil
	}
	return port.WriteResult{Applied: true}, nil
}

type stage func(ctx context.Context, tx *gorm.DB, a *line.Applier, out *line.Applied) error

// apply runs st in a transaction of r's store, with an applier over the
// store, r's ledger and s, and returns the transaction st got, what it
// applied and its error.
func (r *rig) apply(s *seams, st stage) (*gorm.DB, line.Applied, error) {
	r.ledger.WriteFunc = s.ledgerWrite
	a := line.NewApplier(r.store, r.ledger, s, s)
	var tx *gorm.DB
	var out line.Applied
	err := r.store.Transact(r.ctx, func(ctx context.Context, t *gorm.DB) error {
		tx = t
		return st(ctx, t, a, &out)
	})
	return tx, out, err
}

func applyPlan(p core.Plan, at time.Time) stage {
	return func(ctx context.Context, tx *gorm.DB, a *line.Applier, out *line.Applied) error {
		return a.Plan(ctx, tx, project, p, at, out)
	}
}

func applyNext(n core.Next) stage {
	return func(ctx context.Context, tx *gorm.DB, a *line.Applier, out *line.Applied) error {
		return a.Next(ctx, tx, project, n, stepAt, out)
	}
}

func plan(flow ...core.FlowWrite) core.Plan {
	return core.Plan{Row: row, Verdict: core.VerdictApply, Flow: flow}
}

func checkCalls(t *testing.T, tx *gorm.DB, s *seams, want []seamCall) {
	t.Helper()
	for i, got := range s.txs {
		if got != tx {
			t.Errorf("call %d, %s, ran outside the caller's transaction", i, s.calls[i].Seam)
		}
	}
	if !reflect.DeepEqual(s.calls, want) {
		t.Errorf("calls:\n got %+v\nwant %+v", s.calls, want)
	}
}

func ledgerCalls(ws ...port.LedgerWrite) []seamCall {
	var calls []seamCall
	for _, w := range ws {
		calls = append(calls, seamCall{Seam: "ledger", Arg: w})
	}
	return calls
}

func (r *rig) stalls(t *testing.T, presentOnly bool) []store.Stall {
	t.Helper()
	got, err := r.store.Stalls(r.ctx, nil, store.StallFilter{Projects: []ids.ProjectID{project}, PresentOnly: presentOnly})
	if err != nil {
		t.Fatalf("Stalls: %v", err)
	}
	return got
}

// TestApplyLedgerWritesInOrder checks that a plan's and a step's ledger
// writes go in order in the caller's transaction with their changed items
// collected once, and that a refused write fails the input.
func TestApplyLedgerWritesInOrder(t *testing.T) {
	writes := []port.LedgerWrite{
		port.PlaceHold{Item: unit, Reason: "first"},
		port.RaisePending{Subject: port.PendingSubject{Project: project, Item: unit2}, Question: "second"},
		port.ReleaseHold{Hold: hold},
	}
	results := []port.WriteResult{
		{Changed: []ids.ItemID{unit}},
		{Changed: []ids.ItemID{unit2, unit}},
		{Changed: []ids.ItemID{task}},
	}
	stages := []struct {
		name  string
		apply stage
	}{
		{"plan", applyPlan(core.Plan{Row: row, Verdict: core.VerdictApply, Ledger: writes}, stepAt)},
		{"next", applyNext(core.Next{Object: unitRef, Row: row, Ledger: writes})},
	}
	for _, st := range stages {
		t.Run(st.name, func(t *testing.T) {
			r := newRig(t)
			s := &seams{results: results}
			tx, out, err := r.apply(s, st.apply)
			if err != nil {
				t.Fatalf("apply: %v", err)
			}
			checkCalls(t, tx, s, ledgerCalls(writes...))
			if want := []ids.ItemID{unit, unit2, task}; !slices.Equal(out.Changed, want) {
				t.Errorf("Changed = %v, want %v", out.Changed, want)
			}
		})
		t.Run(st.name+" refused", func(t *testing.T) {
			r := newRig(t)
			refused := errors.New("the ledger refused the write")
			s := &seams{results: results, fail: map[int]error{1: refused}}
			tx, _, err := r.apply(s, st.apply)
			if !errors.Is(err, refused) {
				t.Fatalf("apply = %v, want the refusal", err)
			}
			checkCalls(t, tx, s, ledgerCalls(writes[:2]...))
		})
	}
}

// TestApplyBoundWrites checks the chain of a raised pending item, a hold
// awaiting it and the hold's mark: each bound write is applied right after
// its ledger write and gets the results of every ledger write before it.
func TestApplyBoundWrites(t *testing.T) {
	raise := port.RaisePending{Subject: port.PendingSubject{Project: project, Item: unit}, Question: "credentials"}
	release := port.ReleaseHold{Hold: "old-hold"}
	place := port.PlaceHold{Item: unit, Reason: "awaiting-pending", Awaiting: port.HoldAwaiting{Pending: pending}}
	mark := core.EngineRecordWrite{Unit: unit, Record: core.EngineRecord{Holds: map[port.HoldID]core.HoldMark{hold: {ReReview: true}}}}
	entry := core.DispatcherWrite{Entry: core.DispatcherEntry{No: 1, Kind: flow.DispatcherCollation}}
	results := []port.WriteResult{
		{Pending: pending, Changed: []ids.ItemID{unit}},
		{Hold: hold, Changed: []ids.ItemID{unit}},
		{Changed: []ids.ItemID{task}},
	}
	var seen [][]port.WriteResult
	bound := []core.BoundWrite{
		{After: 0, Ledger: func(rs []port.WriteResult) (port.LedgerWrite, error) {
			seen = append(seen, slices.Clone(rs))
			return port.PlaceHold{Item: unit, Reason: "awaiting-pending", Awaiting: port.HoldAwaiting{Pending: rs[0].Pending}}, nil
		}},
		{After: 0, Flow: func(rs []port.WriteResult) (core.FlowWrite, error) {
			seen = append(seen, slices.Clone(rs))
			return core.EngineRecordWrite{Unit: unit, Record: core.EngineRecord{Holds: map[port.HoldID]core.HoldMark{rs[1].Hold: {ReReview: true}}}}, nil
		}},
	}
	ledger := []port.LedgerWrite{raise, release}
	stages := []struct {
		name  string
		apply stage
	}{
		{"plan", applyPlan(core.Plan{Row: row, Verdict: core.VerdictApply, Ledger: ledger, Flow: []core.FlowWrite{entry}, Bound: bound}, stepAt)},
		{"next", applyNext(core.Next{Object: unitRef, Row: row, Ledger: ledger, Flow: []core.FlowWrite{entry}, Bound: bound})},
	}
	for _, st := range stages {
		t.Run(st.name, func(t *testing.T) {
			seen = nil
			r := newRig(t)
			s := &seams{results: results}
			tx, out, err := r.apply(s, st.apply)
			if err != nil {
				t.Fatalf("apply: %v", err)
			}
			checkCalls(t, tx, s, []seamCall{
				{Seam: "ledger", Arg: raise},
				{Seam: "ledger", Arg: place},
				{Seam: "write", Arg: mark, Project: project, At: stepAt},
				{Seam: "ledger", Arg: release},
				{Seam: "write", Arg: entry, Project: project, At: stepAt},
			})
			if want := [][]port.WriteResult{results[:1], results[:2]}; !reflect.DeepEqual(seen, want) {
				t.Errorf("results the bound writes got = %v, want %v", seen, want)
			}
			if want := []core.FlowWrite{mark, entry}; !reflect.DeepEqual(out.Flow, want) {
				t.Errorf("Flow = %+v, want %+v", out.Flow, want)
			}
			if want := []ids.ItemID{unit, task}; !slices.Equal(out.Changed, want) {
				t.Errorf("Changed = %v, want %v", out.Changed, want)
			}
		})
	}
	t.Run("bound write fails", func(t *testing.T) {
		r := newRig(t)
		broken := errors.New("no hold among the results")
		s := &seams{results: results}
		p := core.Plan{Row: row, Verdict: core.VerdictApply, Ledger: ledger, Bound: []core.BoundWrite{
			{After: 0, Flow: func([]port.WriteResult) (core.FlowWrite, error) { return nil, broken }},
		}}
		tx, _, err := r.apply(s, applyPlan(p, stepAt))
		if !errors.Is(err, broken) {
			t.Fatalf("apply = %v, want the bound write's error", err)
		}
		checkCalls(t, tx, s, ledgerCalls(raise))
	})
}

// TestApplyFlowWrites checks that stall and timer writes reach the store,
// action writes the recorder and the other writes the record writer, in
// order with the queue writes last, and which of them wake the executor.
func TestApplyFlowWrites(t *testing.T) {
	r := newRig(t)
	impossible := core.StallWrite{Kind: flow.StallImpossible, Object: unitRef, Detail: "cannot occur"}
	revisit := core.TimerWrite{Key: "revisit/unit", Kind: core.InputTimerRevisit, Object: unitRef, At: at(150)}
	if _, _, err := r.apply(&seams{}, applyPlan(plan(impossible, revisit), at(10))); err != nil {
		t.Fatalf("apply the first plan: %v", err)
	}

	entry := core.DispatcherWrite{Entry: core.DispatcherEntry{No: 1, Kind: flow.DispatcherCollation}}
	limit := core.StallWrite{Kind: flow.StallRetryLimit, Object: unitRef, Detail: "retried to the limit"}
	retry := core.TimerWrite{Key: "retry/ledger/7", Kind: core.InputTimerDeferredInputRetry, Object: projectRef, At: at(200), Payload: json.RawMessage(`{"attempts":1}`)}
	restart := core.ActionWrite{Action: core.ActionRef{Kind: core.ActionStartEngineer, Key: "apply-test:start", Object: unitRef}, Restart: true}
	record := core.EngineRecordWrite{Unit: unit, Record: core.EngineRecord{UrgentBranch: "main"}}
	cancel := core.TimerWrite{Key: revisit.Key, Cancelled: true}
	clear := core.StallWrite{Kind: flow.StallImpossible, Object: unitRef, Cleared: true}
	queue := core.QueueWrite{Task: task, Entry: core.QueueEntry{No: 3}}
	n := core.Next{Object: unitRef, Row: row, Flow: []core.FlowWrite{entry, limit, retry, restart, record, cancel, clear}, Queue: []core.QueueWrite{queue}}
	s := &seams{}
	tx, out, err := r.apply(s, applyNext(n))
	if err != nil {
		t.Fatalf("apply the step: %v", err)
	}
	checkCalls(t, tx, s, []seamCall{
		{Seam: "write", Arg: entry, Project: project, At: stepAt},
		{Seam: "update", Arg: restart, At: stepAt},
		{Seam: "write", Arg: record, Project: project, At: stepAt},
		{Seam: "write", Arg: queue, Project: project, At: stepAt},
	})
	if want := append(slices.Clone(n.Flow), queue); !reflect.DeepEqual(out.Flow, want) {
		t.Errorf("Flow = %+v, want %+v", out.Flow, want)
	}
	if !out.Wake {
		t.Error("Wake = false after a timer and an action write")
	}

	stalls := r.stalls(t, false)
	if len(stalls) != 2 {
		t.Fatalf("stalls = %+v, want the impossible one and the retry limit", stalls)
	}
	first, second := stalls[0], stalls[1]
	if first.Key != line.StallKey(impossible) || first.Detail != impossible.Detail || !first.RecordedAt.Equal(at(10)) ||
		first.ClearedAt == nil || !first.ClearedAt.Equal(stepAt) {
		t.Errorf("first stall = %+v, want %s recorded at %v, cleared at %v", first, line.StallKey(impossible), at(10), stepAt)
	}
	wantObject := store.Object{Kind: string(core.ObjectUnit), ID: string(unit)}
	if second.Key != line.StallKey(limit) || second.Kind != string(flow.StallRetryLimit) || second.Object != wantObject ||
		second.Detail != limit.Detail || !second.RecordedAt.Equal(stepAt) || second.ClearedAt != nil {
		t.Errorf("second stall = %+v, want the retry limit recorded at %v", second, stepAt)
	}

	timers, err := r.store.Timers(r.ctx, nil, store.TimerFilter{Projects: []ids.ProjectID{project}})
	if err != nil {
		t.Fatalf("Timers: %v", err)
	}
	if len(timers) != 1 {
		t.Fatalf("timers = %+v, want only the retry", timers)
	}
	got := timers[0]
	if got.Key != retry.Key || got.Kind != string(retry.Kind) || got.Object != (store.Object{Kind: string(core.ObjectProject)}) ||
		!got.DueAt.Equal(retry.At) || string(got.Payload) != string(retry.Payload) || !got.CreatedAt.Equal(stepAt) {
		t.Errorf("timer = %+v, want %+v put at %v", got, retry, stepAt)
	}
}

// TestApplyRecordsActions checks that a plan's and a step's actions are
// recorded through the recorder and wake the executor, and that a conflict
// fails the input.
func TestApplyRecordsActions(t *testing.T) {
	start := core.Action{Kind: core.ActionStartEngineer, Project: project, Object: unitRef, Key: "apply-test:start", For: string(submission)}
	check := core.Action{Kind: core.ActionComputeChangeSize, Project: project, Object: unitRef, Key: "apply-test:check"}
	stages := []struct {
		name  string
		apply stage
	}{
		{"plan", applyPlan(core.Plan{Row: row, Verdict: core.VerdictApply, Actions: []core.Action{start, check}}, stepAt)},
		{"next", applyNext(core.Next{Object: unitRef, Row: row, Action: &start, Actions: []core.Action{check}})},
	}
	for _, st := range stages {
		t.Run(st.name, func(t *testing.T) {
			r := newRig(t)
			s := &seams{}
			tx, out, err := r.apply(s, st.apply)
			if err != nil {
				t.Fatalf("apply: %v", err)
			}
			checkCalls(t, tx, s, []seamCall{{Seam: "record", Arg: []core.Action{start, check}, At: stepAt}})
			if want := []core.ActionRef{start.Ref(), check.Ref()}; !slices.Equal(out.Actions, want) {
				t.Errorf("Actions = %v, want %v", out.Actions, want)
			}
			if !out.Wake {
				t.Error("Wake = false after recording actions")
			}
		})
	}
	t.Run("no actions", func(t *testing.T) {
		r := newRig(t)
		s := &seams{}
		record := core.EngineRecordWrite{Unit: unit}
		tx, out, err := r.apply(s, applyPlan(plan(record), stepAt))
		if err != nil {
			t.Fatalf("apply: %v", err)
		}
		checkCalls(t, tx, s, []seamCall{{Seam: "write", Arg: record, Project: project, At: stepAt}})
		if out.Wake || len(out.Actions) > 0 {
			t.Errorf("applied = %+v, want no action and no wake", out)
		}
	})
	t.Run("conflict", func(t *testing.T) {
		r := newRig(t)
		s := &seams{recordErr: fmt.Errorf("%w: a second unfinished advancing action", store.ErrConflict)}
		_, _, err := r.apply(s, stages[0].apply)
		if !errors.Is(err, store.ErrConflict) {
			t.Fatalf("apply = %v, want store.ErrConflict", err)
		}
	})
}

// TestApplyFinishesActionOnResult checks that an action result is handed to
// the recorder to finish, and that only a finished action counts as one.
func TestApplyFinishesActionOnResult(t *testing.T) {
	ref := core.ActionRef{Kind: core.ActionStartEngineer, Key: "apply-test:start", Object: unitRef}
	result := coretest.ActionResult(project, at(50), ref, core.ActionOutcome{Status: core.StatusDone})
	finish := func(in core.Input) stage {
		return func(ctx context.Context, tx *gorm.DB, a *line.Applier, out *line.Applied) error {
			return a.Finish(ctx, tx, in, out)
		}
	}
	for _, c := range []struct {
		name     string
		finished bool
		want     []core.ActionRef
	}{
		{"finished", true, []core.ActionRef{ref}},
		{"left unfinished", false, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t)
			s := &seams{finished: c.finished}
			tx, out, err := r.apply(s, finish(result))
			if err != nil {
				t.Fatalf("apply: %v", err)
			}
			checkCalls(t, tx, s, []seamCall{{Seam: "finish", Arg: result, At: result.At}})
			if !slices.Equal(out.Actions, c.want) || out.Wake {
				t.Errorf("applied = %+v, want actions %v and no wake", out, c.want)
			}
		})
	}
	t.Run("other input", func(t *testing.T) {
		r := newRig(t)
		s := &seams{finished: true}
		_, out, err := r.apply(s, finish(pauseControl(1)))
		if err != nil || len(s.calls) > 0 || len(out.Actions) > 0 {
			t.Errorf("apply = %v, calls %+v, applied %+v; want nothing", err, s.calls, out)
		}
	})
	t.Run("failure", func(t *testing.T) {
		r := newRig(t)
		failed := errors.New("finishing failed")
		s := &seams{finishErr: failed}
		if _, _, err := r.apply(s, finish(result)); !errors.Is(err, failed) {
			t.Fatalf("apply = %v, want the failure", err)
		}
	})
}

// TestStallKeys checks the key of each kind of stall write, two deferred
// inputs of one project kept apart, and the stall writes the store cannot
// keep refused.
func TestStallKeys(t *testing.T) {
	deferred := func(src flow.InputSource, position string) core.StallWrite {
		return core.StallWrite{
			Kind: flow.StallDeferredInput, Object: projectRef, Detail: "failed 3 times",
			Deferred: &flow.DeferredInput{Source: src, Input: position}, Affected: []core.ObjectRef{unitRef},
		}
	}
	u := string(unit)
	for _, c := range []struct {
		w    core.StallWrite
		want string
	}{
		{core.StallWrite{Kind: flow.StallImpossible, Object: unitRef}, "impossible/unit/" + u},
		{core.StallWrite{Kind: flow.StallImpossible, Object: unitRef, Detail: "other", Cleared: true}, "impossible/unit/" + u},
		{core.StallWrite{Kind: flow.StallRunSilent, Object: unitRef, Run: run}, "run-silent/unit/" + u + "/" + string(run)},
		{core.StallWrite{Kind: flow.StallDispatchStop, Object: projectRef, StopsDispatch: true, Reason: flow.DispatchStopUsageLimit}, "dispatch-stop/project//usage-limit"},
		{deferred(flow.SourceLedger, "7"), "deferred-input/project//ledger/7"},
		{deferred(flow.SourceOwn, "7"), "deferred-input/project//own/7"},
	} {
		if got := line.StallKey(c.w); got != c.want {
			t.Errorf("StallKey(%+v) = %q, want %q", c.w, got, c.want)
		}
	}

	t.Run("two deferred inputs of one project", func(t *testing.T) {
		r := newRig(t)
		ledger, own := deferred(flow.SourceLedger, "7"), deferred(flow.SourceOwn, "7")
		if _, _, err := r.apply(&seams{}, applyPlan(plan(ledger, own), stepAt)); err != nil {
			t.Fatalf("apply: %v", err)
		}
		stalls := r.stalls(t, true)
		if len(stalls) != 2 {
			t.Fatalf("present stalls = %+v, want two", stalls)
		}
		for i, src := range []flow.InputSource{flow.SourceLedger, flow.SourceOwn} {
			st := stalls[i]
			ref := store.InputRef{Source: string(src), Project: project, Position: 7}
			if st.Key != line.StallKey(deferred(src, "7")) || st.Deferred == nil || *st.Deferred != ref ||
				!slices.Equal(st.Affected, []ids.ItemID{unit}) {
				t.Errorf("stall %d = %+v, want the deferred input %+v affecting %s", i, st, ref, unit)
			}
		}
		own.Cleared = true
		if _, _, err := r.apply(&seams{}, applyPlan(plan(own), stepAt)); err != nil {
			t.Fatalf("apply the clearing: %v", err)
		}
		if stalls := r.stalls(t, true); len(stalls) != 1 || stalls[0].Key != line.StallKey(ledger) {
			t.Errorf("present stalls = %+v, want only the ledger's input", stalls)
		}
	})

	for name, w := range map[string]core.StallWrite{
		"session":         {Kind: flow.StallNoValidResult, Object: unitRef, Session: session},
		"affected report": {Kind: flow.StallDeferredInput, Object: projectRef, Affected: []core.ObjectRef{{Kind: core.ObjectReport, ID: "report-1"}}},
		"position":        deferred(flow.SourceLedger, "seven"),
	} {
		t.Run("refused "+name, func(t *testing.T) {
			r := newRig(t)
			if _, _, err := r.apply(&seams{}, applyPlan(plan(w), stepAt)); !errors.Is(err, core.ErrInvalid) {
				t.Fatalf("apply = %v, want core.ErrInvalid", err)
			}
		})
	}
}
