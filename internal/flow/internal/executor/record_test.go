package executor_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/executor"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// recordIn runs fn in one transaction of r's store and returns its error.
func recordIn(r *rig, fn func(ctx context.Context, tx *gorm.DB) error) error {
	return r.store.Transact(r.ctx, fn)
}

// TestNewRecord checks the record Record adds for an action, and that an
// invalid action is refused with nothing recorded.
func TestNewRecord(t *testing.T) {
	r := newRig(t)
	a := rigAction(core.ActionStartEngineer, "unit-1")
	a.For, a.Payload = "plan-3", json.RawMessage(`{"plan":3}`)
	at := r.clock.Now().Add(-time.Minute)
	if err := recordIn(r, func(ctx context.Context, tx *gorm.DB) error {
		return r.exec.Record(ctx, tx, []core.Action{a}, at)
	}); err != nil {
		t.Fatalf("Record: %v", err)
	}
	got := r.get(a.Key)
	want := store.Action{
		Key: a.Key, Seq: got.Seq, Project: rigProject, Kind: string(a.Kind), Object: store.Object{Kind: "unit", ID: "unit-1"},
		Advancing: true, Purpose: "plan-3", Payload: a.Payload, Status: "pending", RecordedAt: got.RecordedAt,
	}
	if got.Seq == 0 || !got.RecordedAt.Equal(at) || string(got.Payload) != string(want.Payload) {
		t.Errorf("record: Seq %d, RecordedAt %v, Payload %s; want a Seq, %v and %s", got.Seq, got.RecordedAt, got.Payload, at, a.Payload)
	}
	got.Payload = want.Payload
	if !equalRecords(got, want) {
		t.Errorf("record:\n got %+v\nwant %+v", got, want)
	}

	bad := rigAction(core.ActionCloseUnitIssue, "unit-2")
	bad.Key = "has a blank"
	err := recordIn(r, func(ctx context.Context, tx *gorm.DB) error {
		return r.exec.Record(ctx, tx, []core.Action{bad}, at)
	})
	if !errors.Is(err, core.ErrInvalid) {
		t.Errorf("Record of an invalid action: %v, want core.ErrInvalid", err)
	}
	if n, _ := r.store.Actions(r.ctx, nil, store.ActionFilter{}); len(n) != 1 {
		t.Errorf("records after the refusal: %d, want 1", len(n))
	}
}

func equalRecords(a, b store.Action) bool {
	a.Payload, b.Payload, a.Result, b.Result = nil, nil, nil, nil
	return reflect.DeepEqual(a, b)
}

// TestRecordAddsOrKeeps checks that Record keeps the record of an action
// recorded again with equal content, and refuses other content under its key
// and a second unfinished advancing action of one object.
func TestRecordAddsOrKeeps(t *testing.T) {
	r := newRig(t)
	a := rigAction(core.ActionStartEngineer, "unit-1")
	r.record(r.ctx, a)
	first := r.get(a.Key)
	r.clock.Advance(time.Minute)
	r.record(r.ctx, a)
	if again := r.get(a.Key); again.Seq != first.Seq || !again.RecordedAt.Equal(first.RecordedAt) {
		t.Errorf("record after recording again: Seq %d at %v, want %d at %v", again.Seq, again.RecordedAt, first.Seq, first.RecordedAt)
	}

	other := a
	other.Payload = json.RawMessage(`{"other":true}`)
	second := rigAction(core.ActionPrepareWorktree, "unit-1")
	for name, b := range map[string]core.Action{"other content": other, "second advancing action": second} {
		err := recordIn(r, func(ctx context.Context, tx *gorm.DB) error {
			return r.exec.Record(ctx, tx, []core.Action{b}, r.clock.Now())
		})
		if !errors.Is(err, store.ErrConflict) {
			t.Errorf("Record of %s: %v, want store.ErrConflict", name, err)
		}
	}
	if all, _ := r.store.Actions(r.ctx, nil, store.ActionFilter{}); len(all) != 1 {
		t.Errorf("records: %d, want 1", len(all))
	}
}

// TestRecordCountsAdvancingActions checks that Record adds one to the
// sequence of an advancing action's object when it adds the record, nothing
// when the action is recorded again with equal content or does not advance,
// and that a refused action or a failed bump rolls the transaction's bumps
// back with its records.
func TestRecordCountsAdvancingActions(t *testing.T) {
	r := newRig(t)
	count := func(unit string) int {
		t.Helper()
		qs, err := r.store.ActionSequences(r.ctx, nil, store.SequenceFilter{
			Projects: []ids.ProjectID{rigProject}, Objects: []store.Object{{Kind: "unit", ID: unit}},
		})
		if err != nil {
			t.Fatalf("ActionSequences: %v", err)
		}
		if len(qs) == 0 {
			return 0
		}
		return qs[0].Count
	}
	start := rigAction(core.ActionStartEngineer, "unit-1")
	for _, step := range []struct {
		what    string
		actions []core.Action
		want    int
	}{
		{"a new advancing action", []core.Action{start}, 1},
		{"the same action again", []core.Action{start}, 1},
		{"an action that does not advance", []core.Action{rigAction(core.ActionCloseUnitIssue, "unit-1")}, 1},
	} {
		r.record(r.ctx, step.actions...)
		if got := count("unit-1"); got != step.want {
			t.Errorf("after recording %s: count %d, want %d", step.what, got, step.want)
		}
	}
	at := r.clock.Now()
	r.put(start.Key, func(a *store.Action) { a.FinishedAt = &at })
	review := rigAction(core.ActionStartReview, "unit-1")
	r.record(r.ctx, review)
	if got := count("unit-1"); got != 2 {
		t.Errorf("after recording a second advancing action: count %d, want 2", got)
	}

	other := review
	other.Payload = json.RawMessage(`{"other":true}`)
	err := recordIn(r, func(ctx context.Context, tx *gorm.DB) error {
		return r.exec.Record(ctx, tx, []core.Action{rigAction(core.ActionStartEngineer, "unit-2"), other}, at)
	})
	if !errors.Is(err, store.ErrConflict) {
		t.Errorf("Record with a refused action: %v, want store.ErrConflict", err)
	}
	if one, two := count("unit-1"), count("unit-2"); one != 2 || two != 0 {
		t.Errorf("after the refusal: counts %d and %d, want 2 and 0", one, two)
	}

	boom := errors.New("boom")
	r.repo.Fail("BumpActionSequence", boom, 1)
	third := rigAction(core.ActionStartEngineer, "unit-3")
	err = recordIn(r, func(ctx context.Context, tx *gorm.DB) error {
		return r.exec.Record(ctx, tx, []core.Action{third}, at)
	})
	if !errors.Is(err, boom) {
		t.Errorf("Record with a failed bump: %v, want boom", err)
	}
	if _, err := r.store.Action(r.ctx, nil, third.Key); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("record after the failed bump: %v, want store.ErrNotFound", err)
	}
}

// resultOf is the action-result input of the try-th outcome of a, of status.
func resultOf(a core.Action, status core.ActionStatus, try int, at time.Time) core.Input {
	p := core.ActionResultInput{Action: a.Ref(), Outcome: core.ActionOutcome{Status: status}, Try: try}
	return core.Input{Kind: core.InputActionResult, Identity: p.Identity(), Project: a.Project, At: at, Payload: p}
}

// TestFinishOnLatestEndingResult checks that Finish finishes an action only
// on a done or not-executed result that is its latest outcome, once.
func TestFinishOnLatestEndingResult(t *testing.T) {
	r := newRig(t)
	done := rigAction(core.ActionCloseUnitIssue, "unit-1")
	skipped := rigAction(core.ActionStartEngineer, "unit-2")
	limit := rigAction(core.ActionCloseUnitIssue, "unit-3")
	r.record(r.ctx, done, skipped, limit)
	r.put(done.Key, func(a *store.Action) { a.Status, a.Tries = string(core.StatusDone), 2 })
	r.put(skipped.Key, func(a *store.Action) { a.Status, a.Tries = string(core.StatusNotExecuted), 1 })
	r.put(limit.Key, func(a *store.Action) { a.Status, a.Tries = string(core.StatusRetryLimit), 3 })
	at := r.clock.Now()
	finish := func(in core.Input) bool {
		t.Helper()
		var finished bool
		if err := recordIn(r, func(ctx context.Context, tx *gorm.DB) (err error) {
			finished, err = r.exec.Finish(ctx, tx, in, at)
			return err
		}); err != nil {
			t.Fatalf("Finish(%s): %v", in.Identity, err)
		}
		return finished
	}
	for _, c := range []struct {
		in   core.Input
		want bool
	}{
		{resultOf(done, core.StatusDone, 1, at), false},
		{resultOf(done, core.StatusFailed, 2, at), false},
		{resultOf(limit, core.StatusRetryLimit, 3, at), false},
		{resultOf(rigAction(core.ActionCloseUnitIssue, "unit-9"), core.StatusDone, 1, at), false},
		{resultOf(done, core.StatusDone, 2, at), true},
		{resultOf(done, core.StatusDone, 2, at), false},
		{resultOf(skipped, core.StatusNotExecuted, 1, at), true},
	} {
		if got := finish(c.in); got != c.want {
			t.Errorf("Finish(%s %s) = %t, want %t", c.in.Identity, c.in.Payload.(core.ActionResultInput).Outcome.Status, got, c.want)
		}
	}
	for key, want := range map[ids.IdempotencyKey]bool{done.Key: true, skipped.Key: true, limit.Key: false} {
		if got := r.get(key).FinishedAt; (got != nil) != want || got != nil && !got.Equal(at) {
			t.Errorf("FinishedAt of %s: %v, want finished %t at %v", key, got, want, at)
		}
	}
	err := recordIn(r, func(ctx context.Context, tx *gorm.DB) error {
		_, err := r.exec.Finish(ctx, tx, core.Input{Kind: core.InputTimerRevisit, Payload: core.TimerInput{Key: "k"}}, at)
		return err
	})
	if !errors.Is(err, executor.ErrInvalid) {
		t.Errorf("Finish of a timer input: %v, want ErrInvalid", err)
	}
}

// TestUpdateFinishesOrRestarts checks that an ActionWrite with Restart starts
// the count toward the retry limit over and keeps the failures, that one
// without it finishes the action, and the refusals of a finished or unknown
// action.
func TestUpdateFinishesOrRestarts(t *testing.T) {
	r := newRig(t)
	a := rigAction(core.ActionCloseUnitIssue, "unit-1")
	r.record(r.ctx, a)
	r.put(a.Key, func(s *store.Action) {
		s.Status, s.Tries, s.Failures, s.Counted, s.LastError = string(core.StatusRetryLimit), 4, 4, 3, "gone"
	})
	at := r.clock.Now()
	update := func(w core.ActionWrite) error {
		return recordIn(r, func(ctx context.Context, tx *gorm.DB) error { return r.exec.Update(ctx, tx, w, at) })
	}
	if err := update(core.ActionWrite{Action: a.Ref(), Restart: true}); err != nil {
		t.Fatalf("Update restart: %v", err)
	}
	got := r.get(a.Key)
	if got.Status != "pending" || got.Counted != 0 || got.Failures != 4 || got.Tries != 4 || got.NextTryAt != nil || got.FinishedAt != nil {
		t.Errorf("restarted: %+v; want pending, Counted 0, Failures 4, Tries 4, no NextTryAt, unfinished", got)
	}
	if err := update(core.ActionWrite{Action: a.Ref()}); err != nil {
		t.Fatalf("Update finish: %v", err)
	}
	if got := r.get(a.Key).FinishedAt; got == nil || !got.Equal(at) {
		t.Errorf("FinishedAt: %v, want %v", got, at)
	}
	if err := update(core.ActionWrite{Action: a.Ref(), Restart: true}); !errors.Is(err, store.ErrConflict) {
		t.Errorf("restart of a finished action: %v, want store.ErrConflict", err)
	}
	unknown := rigAction(core.ActionCloseUnitIssue, "unit-9")
	if err := update(core.ActionWrite{Action: unknown.Ref()}); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Update of an unknown action: %v, want store.ErrNotFound", err)
	}
}

// TestUpdateFinishClearsStartedAt checks that finishing a record whose
// execution is under way leaves it without StartedAt, which marks only a
// running execution.
func TestUpdateFinishClearsStartedAt(t *testing.T) {
	r := newRig(t)
	a := rigAction(core.ActionCloseUnitIssue, "unit-1")
	r.record(r.ctx, a)
	at := r.clock.Now()
	r.put(a.Key, func(s *store.Action) { s.StartedAt = &at })
	err := recordIn(r, func(ctx context.Context, tx *gorm.DB) error {
		return r.exec.Update(ctx, tx, core.ActionWrite{Action: a.Ref()}, at)
	})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if got := r.get(a.Key); got.FinishedAt == nil || got.StartedAt != nil {
		t.Errorf("finished record %+v, want FinishedAt set and no StartedAt", got)
	}
}
