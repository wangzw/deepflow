package store

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func newAction(key ids.IdempotencyKey, project ids.ProjectID, object Object, advancing bool) Action {
	return Action{
		Key: key, Project: project, Kind: "prepare-worktree", Object: object, Advancing: advancing, Purpose: "prepare",
		Payload: json.RawMessage(`{"object":"` + object.ID + `"}`), Status: "pending", RecordedAt: at(1),
	}
}

func actionKeys(actions []Action) []ids.IdempotencyKey {
	out := make([]ids.IdempotencyKey, len(actions))
	for i, a := range actions {
		out[i] = a.Key
	}
	return out
}

// TestActionInsertOrGetByKey checks that actions get the tenant's Seq in the
// order they are recorded and that an action added again under its key with
// equal content comes back as first recorded, with false and without a
// change.
func TestActionInsertOrGetByKey(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	for _, c := range []struct {
		a   Action
		seq int64
	}{
		{newAction("act-c", projectB, unitObject("unit-c"), true), 1},
		{newAction("act-b", projectA, unitObject("unit-b"), false), 2},
		{newAction("act-a", "", Object{Kind: "service"}, false), 3},
	} {
		want := c.a
		want.Seq = c.seq
		if got, added, err := addIn(tn.first, s, s.AddAction, c.a); err != nil || !added || !sameRecord(got, want) {
			t.Fatalf("AddAction %s: %+v, %t, %v; want Seq %d", c.a.Key, got, added, err, c.seq)
		}
	}
	first := newAction("act-c", projectB, unitObject("unit-c"), true)
	first.Seq = 1
	again := first
	again.Seq, again.Purpose, again.Status, again.Tries, again.RecordedAt = 0, "other", "running", 3, at(9)
	if got, added, err := addIn(tn.first, s, s.AddAction, again); err != nil || added || !sameRecord(got, first) {
		t.Errorf("AddAction again: %+v, %t, %v; want the first action and false", got, added, err)
	}
	checkSeq(t, "after the repeated action", s, 3)
	got, err := s.Actions(tn.first, nil, ActionFilter{})
	if keys := actionKeys(got); err != nil || !slices.Equal(keys, []ids.IdempotencyKey{"act-c", "act-b", "act-a"}) {
		t.Errorf("Actions: %v, %v; want act-c, act-b, act-a", keys, err)
	}
	if got, _, err := addIn(tn.second, s, s.AddAction, newAction("act-d", projectA, unitObject("unit-d"), false)); err != nil ||
		got.Seq != 1 {
		t.Errorf("AddAction in another tenant: Seq %d, %v; want 1", got.Seq, err)
	}
}

// TestActionKeyConflict checks that an action added again under its key with
// another kind, object, advancing flag or payload is ErrConflict and leaves
// the stored action as it was.
func TestActionKeyConflict(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	base := newAction("act-a", projectA, unitObject("unit-a"), false)
	if _, _, err := addIn(tn.first, s, s.AddAction, base); err != nil {
		t.Fatalf("AddAction: %v", err)
	}
	for name, change := range map[string]func(*Action){
		"kind":       func(a *Action) { a.Kind = "start-engineer" },
		"object":     func(a *Action) { a.Object.Kind = "task" },
		"object id":  func(a *Action) { a.Object.ID = "unit-b" },
		"advancing":  func(a *Action) { a.Advancing = true },
		"payload":    func(a *Action) { a.Payload = json.RawMessage(`{"object":"unit-b"}`) },
		"no payload": func(a *Action) { a.Payload = nil },
	} {
		a := base
		change(&a)
		if _, _, err := addIn(tn.first, s, s.AddAction, a); !errors.Is(err, ErrConflict) {
			t.Errorf("AddAction with another %s: %v, want ErrConflict", name, err)
		}
	}
	want := base
	want.Seq = 1
	if got, err := s.Action(tn.first, nil, "act-a"); err != nil || !sameRecord(got, want) {
		t.Errorf("Action: %+v, %v; want %+v", got, err, want)
	}
	checkSeq(t, "after the refused actions", s, 1)
}

// TestOneUnfinishedAdvancingAction checks that an object has at most one
// unfinished advancing action, also when two transactions race, that
// non-advancing actions are not limited, and that finishing the advancing
// action frees the object.
func TestOneUnfinishedAdvancingAction(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	add := func(a Action) error {
		_, _, err := addIn(tn.first, s, s.AddAction, a)
		return err
	}
	for _, a := range []Action{
		newAction("act-d", projectA, unitObject("unit-a"), true),
		newAction("act-b", projectA, unitObject("unit-a"), false),
		newAction("act-e", projectA, unitObject("unit-b"), true),
	} {
		if err := add(a); err != nil {
			t.Fatalf("AddAction %s: %v", a.Key, err)
		}
	}
	second := newAction("act-c", projectA, unitObject("unit-a"), true)
	if err := add(second); !errors.Is(err, ErrConflict) {
		t.Errorf("a second unfinished advancing action: %v, want ErrConflict", err)
	}
	finished := newAction("act-d", projectA, unitObject("unit-a"), true)
	finished.Status, finished.FinishedAt = "done", ptr(at(2))
	if _, err := inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (Action, error) {
		return s.PutAction(ctx, tx, finished)
	}); err != nil {
		t.Fatalf("PutAction finishing act-d: %v", err)
	}
	if err := add(second); err != nil {
		t.Errorf("an advancing action after the first finished: %v", err)
	}

	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i, key := range []ids.IdempotencyKey{"act-g", "act-f"} {
		wg.Go(func() { errs[i] = add(newAction(key, projectA, unitObject("unit-r"), true)) })
	}
	wg.Wait()
	if n := slices.IndexFunc(errs, func(err error) bool { return err == nil }); n < 0 || !errors.Is(errs[1-n], ErrConflict) {
		t.Errorf("two racing advancing actions: %v; want one nil and one ErrConflict", errs)
	}
	open, err := s.Actions(tn.first, nil, ActionFilter{Objects: []Object{unitObject("unit-r")}, Unfinished: true})
	if err != nil || len(open) != 1 {
		t.Errorf("unfinished actions of unit-r: %v, %v; want one", actionKeys(open), err)
	}
}

// TestActionUpdateAndFinish checks that PutAction replaces only the mutable
// fields of an action, returns it as stored, and refuses to change a finished
// or unknown action.
func TestActionUpdateAndFinish(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	base := newAction("act-a", projectA, unitObject("unit-a"), true)
	if _, _, err := addIn(tn.first, s, s.AddAction, base); err != nil {
		t.Fatalf("AddAction: %v", err)
	}
	putAction := func(a Action) (Action, error) {
		return inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (Action, error) { return s.PutAction(ctx, tx, a) })
	}
	change := Action{
		Key: "act-a", Seq: 9, Project: projectB, Kind: "notify", Object: unitObject("unit-z"), Purpose: "other",
		Payload: json.RawMessage(`{"other":true}`), Status: "retrying", Tries: 2, Failures: 1, StartedFailures: 1, Counted: 1, Attempts: 3,
		RecordedAt: at(9), StartedAt: ptr(at(2)), NextTryAt: ptr(at(4)), FirstFailureAt: ptr(at(3)), LastError: "exit status 1",
		Cause: "cause-a", Result: json.RawMessage(`{"exit":1}`),
	}
	want := base
	if stored, err := s.Action(tn.first, nil, "act-a"); err != nil || stored.Failures != 0 {
		t.Fatalf("Action after AddAction: Failures %d, %v; want 0", stored.Failures, err)
	}
	want.Seq, want.Status, want.Tries, want.Failures, want.StartedFailures, want.Counted = 1, change.Status, 2, 1, 1, 1
	want.Attempts, want.LastError, want.Cause, want.Result = 3, change.LastError, change.Cause, change.Result
	want.StartedAt, want.NextTryAt, want.FirstFailureAt = change.StartedAt, change.NextTryAt, change.FirstFailureAt
	for _, step := range []string{"retrying", "done"} {
		if step == "done" {
			change.Status, change.Tries, change.Failures, change.NextTryAt, change.FinishedAt = step, 3, 2, nil, ptr(at(5))
			want.Status, want.Tries, want.Failures, want.NextTryAt, want.FinishedAt = step, 3, 2, nil, ptr(at(5))
		}
		got, err := putAction(change)
		if err != nil || !sameRecord(got, want) {
			t.Fatalf("PutAction %s: %+v, %v; want %+v", step, got, err, want)
		}
		if got, err := s.Action(tn.first, nil, "act-a"); err != nil || !sameRecord(got, want) {
			t.Errorf("Action after PutAction %s: %+v, %v; want %+v", step, got, err, want)
		}
	}
	change.Status = "retrying"
	if _, err := putAction(change); !errors.Is(err, ErrConflict) {
		t.Errorf("PutAction of a finished action: %v, want ErrConflict", err)
	}
	change.Key = "act-x"
	if _, err := putAction(change); !errors.Is(err, ErrNotFound) {
		t.Errorf("PutAction of an unknown action: %v, want ErrNotFound", err)
	}
	checkSeq(t, "after adding, two changes and two refused ones", s, 3)
}

func finishedActionRow(key ids.IdempotencyKey, project ids.ProjectID, seq int64, finished *time.Time) *actionRow {
	a := newAction(key, project, unitObject("unit-a"), false)
	a.Seq, a.FinishedAt = seq, finished
	return &actionRow{Action: a}
}

// TestPruneActions checks that pruning deletes exactly the project's actions
// finished before the cutoff, the project's newest included when the tenant's
// newest belongs to another project.
func TestPruneActions(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	row := finishedActionRow
	seed(t, tn.db.WithContext(tn.first),
		row("act-e", projectA, 1, ptr(at(1))),
		row("act-d", projectA, 2, ptr(at(5))),
		row("act-c", projectA, 3, nil),
		row("act-b", projectB, 5, ptr(at(1))),
		row("act-a", projectA, 4, ptr(at(2))),
	)
	prune := func() (int, error) {
		return inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (int, error) {
			return s.PruneActions(ctx, tx, projectA, at(5))
		})
	}
	if n, err := prune(); err != nil || n != 2 {
		t.Errorf("PruneActions: %d, %v; want 2", n, err)
	}
	if n, err := prune(); err != nil || n != 0 {
		t.Errorf("PruneActions again: %d, %v; want 0", n, err)
	}
	checkSeq(t, "after pruning twice", s, 1)
	left, err := s.Actions(tn.first, nil, ActionFilter{})
	if keys := actionKeys(left); err != nil || !slices.Equal(keys, []ids.IdempotencyKey{"act-d", "act-c", "act-b"}) {
		t.Errorf("actions left: %v, %v; want act-d, act-c, act-b", keys, err)
	}
}

// TestPruneKeepsNewestAction checks that pruning keeps the tenant's action
// with the largest Seq, so that an action added afterwards gets a larger Seq
// and a reader going on from the last Seq it saw finds that action.
func TestPruneKeepsNewestAction(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	seeded := []ids.IdempotencyKey{"act-c", "act-b", "act-a"}
	n := int64(len(seeded))
	for i, key := range seeded {
		seed(t, tn.db.WithContext(tn.first), finishedActionRow(key, projectA, int64(i)+1, ptr(at(1))))
	}
	pruned, err := inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (int, error) {
		return s.PruneActions(ctx, tx, projectA, at(5))
	})
	if err != nil || int64(pruned) != n-1 {
		t.Errorf("PruneActions: %d, %v; want %d", pruned, err, n-1)
	}
	left, err := s.Actions(tn.first, nil, ActionFilter{})
	if err != nil || len(left) != 1 || left[0].Seq != n {
		t.Errorf("actions left: %v, %v; want the action with Seq %d", actionKeys(left), err, n)
	}
	added, _, err := addIn(tn.first, s, s.AddAction, newAction("act-new", projectA, unitObject("unit-b"), false))
	if err != nil || added.Seq != n+1 {
		t.Errorf("AddAction after pruning: Seq %d, %v; want %d", added.Seq, err, n+1)
	}
	after, err := s.Actions(tn.first, nil, ActionFilter{After: n})
	if keys := actionKeys(after); err != nil || !slices.Equal(keys, []ids.IdempotencyKey{"act-new"}) {
		t.Errorf("actions after Seq %d: %v, %v; want act-new", n, keys, err)
	}
}

// TestTimerPutAndDelete checks that PutTimer inserts and replaces by project
// and key and that DeleteTimer reports whether it deleted.
func TestTimerPutAndDelete(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	timer := func(project ids.ProjectID, key string, due int, payload string) Timer {
		return Timer{
			Project: project, Key: key, Kind: "look", Object: unitObject("unit-a"), DueAt: at(due),
			Payload: json.RawMessage(payload), CreatedAt: at(0),
		}
	}
	replaced := timer(projectA, "timer-b", 2, `{"n":4}`)
	replaced.Kind = "resume"
	for _, tm := range []Timer{
		timer(projectA, "timer-b", 5, `{"n":1}`),
		timer(projectA, "timer-a", 3, `{"n":2}`),
		timer(projectB, "timer-b", 1, `{"n":3}`),
		replaced,
	} {
		if err := putIn(tn.first, s, s.PutTimer, tm); err != nil {
			t.Fatalf("PutTimer %s %s: %v", tm.Project, tm.Key, err)
		}
	}
	want := []Timer{replaced, timer(projectA, "timer-a", 3, `{"n":2}`)}
	if got, err := s.Timers(tn.first, nil, TimerFilter{Projects: []ids.ProjectID{projectA}}); err != nil || !sameRecord(got, want) {
		t.Errorf("Timers of %s: %+v, %v; want %+v", projectA, got, err, want)
	}
	del := func() (bool, error) {
		return inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (bool, error) {
			return s.DeleteTimer(ctx, tx, projectA, "timer-b")
		})
	}
	if deleted, err := del(); err != nil || !deleted {
		t.Errorf("DeleteTimer: %t, %v; want true", deleted, err)
	}
	if deleted, err := del(); err != nil || deleted {
		t.Errorf("DeleteTimer again: %t, %v; want false", deleted, err)
	}
	checkSeq(t, "after four puts and two deletions", s, 5)
	want = []Timer{timer(projectB, "timer-b", 1, `{"n":3}`), timer(projectA, "timer-a", 3, `{"n":2}`)}
	if got, err := s.Timers(tn.first, nil, TimerFilter{}); err != nil || !sameRecord(got, want) {
		t.Errorf("Timers: %+v, %v; want %+v", got, err, want)
	}
}
