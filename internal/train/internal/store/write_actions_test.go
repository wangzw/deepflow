package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

func testAction(project ids.ProjectID, key ids.IdempotencyKey) ActionRecord {
	return ActionRecord{
		Project: project, Key: key, Kind: train.ActionPush, Target: "main", Entry: 2, Segment: 3,
		Payload: json.RawMessage(`{"branch": "train/main/3"}`), CreatedAt: minutes(1),
	}
}

// addAction adds a and keeps what AddAction returned in got and added.
func addAction(s *Store, a ActionRecord, got *ActionRecord, added *bool) writeFn {
	return func(ctx context.Context, tx *gorm.DB) (err error) {
		*got, *added, err = s.AddAction(ctx, tx, a)
		return err
	}
}

func mustAddAction(t *testing.T, s *Store, ctx context.Context, a ActionRecord) ActionRecord {
	t.Helper()
	var got ActionRecord
	var added bool
	mustCommit(t, s, ctx, addAction(s, a, &got, &added))
	if !added {
		t.Fatalf("AddAction(%s) returned a stored action", a.Key)
	}
	return got
}

// updateAction updates a and keeps what UpdateAction returned in got.
func updateAction(s *Store, a ActionRecord, got *ActionRecord) writeFn {
	return func(ctx context.Context, tx *gorm.DB) (err error) {
		*got, err = s.UpdateAction(ctx, tx, a)
		return err
	}
}

func pruneActions(s *Store, project ids.ProjectID, before time.Time, n *int) writeFn {
	return func(ctx context.Context, tx *gorm.DB) (err error) {
		*n, err = s.PruneActions(ctx, tx, project, before)
		return err
	}
}

func readActions(t *testing.T, s *Store, ctx context.Context, project ids.ProjectID) []ActionRecord {
	t.Helper()
	got, err := s.Actions(ctx, nil, ActionFilter{Projects: []ids.ProjectID{project}})
	if err != nil {
		t.Fatalf("Actions(%s): %v", project, err)
	}
	return got
}

// actionName names an action by its key and Seq, such as "key-a2".
func actionName(a ActionRecord) string { return fmt.Sprintf("%s%d", a.Key, a.Seq) }

// TestActionInsertOrGetByKey checks that AddAction records an action with
// the next Seq of its project, in recording order whatever Seq it is given,
// and that a repeated key with equal kind, target, entry, segment and
// payload returns the first action and false and changes nothing.
func TestActionInsertOrGetByKey(t *testing.T) {
	s, tn := openSeqStore(t)
	var got ActionRecord
	var added bool
	for i, key := range []ids.IdempotencyKey{"key-c", "key-a", "key-b"} {
		a := testAction(projA, key)
		a.Seq = 7
		mustCommit(t, s, tn.first, addAction(s, a, &got, &added))
		a.Seq = int64(i + 1)
		if !added {
			t.Errorf("AddAction(%s) returned a stored action", key)
		}
		checkRecord(t, "added "+string(key), got, a)
	}
	for _, other := range []struct {
		name string
		ctx  context.Context
		p    ids.ProjectID
	}{{"another project", tn.first, projB}, {"another tenant", tn.second, projA}} {
		if a := mustAddAction(t, s, other.ctx, testAction(other.p, "key-a")); a.Seq != 1 {
			t.Errorf("Seq of the first action of %s = %d, want 1", other.name, a.Seq)
		}
	}

	again := testAction(projA, "key-a")
	again.Seq, again.Step, again.Attempts, again.CreatedAt = 9, "pushed", 3, minutes(9)
	again.Result, again.FinishedAt = json.RawMessage(`{"tip": "c"}`), minutes(9)
	mustCommit(t, s, tn.first, addAction(s, again, &got, &added))
	first := testAction(projA, "key-a")
	first.Seq = 2
	if added {
		t.Error("AddAction of a recorded key returned true")
	}
	checkRecord(t, "AddAction of a recorded key", got, first)
	actions := readActions(t, s, tn.first, projA)
	checkNames(t, "actions", actions, nil, actionName, "key-c1", "key-a2", "key-b3")
	if len(actions) == 3 {
		checkRecord(t, "stored key-a", actions[1], first)
	}
}

// TestActionKeyConflict checks that a recorded key added again with another
// kind, target, entry, segment or payload is ErrConflict naming the field
// and changes nothing, also when two transactions add the key at once.
func TestActionKeyConflict(t *testing.T) {
	s, tn := openSeqStore(t)
	first := mustAddAction(t, s, tn.first, testAction(projA, "key-a"))
	changes := []struct {
		field  string
		change func(*ActionRecord)
	}{
		{"ActionRecord.Kind", func(a *ActionRecord) { a.Kind = train.ActionFetch }},
		{"ActionRecord.Target", func(a *ActionRecord) { a.Target = "release" }},
		{"ActionRecord.Entry", func(a *ActionRecord) { a.Entry = 4 }},
		{"ActionRecord.Segment", func(a *ActionRecord) { a.Segment = 0 }},
		{"ActionRecord.Payload", func(a *ActionRecord) { a.Payload = json.RawMessage(`{"branch": "train/main/4"}`) }},
		{"ActionRecord.Payload", func(a *ActionRecord) { a.Payload = nil }},
	}
	var got ActionRecord
	var added bool
	for _, c := range changes {
		a := testAction(projA, "key-a")
		c.change(&a)
		checkRefused(t, "AddAction with another "+c.field, commit(t, s, tn.first, addAction(s, a, &got, &added)), ErrConflict, c.field)
	}
	checkNames(t, "actions after the conflicts", readActions(t, s, tn.first, projA), nil, actionName, "key-a1")
	checkRecord(t, "stored key-a", readActions(t, s, tn.first, projA)[0], first)

	var (
		errs    [2]error
		inserts [2]bool
		wg      sync.WaitGroup
	)
	start := make(chan struct{})
	for i, kind := range []train.ActionKind{train.ActionFetch, train.ActionReplay} {
		a := testAction(projA, "key-race")
		a.Kind = kind
		wg.Go(func() {
			<-start
			errs[i] = s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) (err error) {
				_, inserts[i], err = s.AddAction(ctx, tx, a)
				return err
			})
		})
	}
	close(start)
	wg.Wait()
	winner := 0
	if errs[0] != nil {
		winner = 1
	}
	if errs[winner] != nil || !inserts[winner] || !errors.Is(errs[1-winner], ErrConflict) {
		t.Fatalf("racing AddAction: errors %v, inserted %v; want one insert and one ErrConflict", errs, inserts)
	}
	raced, err := s.Actions(tn.first, nil, ActionFilter{Keys: []ids.IdempotencyKey{"key-race"}})
	checkNames(t, "raced actions", raced, err, func(a ActionRecord) string { return string(a.Kind) },
		string([]train.ActionKind{train.ActionFetch, train.ActionReplay}[winner]))
}

// TestActionUpdateAndFinish checks that UpdateAction sets the mutable fields,
// keeps the stored values of the others whatever it is given, and returns
// the action as stored; that a finished action refuses change with
// ErrConflict; and that an unknown key, in the project and tenant, is
// ErrNotFound.
func TestActionUpdateAndFinish(t *testing.T) {
	s, tn := openSeqStore(t)
	first := mustAddAction(t, s, tn.first, testAction(projA, "key-a"))

	update := first
	update.Seq, update.Kind, update.Target, update.Entry, update.Segment = 5, train.ActionFetch, "release", 9, 9
	update.Payload, update.CreatedAt = json.RawMessage(`{"other": true}`), minutes(8)
	update.CommandID, update.Step, update.Result = "command-1", "pushed", json.RawMessage(`{"tip": "c"}`)
	update.Attempts, update.NextTryAt, update.LastError = 2, minutes(3), "push refused"
	want := first
	want.CommandID, want.Step, want.Result = update.CommandID, update.Step, update.Result
	want.Attempts, want.NextTryAt, want.LastError = update.Attempts, update.NextTryAt, update.LastError
	var got ActionRecord
	mustCommit(t, s, tn.first, updateAction(s, update, &got))
	checkRecord(t, "UpdateAction returned", got, want)
	checkRecord(t, "updated key-a", readActions(t, s, tn.first, projA)[0], want)

	finish := want
	finish.Attempts, finish.NextTryAt, finish.LastError, finish.FinishedAt = 3, time.Time{}, "", minutes(4)
	mustCommit(t, s, tn.first, updateAction(s, finish, &got))
	checkRecord(t, "finished key-a", readActions(t, s, tn.first, projA)[0], finish)

	late := finish
	late.LastError = "late"
	if err := commit(t, s, tn.first, updateAction(s, late, &got)); !errors.Is(err, ErrConflict) {
		t.Errorf("UpdateAction of a finished action: %v, want ErrConflict", err)
	}
	checkRecord(t, "finished key-a after the refused update", readActions(t, s, tn.first, projA)[0], finish)

	for _, c := range []struct {
		name string
		ctx  context.Context
		a    ActionRecord
	}{
		{"an unknown key", tn.first, testAction(projA, "key-b")},
		{"another project", tn.first, testAction(projB, "key-a")},
		{"another tenant", tn.second, testAction(projA, "key-a")},
	} {
		if err := commit(t, s, c.ctx, updateAction(s, c.a, &got)); !errors.Is(err, ErrNotFound) {
			t.Errorf("UpdateAction of %s: %v, want ErrNotFound", c.name, err)
		}
	}
}

// TestActionBlockedFields checks that UpdateAction sets the blocked fields
// as the executor reports a consecutive failure, credential names in their
// order, and clears them after a success, an empty list reading back nil.
func TestActionBlockedFields(t *testing.T) {
	s, tn := openSeqStore(t)
	first := mustAddAction(t, s, tn.first, testAction(projA, "key-a"))

	blocked := first
	blocked.Attempts, blocked.FirstFailedAt, blocked.LastError = 3, minutes(2), "credential missing"
	blocked.BlockedClass, blocked.BlockedDirectory = train.BlockedCredential, "/data/src"
	blocked.BlockedCredentials = []string{"Z_KEY", "A_KEY"}
	var got ActionRecord
	mustCommit(t, s, tn.first, updateAction(s, blocked, &got))
	checkRecord(t, "blocked key-a", readActions(t, s, tn.first, projA)[0], blocked)

	cleared := blocked
	cleared.Attempts, cleared.FirstFailedAt, cleared.LastError, cleared.Step = 4, time.Time{}, "", "pushed"
	cleared.BlockedClass, cleared.BlockedDirectory, cleared.BlockedCredentials = "", "", []string{}
	mustCommit(t, s, tn.first, updateAction(s, cleared, &got))
	cleared.BlockedCredentials = nil
	checkRecord(t, "cleared key-a", readActions(t, s, tn.first, projA)[0], cleared)
}

// TestPruneActions checks that PruneActions deletes only the project's
// actions finished before the cutoff, never an unfinished one and never the
// project's action with the largest Seq, so that the next action added gets
// a Seq no action had before.
func TestPruneActions(t *testing.T) {
	s, tn := openSeqStore(t)
	finished := map[ids.IdempotencyKey]time.Time{"key-e": minutes(1), "key-c": minutes(5), "key-b": minutes(2), "key-a": minutes(3)}
	for _, key := range []ids.IdempotencyKey{"key-e", "key-d", "key-c", "key-b", "key-a"} {
		a := testAction(projA, key)
		a.FinishedAt = finished[key]
		mustAddAction(t, s, tn.first, a)
	}
	for _, ctx := range []context.Context{tn.first, tn.second} {
		a := testAction(projB, "key-a")
		a.FinishedAt = minutes(1)
		mustAddAction(t, s, ctx, a)
	}
	a := testAction(projA, "key-a")
	a.FinishedAt = minutes(1)
	mustAddAction(t, s, tn.second, a)

	var n int
	mustCommit(t, s, tn.first, pruneActions(s, projA, minutes(5), &n))
	if n != 2 {
		t.Errorf("PruneActions before minute 5 deleted %d actions, want 2", n)
	}
	checkNames(t, "actions after the first prune", readActions(t, s, tn.first, projA), nil, actionName, "key-d2", "key-c3", "key-a5")
	checkNames(t, "actions of the other project", readActions(t, s, tn.first, projB), nil, actionName, "key-a1")
	checkNames(t, "actions of the other tenant", readActions(t, s, tn.second, projA), nil, actionName, "key-a1")

	mustAddAction(t, s, tn.first, testAction(projA, "key-f"))
	mustCommit(t, s, tn.first, pruneActions(s, projA, minutes(10), &n))
	if n != 2 {
		t.Errorf("PruneActions before minute 10 deleted %d actions, want 2", n)
	}
	checkNames(t, "actions after the second prune", readActions(t, s, tn.first, projA), nil, actionName, "key-d2", "key-f6")

	var got ActionRecord
	finish := readActions(t, s, tn.first, projA)[1]
	finish.FinishedAt = minutes(6)
	mustCommit(t, s, tn.first, updateAction(s, finish, &got))
	mustCommit(t, s, tn.first, pruneActions(s, projA, minutes(99), &n))
	if n != 0 {
		t.Errorf("PruneActions of the newest finished action deleted %d actions, want 0", n)
	}
	mustAddAction(t, s, tn.first, testAction(projA, "key-g"))
	checkNames(t, "actions after the last prune", readActions(t, s, tn.first, projA), nil, actionName, "key-d2", "key-f6", "key-g7")
}

// TestPruneActionsKeepsKeys checks that PruneActions keeps a finished action
// under a key it is told to keep, however old it is, and deletes the others.
func TestPruneActionsKeepsKeys(t *testing.T) {
	s, tn := openSeqStore(t)
	for _, key := range []ids.IdempotencyKey{"key-a", "key-b", "key-c", "key-d"} {
		a := testAction(projA, key)
		a.FinishedAt = minutes(1)
		mustAddAction(t, s, tn.first, a)
	}
	var n int
	mustCommit(t, s, tn.first, func(ctx context.Context, tx *gorm.DB) (err error) {
		n, err = s.PruneActions(ctx, tx, projA, minutes(5), "key-a", "key-c")
		return err
	})
	if n != 1 {
		t.Errorf("PruneActions with two keys kept deleted %d actions, want 1", n)
	}
	checkNames(t, "actions after the prune", readActions(t, s, tn.first, projA), nil, actionName, "key-a1", "key-c3", "key-d4")
}
