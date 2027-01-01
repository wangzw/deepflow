package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/train"
)

func renewAction(s *Store, a ActionRecord, keepFailures bool, got *ActionRecord) writeFn {
	return func(ctx context.Context, tx *gorm.DB) (err error) {
		*got, err = s.RenewAction(ctx, tx, a, keepFailures)
		return err
	}
}

// TestRenewAction checks that RenewAction reopens only a finished action,
// with a Seq above every other of its project, the given payload, next try
// and creation time, and its failures kept or cleared as asked, and that it
// refuses an unfinished action, another kind, target, entry or segment, an
// unknown key and a call outside Transact, changing nothing.
func TestRenewAction(t *testing.T) {
	s, tn := openSeqStore(t)
	first := mustAddAction(t, s, tn.first, testAction(projA, "key-a"))
	mustAddAction(t, s, tn.first, testAction(projA, "key-b"))
	other := mustAddAction(t, s, tn.second, testAction(projA, "key-a"))

	failed := first
	failed.CommandID, failed.Step, failed.Result = "command-1", "started", json.RawMessage(`{"exit": 1}`)
	failed.Attempts, failed.NextTryAt, failed.FirstFailedAt, failed.LastError = 3, minutes(4), minutes(2), "step failed"
	failed.BlockedClass, failed.BlockedDirectory = train.BlockedProjectSandbox, "/data/src"
	failed.BlockedCredentials, failed.FinishedAt = []string{"A_KEY"}, minutes(5)
	var got ActionRecord
	mustCommit(t, s, tn.first, updateAction(s, failed, &got))

	renew := testAction(projA, "key-a")
	renew.Payload, renew.NextTryAt, renew.CreatedAt = json.RawMessage(`{"branch": "train/9"}`), minutes(7), minutes(6)
	renew.Seq, renew.Attempts, renew.LastError, renew.FinishedAt = 1, 9, "given", minutes(9)
	mustCommit(t, s, tn.first, renewAction(s, renew, true, &got))
	kept := failed
	kept.Seq, kept.Payload, kept.NextTryAt, kept.CreatedAt = 3, renew.Payload, renew.NextTryAt, renew.CreatedAt
	kept.CommandID, kept.Step, kept.Result, kept.FinishedAt = "", "", nil, time.Time{}
	checkRecord(t, "renewed keeping failures", got, kept)
	checkNames(t, "actions after the renewal", readActions(t, s, tn.first, projA), nil, actionName, "key-b2", "key-a3")
	checkRecord(t, "the other tenant's key-a", readActions(t, s, tn.second, projA)[0], other)

	if err := commit(t, s, tn.first, renewAction(s, renew, true, &got)); !errors.Is(err, ErrConflict) {
		t.Errorf("RenewAction of an unfinished action: %v, want ErrConflict", err)
	}
	checkRecord(t, "key-a after the refused renewal", readActions(t, s, tn.first, projA)[1], kept)

	done := kept
	done.Result, done.FinishedAt = json.RawMessage(`{"tip": "c"}`), minutes(8)
	mustCommit(t, s, tn.first, updateAction(s, done, &got))
	renew.CreatedAt = minutes(10)
	mustCommit(t, s, tn.first, renewAction(s, renew, false, &got))
	cleared := kept
	cleared.Seq, cleared.CreatedAt = 4, renew.CreatedAt
	cleared.Attempts, cleared.FirstFailedAt, cleared.LastError = 0, time.Time{}, ""
	cleared.BlockedClass, cleared.BlockedDirectory, cleared.BlockedCredentials = "", "", nil
	checkRecord(t, "renewed clearing failures", got, cleared)
	checkRecord(t, "stored key-a", readActions(t, s, tn.first, projA)[1], cleared)

	finishedB := readActions(t, s, tn.first, projA)[0]
	finishedB.FinishedAt = minutes(3)
	mustCommit(t, s, tn.first, updateAction(s, finishedB, &got))
	for _, c := range []struct {
		field  string
		change func(*ActionRecord)
	}{
		{"ActionRecord.Kind", func(a *ActionRecord) { a.Kind = train.ActionFetch }},
		{"ActionRecord.Target", func(a *ActionRecord) { a.Target = "release" }},
		{"ActionRecord.Entry", func(a *ActionRecord) { a.Entry = 4 }},
		{"ActionRecord.Segment", func(a *ActionRecord) { a.Segment = 0 }},
	} {
		a := testAction(projA, "key-b")
		c.change(&a)
		checkRefused(t, "RenewAction with another "+c.field, commit(t, s, tn.first, renewAction(s, a, false, &got)), ErrConflict, c.field)
	}
	for _, c := range []struct {
		field  string
		change func(*ActionRecord)
	}{
		{"ActionRecord.Kind", func(a *ActionRecord) { a.Kind = "" }},
		{"ActionRecord.CreatedAt", func(a *ActionRecord) { a.CreatedAt = time.Time{} }},
		{"ActionRecord.Payload", func(a *ActionRecord) { a.Payload = json.RawMessage(`{`) }},
	} {
		a := testAction(projA, "key-b")
		c.change(&a)
		checkRefused(t, "RenewAction without a valid "+c.field, commit(t, s, tn.first, renewAction(s, a, false, &got)), ErrInvalid, c.field)
	}
	checkRecord(t, "key-b after the refused renewals", readActions(t, s, tn.first, projA)[0], finishedB)

	for _, c := range []struct {
		name string
		ctx  context.Context
		a    ActionRecord
	}{
		{"an unknown key", tn.first, testAction(projA, "key-z")},
		{"another project", tn.first, testAction(projB, "key-b")},
		{"another tenant", tn.second, testAction(projA, "key-b")},
	} {
		if err := commit(t, s, c.ctx, renewAction(s, c.a, false, &got)); !errors.Is(err, ErrNotFound) {
			t.Errorf("RenewAction of %s: %v, want ErrNotFound", c.name, err)
		}
	}
	if _, err := s.RenewAction(tn.first, tn.db, testAction(projA, "key-b"), false); !errors.Is(err, ErrOutsideTransact) {
		t.Errorf("RenewAction outside Transact: %v, want ErrOutsideTransact", err)
	}
	checkNames(t, "actions at the end", readActions(t, s, tn.first, projA), nil, actionName, "key-b2", "key-a4")
}
