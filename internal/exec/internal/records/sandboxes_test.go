package records

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/command"
	"github.com/wangzw/deepflow/internal/exec/internal/lifecycle"
)

func wantLifecycleStateError(t *testing.T, what string, err error, state lifecycle.RecordState) {
	t.Helper()
	var se *lifecycle.StateError
	if !errors.As(err, &se) || se.Record != "sandbox" || se.State != string(state) {
		t.Errorf("%s: error %v, want *lifecycle.StateError for sandbox %s", what, err, state)
	}
}

// in runs fn in one write transaction of the sandbox adapter and fails the
// test when it does not commit.
func (f fixture) in(t *testing.T, ctx context.Context, fn func(tx lifecycle.RecordTx) error) {
	t.Helper()
	if err := f.sandboxes.Update(ctx, func(_ context.Context, tx lifecycle.RecordTx) error { return fn(tx) }); err != nil {
		t.Fatalf("update: %v", err)
	}
}

// TestSandboxRecordsAdapter checks that Update commits or rolls back its
// callback and View reads, and each RecordTx method over the store, with the
// store's state errors mapped to lifecycle's.
func TestSandboxRecordsAdapter(t *testing.T) {
	f := newFixture(t)
	ctx := f.first

	t.Run("commit and rollback", func(t *testing.T) {
		errFn := errors.New("callback failed")
		kept, dropped := newSandboxRecord("", exec.KindSession), newSandboxRecord("", exec.KindSession)
		err := f.sandboxes.Update(ctx, func(_ context.Context, tx lifecycle.RecordTx) error {
			if _, _, err := tx.CreateSandbox(dropped); err != nil {
				return err
			}
			return errFn
		})
		if !errors.Is(err, errFn) || err.Error() != errFn.Error() {
			t.Errorf("Update = %v, want the callback's error as it is", err)
		}
		f.createSandbox(t, ctx, kept)
		if err := f.viewErr(ctx, kept.ID); err != nil {
			t.Errorf("sandbox of a committed update: %v", err)
		}
		wantIs(t, "sandbox of a rolled back update", f.viewErr(ctx, dropped.ID), exec.ErrNoSuchSandbox)
	})

	t.Run("create and find", func(t *testing.T) {
		project := ids.New[ids.ProjectID]()
		s := newSandboxRecord(project, exec.KindDedicated)
		var got, again lifecycle.SandboxRecord
		var created, createdAgain bool
		f.in(t, ctx, func(tx lifecycle.RecordTx) error {
			var err error
			if got, created, err = tx.CreateSandbox(s); err != nil {
				return err
			}
			again, createdAgain, err = tx.CreateSandbox(s)
			return err
		})
		want := s
		want.State = lifecycle.StateCreating
		if !created || createdAgain || !reflect.DeepEqual(got, want) || !reflect.DeepEqual(again, want) {
			t.Errorf("CreateSandbox = %+v, %v then %+v, %v; want %+v, true then false", got, created, again, createdAgain, want)
		}
		err := f.sandboxes.Update(ctx, func(_ context.Context, tx lifecycle.RecordTx) error {
			other := s
			other.Labels = map[string]string{"purpose": "other"}
			_, _, err := tx.CreateSandbox(other)
			wantIs(t, "same key, other labels", err, exec.ErrIdempotencyConflict)
			_, _, err = tx.CreateSandbox(newSandboxRecord(project, exec.KindDedicated))
			wantIs(t, "second dedicated sandbox", err, exec.ErrDedicatedExists)
			_, err = tx.GetSandbox(ids.New[ids.SandboxID]())
			wantIs(t, "unknown sandbox", err, exec.ErrNoSuchSandbox)
			_, err = tx.DedicatedSandbox(ids.New[ids.ProjectID]())
			wantIs(t, "project without a dedicated sandbox", err, exec.ErrNoSuchSandbox)
			_, err = tx.SandboxByBackend("no-such-backend")
			wantIs(t, "unknown backend id", err, exec.ErrNoSuchSandbox)
			wantIs(t, "empty backend id", tx.SetBackend(s.ID, "", t0), exec.ErrInvalidRequest)
			if d, err := tx.DedicatedSandbox(project); err != nil || d.ID != s.ID {
				t.Errorf("DedicatedSandbox = %+v, %v; want %s", d, err, s.ID)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("update: %v", err)
		}
	})

	t.Run("backends signer and transitions", func(t *testing.T) {
		s := f.createSandbox(t, ctx, newSandboxRecord("", exec.KindSession))
		later := t0.Add(time.Hour)
		f.in(t, ctx, func(tx lifecycle.RecordTx) error {
			if err := tx.SetBackend(s.ID, "backend-old", t0); err != nil {
				return err
			}
			if err := tx.SetBackend(s.ID, "backend-new", later); err != nil {
				return err
			}
			if err := tx.SetSigner(s.ID, "signer-1"); err != nil {
				return err
			}
			return tx.TransitionSandbox(s.ID, []lifecycle.RecordState{lifecycle.StateCreating}, lifecycle.StateRunning, later)
		})
		err := f.sandboxes.View(ctx, func(_ context.Context, tx lifecycle.RecordTx) error {
			byOld, err := tx.SandboxByBackend("backend-old")
			if err != nil || byOld.ID != s.ID {
				t.Errorf("SandboxByBackend(old) = %+v, %v; want %s", byOld, err, s.ID)
			}
			backends, err := tx.Backends(s.ID)
			if err != nil || len(backends) != 2 || backends[0].BackendID != "backend-old" || backends[0].RetiredAt == nil ||
				!backends[0].RetiredAt.Equal(later) || backends[1].BackendID != "backend-new" || backends[1].RetiredAt != nil {
				t.Errorf("Backends = %+v, %v; want old retired at %v, then new current", backends, err, later)
			}
			got, err := tx.GetSandbox(s.ID)
			if err != nil || got.State != lifecycle.StateRunning || got.BackendID != "backend-new" || got.SignerCommandID != "signer-1" ||
				got.RunningSince == nil || !got.RunningSince.Equal(later) {
				t.Errorf("GetSandbox = %+v, %v; want running since %v on backend-new with signer-1", got, err, later)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("view: %v", err)
		}
		f.in(t, ctx, func(tx lifecycle.RecordTx) error {
			err := tx.TransitionSandbox(s.ID, []lifecycle.RecordState{lifecycle.StateSuspended}, lifecycle.StateRunning, later)
			wantLifecycleStateError(t, "transition from another state", err, lifecycle.StateRunning)
			err = tx.TransitionSandbox(s.ID, []lifecycle.RecordState{lifecycle.StateRunning}, lifecycle.StateCreating, later)
			wantIs(t, "transition into creating", err, exec.ErrInvalidRequest)
			if err := tx.TransitionSandbox(s.ID, []lifecycle.RecordState{lifecycle.StateRunning}, lifecycle.StateDestroyed, later); err != nil {
				return err
			}
			wantLifecycleStateError(t, "signer of a destroyed sandbox", tx.SetSigner(s.ID, "signer-2"), lifecycle.StateDestroyed)
			wantLifecycleStateError(t, "backend of a destroyed sandbox", tx.SetBackend(s.ID, "backend-3", later), lifecycle.StateDestroyed)
			return nil
		})
	})

	t.Run("begin suspend", func(t *testing.T) {
		s := f.runningSandbox(t, ctx, "backend-suspend")
		r := f.insert(t, ctx, s.ID, exec.CommandStarting)
		err := f.sandboxes.Update(ctx, func(_ context.Context, tx lifecycle.RecordTx) error { return tx.BeginSuspend(s.ID) })
		wantIs(t, "suspend with an unfinished command", err, exec.ErrCommandsRunning)
		f.move(t, ctx, r.ID, exec.CommandStarting, exec.CommandFinished, command.Update{})
		f.in(t, ctx, func(tx lifecycle.RecordTx) error { return tx.BeginSuspend(s.ID) })
		err = f.sandboxes.Update(ctx, func(_ context.Context, tx lifecycle.RecordTx) error { return tx.BeginSuspend(s.ID) })
		wantLifecycleStateError(t, "suspend a suspending sandbox", err, lifecycle.StateSuspending)
	})

	t.Run("end unfinished commands", func(t *testing.T) {
		s := f.runningSandbox(t, ctx, "backend-end")
		neighbour := f.runningSandbox(t, ctx, "backend-neighbour")
		queued := f.insert(t, ctx, s.ID, exec.CommandQueued)
		starting := f.insert(t, ctx, s.ID, exec.CommandStarting)
		running := f.insert(t, ctx, s.ID, exec.CommandStarting)
		f.move(t, ctx, running.ID, exec.CommandStarting, exec.CommandRunning, command.Update{ConfirmedStarted: ptr(true)})
		finished := f.insert(t, ctx, s.ID, exec.CommandStarting)
		finished = f.move(t, ctx, finished.ID, exec.CommandStarting, exec.CommandFinished, command.Update{FinishedAt: &t0})
		other := f.insert(t, ctx, neighbour.ID, exec.CommandStarting)

		at := t0.Add(time.Hour)
		var n int
		f.in(t, ctx, func(tx lifecycle.RecordTx) error {
			var err error
			n, err = tx.EndUnfinishedCommands(s.ID, at)
			return err
		})
		if n != 3 {
			t.Errorf("EndUnfinishedCommands ended %d, want 3", n)
		}
		for _, id := range []ids.CommandID{queued.ID, starting.ID, running.ID} {
			got := f.command(t, ctx, id)
			if got.State != exec.CommandFinished || got.Reason != exec.EndSandboxDestroyed || got.FinishedAt == nil || !got.FinishedAt.Equal(at) {
				t.Errorf("command %s = %+v; want finished, sandbox destroyed, at %v", id, got, at)
			}
		}
		if got := f.command(t, ctx, running.ID); !got.ConfirmedStarted {
			t.Errorf("running command lost its confirmed start: %+v", got)
		}
		if got := f.command(t, ctx, finished.ID); !reflect.DeepEqual(got, finished) {
			t.Errorf("finished command = %+v, want unchanged %+v", got, finished)
		}
		if got := f.command(t, ctx, other.ID); got.State != exec.CommandStarting {
			t.Errorf("command of another sandbox = %+v, want starting", got)
		}
		err := f.sandboxes.Update(ctx, func(_ context.Context, tx lifecycle.RecordTx) error {
			_, err := tx.EndUnfinishedCommands(ids.New[ids.SandboxID](), at)
			wantIs(t, "unknown sandbox", err, exec.ErrNoSuchSandbox)
			_, err = tx.EndUnfinishedCommands("", at)
			wantIs(t, "empty sandbox id", err, exec.ErrNoSuchSandbox)
			return nil
		})
		if err != nil {
			t.Fatalf("update: %v", err)
		}
		if got := f.command(t, ctx, other.ID); got.State != exec.CommandStarting {
			t.Errorf("command of another sandbox after an empty id = %+v, want starting", got)
		}
	})
}
