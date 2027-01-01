package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

func wantSandboxState(t *testing.T, ctx context.Context, tx *gorm.DB, id ids.SandboxID, want SandboxState) Sandbox {
	t.Helper()
	got, err := GetSandbox(ctx, tx, id)
	if err != nil {
		t.Fatalf("read sandbox: %v", err)
	}
	if got.State != want {
		t.Fatalf("sandbox is %s, want %s", got.State, want)
	}
	return got
}

func countCommandsWithKey(t *testing.T, ctx context.Context, tx *gorm.DB, key ids.IdempotencyKey) int64 {
	t.Helper()
	var count int64
	if err := tx.WithContext(ctx).Model(&commandRow{}).Where("idempotency_key = ?", key).Count(&count).Error; err != nil {
		t.Fatalf("count commands with key %q: %v", key, err)
	}
	return count
}

func TestSuspendRefusedWithUnfinishedCommand(t *testing.T) {
	tn := openTenants(t)
	ctx := tn.first
	sb := runningSandbox(t, ctx, tn.db, "sb", ids.New[ids.ProjectID]())
	other := runningSandbox(t, ctx, tn.db, "sb-other", ids.New[ids.ProjectID]())
	mustInsertCommand(t, ctx, tn.db, newTestCommand("other-cmd", other.ID, exec.CommandStarting))

	unfinished := []exec.CommandState{exec.CommandQueued, exec.CommandStarting, exec.CommandRunning}
	for _, state := range unfinished {
		initial := state
		if state == exec.CommandRunning {
			initial = exec.CommandStarting
		}
		c := mustInsertCommand(t, ctx, tn.db, newTestCommand(ids.IdempotencyKey("cmd-"+state), sb.ID, initial))
		if state == exec.CommandRunning {
			if _, err := UpdateCommand(ctx, tn.db, c.ID, []exec.CommandState{exec.CommandStarting}, CommandUpdate{State: ptr(state)}); err != nil {
				t.Fatal(err)
			}
		}
		if err := BeginSuspend(ctx, tn.db, sb.ID); !errors.Is(err, exec.ErrCommandsRunning) {
			t.Fatalf("a %s command: error %v, want exec.ErrCommandsRunning", state, err)
		}
		wantSandboxState(t, ctx, tn.db, sb.ID, SandboxRunning)
		finish := CommandUpdate{State: ptr(exec.CommandFinished), Reason: ptr(exec.EndExited)}
		if _, err := UpdateCommand(ctx, tn.db, c.ID, unfinished, finish); err != nil {
			t.Fatal(err)
		}
	}

	if err := BeginSuspend(ctx, tn.db, sb.ID); err != nil {
		t.Fatalf("only finished commands: %v", err)
	}
	got := wantSandboxState(t, ctx, tn.db, sb.ID, SandboxSuspending)
	if got.RunningSince == nil || !got.RunningSince.Equal(sandboxEpoch) {
		t.Errorf("RunningSince %v after the suspend began, want %v", got.RunningSince, sandboxEpoch)
	}
	_, _, err := InsertCommand(ctx, tn.db, newTestCommand("after-suspend", sb.ID, exec.CommandStarting))
	wantCommandStateError(t, err, "sandbox", string(SandboxSuspending))
	if n := countCommandsWithKey(t, ctx, tn.db, "after-suspend"); n != 0 {
		t.Errorf("%d commands written after the suspend began, want 0", n)
	}
	wantStateError(t, BeginSuspend(ctx, tn.db, sb.ID), "sandbox", SandboxSuspending)

	creating := mustCreateSandbox(t, ctx, tn.db, newTestSandbox("sb-creating", "", exec.KindSession))
	wantStateError(t, BeginSuspend(ctx, tn.db, creating.ID), "sandbox", SandboxCreating)
	suspended := runningSandbox(t, ctx, tn.db, "sb-suspended", "")
	mustTransition(t, ctx, tn.db, suspended.ID, SandboxRunning, SandboxSuspended)
	wantStateError(t, BeginSuspend(ctx, tn.db, suspended.ID), "sandbox", SandboxSuspended)
	destroyed := mustCreateSandbox(t, ctx, tn.db, newTestSandbox("sb-destroyed", "", exec.KindSession))
	mustTransition(t, ctx, tn.db, destroyed.ID, SandboxCreating, SandboxDestroyed)
	wantStateError(t, BeginSuspend(ctx, tn.db, destroyed.ID), "sandbox", SandboxDestroyed)

	if err := BeginSuspend(ctx, tn.db, ids.New[ids.SandboxID]()); !errors.Is(err, exec.ErrNoSuchSandbox) {
		t.Errorf("unknown sandbox: error %v, want exec.ErrNoSuchSandbox", err)
	}
	if err := BeginSuspend(tn.second, tn.db, other.ID); !errors.Is(err, exec.ErrNoSuchSandbox) {
		t.Errorf("another tenant's sandbox: error %v, want exec.ErrNoSuchSandbox", err)
	}
}

// TestSuspendAndStartExclusive races a suspend against a new command in the
// same running sandbox, each in its own transaction, and checks that exactly
// one of them is registered in every round.
func TestSuspendAndStartExclusive(t *testing.T) {
	tn := openTenants(t)
	ctx := tn.first
	const rounds = 32
	suspends, starts := 0, 0
	for round := range rounds {
		sb := runningSandbox(t, ctx, tn.db, ids.IdempotencyKey(fmt.Sprintf("sb-%d", round)), ids.New[ids.ProjectID]())
		key := ids.IdempotencyKey(fmt.Sprintf("cmd-%d", round))
		var suspendErr, insertErr error
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			suspendErr = db.Transact(ctx, tn.db, func(ctx context.Context, tx *gorm.DB) error {
				return BeginSuspend(ctx, tx, sb.ID)
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			insertErr = db.Transact(ctx, tn.db, func(ctx context.Context, tx *gorm.DB) error {
				_, _, err := InsertCommand(ctx, tx, newTestCommand(key, sb.ID, exec.CommandStarting))
				return err
			})
		}()
		close(start)
		wg.Wait()

		if errors.Is(suspendErr, db.ErrBusy) || errors.Is(insertErr, db.ErrBusy) {
			t.Fatalf("round %d: busy database: suspend error %v, insert error %v", round, suspendErr, insertErr)
		}
		after, err := GetSandbox(ctx, tn.db, sb.ID)
		if err != nil {
			t.Fatalf("round %d: read sandbox: %v", round, err)
		}
		commands := countCommandsWithKey(t, ctx, tn.db, key)
		var se *StateError
		switch {
		case suspendErr == nil && errors.As(insertErr, &se) && se.Record == "sandbox" && se.State == string(SandboxSuspending):
			if after.State != SandboxSuspending || commands != 0 {
				t.Fatalf("round %d: the suspend won, but the sandbox is %s with %d commands", round, after.State, commands)
			}
			suspends++
		case insertErr == nil && errors.Is(suspendErr, exec.ErrCommandsRunning):
			if after.State != SandboxRunning || commands != 1 {
				t.Fatalf("round %d: the command won, but the sandbox is %s with %d commands", round, after.State, commands)
			}
			starts++
		default:
			t.Fatalf("round %d: suspend error %v, insert error %v; want exactly one to succeed and the other refused", round, suspendErr, insertErr)
		}
	}
	t.Logf("the suspend won %d rounds, the command %d", suspends, starts)
}
