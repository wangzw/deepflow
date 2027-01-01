package line

import (
	"context"
	"errors"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// TestDeliverFinishesAndApplies checks that Deliver runs finish, applies the
// result and runs the rounds in one commit, and that an error of finish, a
// context ended before the start and an unknown target change nothing.
func TestDeliverFinishesAndApplies(t *testing.T) {
	b := newBench(t)
	b.mustSubmit("main", "x")
	done := core.FetchDone{Key: b.driveTo(is[core.Fetch]).action.Key()}
	errFinish := errors.New("finish failed")
	finish := func(fail error) func(context.Context, *gorm.DB) error {
		return func(ctx context.Context, tx *gorm.DB) error {
			r := store.BaseCheckRecord{Project: benchProject, Base: "b1", CommandDigest: "d", Passed: true, RecordedAt: epoch}
			_, _, err := b.store.PutBaseCheck(ctx, tx, r)
			return errors.Join(err, fail)
		}
	}
	finished := func() bool {
		_, ok, err := b.store.BaseCheck(b.ctx, nil, benchProject, "b1", "d")
		if err != nil {
			t.Fatalf("BaseCheck: %v", err)
		}
		return ok
	}
	step := func() core.BuildStep { return entryOf(t, b.branch("main"), "x").Build.Step }
	seq := b.store.ChangeSeq()

	ended, cancel := context.WithCancel(b.ctx)
	cancel()
	if err := b.lines.Deliver(ended, benchProject, "main", done, finish(nil)); !errors.Is(err, context.Canceled) {
		t.Errorf("Deliver with an ended context = %v, want %v", err, context.Canceled)
	}
	if err := b.lines.Deliver(b.ctx, benchProject, "main", done, finish(errFinish)); !errors.Is(err, errFinish) {
		t.Errorf("Deliver with finish failing = %v, want %v", err, errFinish)
	}
	if err := b.lines.Deliver(b.ctx, benchProject, "hotfix", done, nil); err == nil {
		t.Error("Deliver to a target branch without a row gave no error")
	}
	if finished() || step() != core.StepFetch || b.store.ChangeSeq() != seq {
		t.Fatalf("after failed deliveries: finished %v, step %s, sequence %d; want nothing changed", finished(), step(), b.store.ChangeSeq())
	}

	mark := b.rec.mark()
	if err := b.lines.Deliver(b.ctx, benchProject, "main", done, finish(nil)); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if !finished() || step() != core.StepReplay {
		t.Errorf("after the delivery: finished %v, step %s; want finished and replay", finished(), step())
	}
	b.wantOneCommit(mark, seq, "main", is[core.Replay])
}
