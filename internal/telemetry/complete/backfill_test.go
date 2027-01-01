package complete

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/internal/store"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

// markInTx is a backfill hook that writes a row through the backfill's
// transaction, so that the test sees whether that write was kept.
func markInTx(ctx context.Context, tx *gorm.DB, _ ids.RunID) error {
	return store.MarkPossiblyIncomplete(ctx, tx, []ids.RunID{"backfill-marker"})
}

func lostWithoutTotal(run ids.RunID) telemetry.RunInfo {
	info := endedRun(run)
	info.HasTotal, info.Lost = false, true
	return info
}

// TestBackfillWritesPerModelSum checks that a run without a total gets its
// usage summed per model over the executors written back in the completion's
// transaction, and that nothing else of the run changes.
func TestBackfillWritesPerModelSum(t *testing.T) {
	r := newRig(t)
	ctx := r.ctx(tenantA)
	r.store(tenantA, "R2",
		request(1, telemetry.MainSession, "opus", 10, 100),
		request(2, "sub-1", "opus", 20, 200),
		request(3, "sub-2", "haiku", 5, 7),
		request(4, telemetry.MainSession, "haiku", 1, 3),
		bash(5, "T4", "ls"),
	)
	r.runs.set(tenantA, lostWithoutTotal("R2"))
	r.transcripts.set("R2", readable(transcriptCommand(5, "T4", "ls")))
	before, beforeCommands := r.mustDetail(tenantA, "R2"), r.commands(tenantA, "R2").Commands
	r.usage.setHook(markInTx)
	r.applier.failAfter(errors.New("commit refused"))
	seq := r.seq.ChangeSeq()

	r.c.CompleteEnded(ctx, []ids.RunID{"R2"})

	if n := len(r.usage.calls()); n != 1 {
		t.Fatalf("%d backfill calls, want 1", n)
	}
	if _, ok := r.detail(tenantA, "backfill-marker"); ok {
		t.Error("the backfill's write outlived the rolled back completion")
	}
	if d := r.mustDetail(tenantA, "R2"); d.State != telemetry.StatePending {
		t.Errorf("state %s after the rollback, want pending", d.State)
	}

	r.applier.failAfter(nil)
	r.c.CompleteEnded(ctx, []ids.RunID{"R2"})

	calls := r.usage.calls()
	if len(calls) != 2 {
		t.Fatalf("%d backfill calls, want 2", len(calls))
	}
	want := telemetry.UsageBackfill{
		Models: []telemetry.ModelTokens{
			{Model: "haiku", Tokens: telemetry.Tokens{Input: 6, Output: 12, CacheRead: 18, CacheWrite: 24}},
			{Model: "opus", Tokens: telemetry.Tokens{Input: 30, Output: 60, CacheRead: 90, CacheWrite: 120}},
		},
		CostMicroUSD: 310,
		PossiblyLow:  true,
	}
	if got := calls[1]; got.run != "R2" || !reflect.DeepEqual(got.u, want) {
		t.Errorf("backfill of %s with %+v, want R2 with %+v", got.run, got.u, want)
	}
	if _, ok := r.detail(tenantA, "backfill-marker"); !ok {
		t.Error("the backfill's write was not committed with the completion")
	}
	after := r.mustDetail(tenantA, "R2")
	if after.State != telemetry.StateFilled {
		t.Errorf("state %s, want filled", after.State)
	}
	if !reflect.DeepEqual(after.Models, before.Models) || !reflect.DeepEqual(after.Tools, before.Tools) {
		t.Errorf("summary changed from %+v to %+v", before, after)
	}
	if got := r.commands(tenantA, "R2").Commands; !reflect.DeepEqual(got, beforeCommands) {
		t.Errorf("commands changed from %+v to %+v", beforeCommands, got)
	}
	if got := r.seq.ChangeSeq(); got != seq+1 {
		t.Errorf("change sequence rose from %d to %d, want one step", seq, got)
	}
}

// TestBackfillOverflowLeavesPending checks that a usage sum that overflows
// fails the completion and leaves the run pending.
func TestBackfillOverflowLeavesPending(t *testing.T) {
	for _, tc := range []struct {
		name   string
		events []queue.Event
	}{
		{name: "tokens", events: []queue.Event{
			{Sequence: 1, Kind: queue.KindAPIRequest, Time: at(1), Model: "opus", Tokens: telemetry.Tokens{Input: math.MaxInt64 - 1}},
			{Sequence: 2, Kind: queue.KindAPIRequest, Time: at(2), Executor: "sub-1", Model: "opus", Tokens: telemetry.Tokens{Input: 10}},
		}},
		{name: "cost", events: []queue.Event{
			{Sequence: 1, Kind: queue.KindAPIRequest, Time: at(1), Model: "opus", CostMicroUSD: math.MaxInt64 - 1},
			{Sequence: 2, Kind: queue.KindAPIRequest, Time: at(2), Model: "haiku", CostMicroUSD: 10},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.store(tenantA, "run-1", tc.events...)
			r.runs.set(tenantA, lostWithoutTotal("run-1"))
			r.transcripts.set("run-1", readable(transcriptCommand(3, "T7", "ls")))
			seq := r.seq.ChangeSeq()

			r.c.CompleteEnded(r.ctx(tenantA), []ids.RunID{"run-1"})

			if calls := r.usage.calls(); len(calls) != 0 {
				t.Errorf("backfill calls %+v, want none", calls)
			}
			rc := r.commands(tenantA, "run-1")
			if rc.State != telemetry.StatePending || len(rc.Commands) != 0 {
				t.Errorf("record %+v, want pending without commands", rc)
			}
			if got := r.seq.ChangeSeq(); got != seq {
				t.Errorf("change sequence %d, want %d", got, seq)
			}
		})
	}
}

// TestBackfillNotBackfillableStillCompletes checks that agent refusing the
// backfill undoes only the backfill, and that a run without events is backfilled
// with zero usage.
func TestBackfillNotBackfillableStillCompletes(t *testing.T) {
	r := newRig(t)
	r.runs.set(tenantA, lostWithoutTotal("run-1"))
	r.transcripts.set("run-1", readable(transcriptCommand(1, "T8", "ls")))
	r.usage.setHook(func(ctx context.Context, tx *gorm.DB, run ids.RunID) error {
		if err := markInTx(ctx, tx, run); err != nil {
			return err
		}
		return fmt.Errorf("agent: %w", telemetry.ErrNotBackfillable)
	})

	r.c.CompleteEnded(r.ctx(tenantA), []ids.RunID{"run-1"})

	calls := r.usage.calls()
	if len(calls) != 1 {
		t.Fatalf("%d backfill calls, want 1", len(calls))
	}
	if u := calls[0].u; len(u.Models) != 0 || u.CostMicroUSD != 0 || !u.PossiblyLow {
		t.Errorf("backfill of a run without events %+v, want zero usage, possibly low", u)
	}
	rc := r.commands(tenantA, "run-1")
	if rc.State != telemetry.StateFilled {
		t.Errorf("state %s, want filled", rc.State)
	}
	if got := toolUseIDs(rc); !slices.Equal(got, []string{"T8/transcript"}) {
		t.Errorf("commands %v, want [T8/transcript]", got)
	}
	if _, ok := r.detail(tenantA, "backfill-marker"); ok {
		t.Error("the refused backfill's write was kept")
	}
}
