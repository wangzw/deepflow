package complete

import (
	"errors"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

// TestCommandRecordsCompletesOnTheSpot checks that command records of a run
// that just ended include its last queued command, and which runs come back
// pending or absent.
func TestCommandRecordsCompletesOnTheSpot(t *testing.T) {
	r := newRig(t)
	ctx := r.ctx(tenantA)
	r.store(tenantA, "ended", bash(1, "T1", "ls"))
	r.flusher.leave(queue.Batch{Tenant: tenantA, Run: "ended", Events: []queue.Event{bash(2, "T2", "make")}})
	r.store(tenantA, "running", bash(1, "T5", "ls"))
	r.runs.set(tenantA, endedRun("ended"), telemetry.RunInfo{Run: "running"}, endedRun("agent-only"))

	got, err := r.c.CommandRecords(ctx, []ids.RunID{"ended", "running", "nobody", "agent-only", "ended"})
	if err != nil {
		t.Fatalf("CommandRecords: %v", err)
	}

	for run, want := range map[ids.RunID]struct {
		state telemetry.CompletionState
		ids   []string
	}{
		"ended":      {telemetry.StateIntact, []string{"T1/telemetry", "T2/telemetry"}},
		"running":    {telemetry.StatePending, []string{"T5/telemetry"}},
		"agent-only": {telemetry.StateIntact, []string{}},
	} {
		rc, ok := got[run]
		if !ok {
			t.Errorf("%s absent", run)
			continue
		}
		if rc.State != want.state || !slices.Equal(toolUseIDs(rc), want.ids) {
			t.Errorf("%s: %s %v, want %s %v", run, rc.State, toolUseIDs(rc), want.state, want.ids)
		}
	}
	if _, ok := got["nobody"]; ok || len(got) != 3 {
		t.Errorf("records of %d runs %v, want ended, running and agent-only", len(got), got)
	}

	r.store(tenantA, "failing", bash(1, "T7", "ls"))
	r.mark(tenantA, "failing")
	r.runs.set(tenantA, endedRun("failing"))
	r.transcripts.set("failing", readable(transcriptCommand(1, "T7", "ls"), transcriptCommand(2, "T8", "pwd")))
	r.applier.failAfter(errors.New("commit refused"))

	got, err = r.c.CommandRecords(ctx, []ids.RunID{"failing"})
	if err != nil {
		t.Fatalf("CommandRecords with a failing write: %v", err)
	}
	if rc := got["failing"]; rc.State != telemetry.StatePending || !slices.Equal(toolUseIDs(rc), []string{"T7/telemetry"}) {
		t.Errorf("failing: %s %v, want pending [T7/telemetry]", rc.State, toolUseIDs(rc))
	}
}
