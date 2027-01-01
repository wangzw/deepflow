package complete

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

// TestNewNamesEveryMissingField checks that New refuses an empty Config and
// names every field.
func TestNewNamesEveryMissingField(t *testing.T) {
	_, err := New(Config{})
	if err == nil {
		t.Fatal("New(Config{}) succeeded")
	}
	for _, field := range []string{
		"DB", "Tenants", "Flusher", "Applier", "Runs", "Transcripts", "Usage", "Seq", "Clock", "CommandTextLimit",
	} {
		if !strings.Contains(err.Error(), "telemetry/complete: "+field+" ") {
			t.Errorf("error %q does not name %s", err, field)
		}
	}
}

// TestCompleteIntactWithoutTranscript checks that a plain ended run with a
// total becomes intact without a transcript read or a backfill.
func TestCompleteIntactWithoutTranscript(t *testing.T) {
	r := newRig(t)
	r.store(tenantA, "run-1", request(1, telemetry.MainSession, "opus", 10, 100), bash(2, "T1", "ls"))
	r.runs.set(tenantA, endedRun("run-1"))

	r.c.CompleteEnded(r.ctx(tenantA), []ids.RunID{"run-1"})

	if d := r.mustDetail(tenantA, "run-1"); d.State != telemetry.StateIntact {
		t.Errorf("state %s, want intact", d.State)
	}
	if got := r.flusher.Flushed(); !slices.Equal(got, []ids.RunID{"run-1"}) {
		t.Errorf("flushed %v, want [run-1]", got)
	}
	if n := r.transcripts.callsOf("run-1"); n != 0 {
		t.Errorf("%d transcript calls, want none", n)
	}
	if calls := r.usage.calls(); len(calls) != 0 {
		t.Errorf("backfill calls %v, want none", calls)
	}
}

// TestCompleteFilledFromTranscript checks, on R1 of the walk-through, that a
// flagged run gets the command only its transcript has, becomes filled with
// its summary unchanged, and is completed once.
func TestCompleteFilledFromTranscript(t *testing.T) {
	r := newRig(t)
	ctx := r.ctx(tenantA)
	r.store(tenantA, "R1", request(1, telemetry.MainSession, "opus", 10, 100), bash(2, "T1", "ls"))
	r.mark(tenantA, "R1")
	r.store(tenantA, "R1", bash(4, "T3", "make test"))
	r.runs.set(tenantA, endedRun("R1"))
	r.transcripts.set("R1", readable(
		transcriptCommand(2, "T1", "ls"), transcriptCommand(3, "T2", "git status"), transcriptCommand(4, "T3", "make test"),
	))
	before := r.mustDetail(tenantA, "R1")

	r.c.CompleteEnded(ctx, []ids.RunID{"R1"})

	rc := r.commands(tenantA, "R1")
	if rc.State != telemetry.StateFilled {
		t.Errorf("state %s, want filled", rc.State)
	}
	want := []string{"T1/telemetry", "T2/transcript", "T3/telemetry"}
	if got := toolUseIDs(rc); !slices.Equal(got, want) {
		t.Errorf("commands %v, want %v", got, want)
	}
	after := r.mustDetail(tenantA, "R1")
	if !reflect.DeepEqual(after.Models, before.Models) || !reflect.DeepEqual(after.Tools, before.Tools) {
		t.Errorf("summary changed from %+v to %+v", before, after)
	}

	r.c.CompleteEnded(ctx, []ids.RunID{"R1"})

	if again := r.commands(tenantA, "R1"); !reflect.DeepEqual(again, rc) {
		t.Errorf("second completion changed the record from %+v to %+v", rc, again)
	}
	if n := r.transcripts.callsOf("R1"); n != 1 {
		t.Errorf("%d transcript calls, want 1", n)
	}
	if got := r.flusher.Flushed(); len(got) != 1 {
		t.Errorf("flushed %v, want one flush", got)
	}
	if calls := r.usage.calls(); len(calls) != 0 {
		t.Errorf("backfill calls %v for a run with a total", calls)
	}
}

// TestCompleteUnreadableIsIncomplete checks that an unreadable transcript makes
// the run incomplete and is not read again.
func TestCompleteUnreadableIsIncomplete(t *testing.T) {
	r := newRig(t)
	ctx := r.ctx(tenantA)
	r.store(tenantA, "run-1", bash(1, "T1", "ls"))
	r.mark(tenantA, "run-1")
	r.runs.set(tenantA, endedRun("run-1"))
	r.transcripts.set("run-1", telemetry.TranscriptCommands{Unreadable: true, Reason: "no transcript file"})

	r.c.CompleteEnded(ctx, []ids.RunID{"run-1"})
	r.c.CompleteEnded(ctx, []ids.RunID{"run-1"})

	rc := r.commands(tenantA, "run-1")
	if rc.State != telemetry.StateIncomplete {
		t.Errorf("state %s, want incomplete", rc.State)
	}
	if got := toolUseIDs(rc); !slices.Equal(got, []string{"T1/telemetry"}) {
		t.Errorf("commands %v, want [T1/telemetry]", got)
	}
	if n := r.transcripts.callsOf("run-1"); n != 1 {
		t.Errorf("%d transcript calls, want 1", n)
	}
	if lines := r.logs.matching("no transcript file"); len(lines) != 1 {
		t.Errorf("log lines with the reason %q, want one", lines)
	}
}

// TestCompleteReadsTranscriptForLostOrTerminated checks which of agent's facts
// and the stored flag lead to a transcript read.
func TestCompleteReadsTranscriptForLostOrTerminated(t *testing.T) {
	for _, tc := range []struct {
		name  string
		edit  func(*telemetry.RunInfo)
		flag  bool
		reads bool
	}{
		{name: "lost", edit: func(i *telemetry.RunInfo) { i.Lost = true }, reads: true},
		{name: "terminated by user", edit: func(i *telemetry.RunInfo) { i.TerminatedByUser = true }, reads: true},
		{name: "no total", edit: func(i *telemetry.RunInfo) { i.HasTotal = false }, reads: true},
		{name: "flagged", flag: true, reads: true},
		{name: "plain"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.store(tenantA, "run-1", bash(1, "T1", "ls"))
			if tc.flag {
				r.mark(tenantA, "run-1")
			}
			info := endedRun("run-1")
			if tc.edit != nil {
				tc.edit(&info)
			}
			r.runs.set(tenantA, info)
			r.transcripts.set("run-1", readable(transcriptCommand(1, "T1", "ls"), transcriptCommand(2, "T2", "pwd")))

			r.c.CompleteEnded(r.ctx(tenantA), []ids.RunID{"run-1"})

			rc := r.commands(tenantA, "run-1")
			wantState, wantIDs, wantCalls := telemetry.StateIntact, []string{"T1/telemetry"}, 0
			if tc.reads {
				wantState, wantIDs, wantCalls = telemetry.StateFilled, []string{"T1/telemetry", "T2/transcript"}, 1
			}
			if rc.State != wantState {
				t.Errorf("state %s, want %s", rc.State, wantState)
			}
			if got := toolUseIDs(rc); !slices.Equal(got, wantIDs) {
				t.Errorf("commands %v, want %v", got, wantIDs)
			}
			if n := r.transcripts.callsOf("run-1"); n != wantCalls {
				t.Errorf("%d transcript calls, want %d", n, wantCalls)
			}
		})
	}
}

// TestCompleteWriteFailureLeavesPending checks that a failed completion write
// leaves nothing behind and a later completion succeeds.
func TestCompleteWriteFailureLeavesPending(t *testing.T) {
	r := newRig(t)
	ctx := r.ctx(tenantA)
	r.store(tenantA, "run-1", bash(1, "T1", "ls"))
	r.mark(tenantA, "run-1")
	r.runs.set(tenantA, endedRun("run-1"))
	r.transcripts.set("run-1", readable(transcriptCommand(1, "T1", "ls"), transcriptCommand(2, "T2", "pwd")))
	r.applier.failAfter(errors.New("commit refused"))
	seq := r.seq.ChangeSeq()

	r.c.CompleteEnded(ctx, []ids.RunID{"run-1"})

	rc := r.commands(tenantA, "run-1")
	if rc.State != telemetry.StatePending {
		t.Errorf("state %s after a failed write, want pending", rc.State)
	}
	if got := toolUseIDs(rc); !slices.Equal(got, []string{"T1/telemetry"}) {
		t.Errorf("commands %v after a failed write, want [T1/telemetry]", got)
	}
	if got := r.seq.ChangeSeq(); got != seq {
		t.Errorf("change sequence %d after a failed write, want %d", got, seq)
	}

	r.applier.failAfter(nil)
	r.c.CompleteEnded(ctx, []ids.RunID{"run-1"})

	rc = r.commands(tenantA, "run-1")
	if rc.State != telemetry.StateFilled {
		t.Errorf("state %s after the retry, want filled", rc.State)
	}
	if got := toolUseIDs(rc); !slices.Equal(got, []string{"T1/telemetry", "T2/transcript"}) {
		t.Errorf("commands %v after the retry, want T1 and T2", got)
	}
}

// TestCompleteSkipsUnendedUnknownAndNeverStarted checks that running, unknown
// and never-started runs are not completed.
func TestCompleteSkipsUnendedUnknownAndNeverStarted(t *testing.T) {
	r := newRig(t)
	r.runs.set(tenantA,
		telemetry.RunInfo{Run: "running"},
		telemetry.RunInfo{Run: "never", Ended: true, EndedAt: t0, NeverStarted: true},
	)

	r.c.CompleteEnded(r.ctx(tenantA), []ids.RunID{"running", "unknown", "never"})

	if got := r.flusher.Flushed(); len(got) != 0 {
		t.Errorf("flushed %v, want none", got)
	}
	if got := r.calls.all(); len(got) != 0 {
		t.Errorf("port calls %v, want none", got)
	}
	for _, run := range []ids.RunID{"running", "unknown", "never"} {
		if _, ok := r.detail(tenantA, run); ok {
			t.Errorf("run %s got a row", run)
		}
	}
}

// TestCompleteFlushFirstAndAbandonsOnFlushError checks that the flush precedes
// the transcript read and that a failed flush leaves the run pending.
func TestCompleteFlushFirstAndAbandonsOnFlushError(t *testing.T) {
	setup := func(t *testing.T) *rig {
		r := newRig(t)
		r.store(tenantA, "run-1", bash(1, "T1", "ls"))
		r.mark(tenantA, "run-1")
		r.runs.set(tenantA, endedRun("run-1"))
		return r
	}
	checkPending := func(t *testing.T, r *rig) {
		t.Helper()
		if d := r.mustDetail(tenantA, "run-1"); d.State != telemetry.StatePending {
			t.Errorf("state %s, want pending", d.State)
		}
		if n := r.transcripts.callsOf("run-1"); n != 0 {
			t.Errorf("%d transcript calls after a failed flush, want none", n)
		}
	}

	t.Run("flush before transcript", func(t *testing.T) {
		r := setup(t)
		r.c.CompleteEnded(r.ctx(tenantA), []ids.RunID{"run-1"})
		if got, want := r.calls.all(), []string{"flush run-1", "transcript run-1"}; !slices.Equal(got, want) {
			t.Errorf("calls %v, want %v", got, want)
		}
	})
	t.Run("writer stopped", func(t *testing.T) {
		r := setup(t)
		r.flusher.SetError(queue.ErrStopped)
		r.c.CompleteEnded(r.ctx(tenantA), []ids.RunID{"run-1"})
		checkPending(t, r)
	})
	t.Run("context ended", func(t *testing.T) {
		r := setup(t)
		ctx, cancel := context.WithCancel(r.ctx(tenantA))
		defer cancel()
		r.flusher.onFlush(cancel)
		r.c.CompleteEnded(ctx, []ids.RunID{"run-1"})
		checkPending(t, r)
	})
}

// TestTranscriptFieldsBounded checks how a transcript's tool-use ids,
// executors and results are bounded before they are stored.
func TestTranscriptFieldsBounded(t *testing.T) {
	r := newRig(t)
	longID := strings.Repeat("a", 255) + "é" + "-rest"
	cutID := telemetry.TruncateCommand(longID, shortFieldLimit).Text
	longExecutor := strings.Repeat("s", 254) + "日本"
	r.store(tenantA, "run-1", bash(1, cutID, "ls"))
	r.mark(tenantA, "run-1")
	r.runs.set(tenantA, endedRun("run-1"))
	sub := transcriptCommand(2, "T2", "pwd")
	sub.Executor = telemetry.Executor(longExecutor)
	sub.Result = "interrupted"
	r.transcripts.set("run-1", readable(
		transcriptCommand(1, longID, "ls"), sub, transcriptCommand(3, "", "echo"),
	))

	r.c.CompleteEnded(r.ctx(tenantA), []ids.RunID{"run-1"})

	rc := r.commands(tenantA, "run-1")
	if got, want := toolUseIDs(rc), []string{cutID + "/telemetry", "T2/transcript"}; !slices.Equal(got, want) {
		t.Fatalf("commands %v, want %v", got, want)
	}
	if len(cutID) != 255 {
		t.Errorf("cut id has %d bytes, want 255", len(cutID))
	}
	exec := string(rc.Commands[1].Executor)
	if len(exec) != 254 || !utf8.ValidString(exec) || !strings.HasPrefix(longExecutor, exec) {
		t.Errorf("executor cut to %d bytes %q, want the first 254 bytes", len(exec), exec)
	}
	if res := rc.Commands[1].Result; res != telemetry.ResultUnknown {
		t.Errorf("result %q, want unknown", res)
	}
	if lines := r.logs.matching("without a tool-use id"); len(lines) != 1 || !strings.Contains(lines[0], "count=1") {
		t.Errorf("log lines %q, want one counting 1 skipped command", lines)
	}
}

// expectErrorLine fails the test unless a line logged at Error level
// contains msg and attr.
func expectErrorLine(t *testing.T, r *rig, msg, attr string) {
	t.Helper()
	for _, line := range r.logs.errorLines() {
		if strings.Contains(line, msg) && strings.Contains(line, attr) {
			return
		}
	}
	t.Errorf("no line at Error level has %q and %q; logged %q", msg, attr, r.logs.matching(""))
}

// failReads makes every read of table on r's database fail with err.
func failReads(t *testing.T, r *rig, table string, err error) {
	t.Helper()
	reg := r.db.Callback().Query().Before("gorm:query").Register("test:fail-read", func(tx *gorm.DB) {
		if tx.Statement.Table == table {
			_ = tx.AddError(err)
		}
	})
	if reg != nil {
		t.Fatalf("register callback: %v", reg)
	}
}

// TestCompleteEndedCancelledLogsNothing checks that a read of CompleteEnded
// that fails because its ctx ended is not logged at any level and leaves the
// run pending.
func TestCompleteEndedCancelledLogsNothing(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail bool
	}{
		{name: "agent's read fails", fail: true},
		{name: "stored states read after the end", fail: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.store(tenantA, "run-1", bash(1, "T1", "ls"))
			r.runs.set(tenantA, endedRun("run-1"))
			hook, entered := holdUntilCancelled("Infos", tc.fail)
			r.runs.hook.set(hook)
			ctx, cancel := context.WithCancel(r.ctx(tenantA))
			defer cancel()

			done := async(func() { r.c.CompleteEnded(ctx, []ids.RunID{"run-1"}) })
			receive(t, entered, "CompleteEnded to ask agent for the runs")
			cancel()
			receive(t, done, "CompleteEnded to return")

			if lines := r.logs.completionLines(); len(lines) != 0 {
				t.Errorf("a completion whose ctx ended logged %q", lines)
			}
			if d := r.mustDetail(tenantA, "run-1"); d.State != telemetry.StatePending {
				t.Errorf("state %s, want pending", d.State)
			}
		})
	}
}

// TestCompleteEndedFailureLogsError checks that a read of CompleteEnded that
// fails while its ctx is live is logged at Error level with its class.
func TestCompleteEndedFailureLogsError(t *testing.T) {
	t.Run("agent's run records", func(t *testing.T) {
		r := newRig(t)
		r.runs.set(tenantA, endedRun("run-1"))
		r.runs.hook.set(failCall("Infos", errors.New("agent down")))
		r.c.CompleteEnded(r.ctx(tenantA), []ids.RunID{"run-1"})
		expectErrorLine(t, r, "could not read agent's run records", "error=failed")
	})
	t.Run("stored states", func(t *testing.T) {
		r := newRig(t)
		r.runs.set(tenantA, endedRun("run-1"))
		failReads(t, r, "telemetry_runs", errors.New("read refused"))
		r.c.CompleteEnded(r.ctx(tenantA), []ids.RunID{"run-1"})
		expectErrorLine(t, r, "could not read the runs' states", "error=failed")
	})
}
