package assembly

import (
	"errors"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

const (
	// sample1 holds one request of sampleModel and the Bash command sampleTool1.
	sample1     = "logs-main-tools-1.pb"
	sampleModel = "claude-haiku-5-5"
	sampleTool1 = "toolu_01HN99NgZvnWnnQFwwsEdE7v"
	// sampleTool2 is the Bash command of logs-main-tools-2.pb, the batch that
	// follows sample1.
	sampleTool2   = "toolu_01MPe2pG9Z6NZ6jVqDQ7zwrb"
	transcriptOne = "toolu_transcript_only"
)

var (
	sampleTool1At = time.Date(2026, 1, 1, 0, 5, 45, 601_000_000, time.UTC)
	sampleTool2At = time.Date(2026, 1, 1, 0, 28, 59, 751_000_000, time.UTC)
)

// summed is the usage of d's models summed over executors, as agent holds it.
func summed(t *testing.T, d telemetry.RunDetail) agent.Usage {
	t.Helper()
	var u agent.Usage
	for _, m := range d.Models {
		next, err := u.Add(agent.Usage{
			Models: []agent.ModelUsage{{Model: m.Model, Tokens: agent.Tokens(m.Tokens)}}, Cost: m.CostMicroUSD,
		})
		if err != nil {
			t.Fatalf("sum usage: %v", err)
		}
		u = next
	}
	return u
}

// sources returns the tool-use ids of rc's commands with their sources.
func sources(rc telemetry.RunCommands) []string {
	out := make([]string, len(rc.Commands))
	for i, c := range rc.Commands {
		out[i] = c.ToolUseID + "/" + string(c.Source)
	}
	return out
}

func (r *rig) setTranscript(run ids.RunID, cmds ...agent.TranscriptCommand) {
	r.t.Helper()
	if err := r.agent.SetTranscript(run, agent.TranscriptCommands{Commands: cmds}); err != nil {
		r.t.Fatalf("SetTranscript(%s): %v", run, err)
	}
}

func (r *rig) wantBackfill(run ids.RunID, arrived telemetry.RunDetail) {
	r.t.Helper()
	rec, err := r.agent.Run(r.t.Context(), nil, run)
	if err != nil {
		r.t.Fatalf("Run(%s): %v", run, err)
	}
	want := &agent.RunUsage{Usage: summed(r.t, arrived), Source: agent.UsageSourceBackfill, PossiblyLow: true}
	if !reflect.DeepEqual(rec.Usage, want) {
		r.t.Errorf("agent's usage of %s = %+v, want %+v", run, rec.Usage, want)
	}
}

// TestReceiveWriteCompleteRoundTrip checks a run end to end: a received
// request is written, the run that ended without a total is filled from its
// transcript and its summed usage is written back to agent, and after the raw
// events expire the summary and the commands stay.
func TestReceiveWriteCompleteRoundTrip(t *testing.T) {
	r := newRig(t)
	r.mustStart()
	run := startRun(t, r.agent)
	r.post(run, sample1)
	r.flush()
	arrived := r.details(run)[run]
	if arrived.State != telemetry.StatePending || len(arrived.Models) != 1 || arrived.Models[0].Model != sampleModel ||
		arrived.Models[0].Requests != 1 || len(arrived.Tools) != 1 || arrived.Tools[0].Calls != 1 {
		t.Fatalf("detail after the flush = %+v, want one pending request of %s and one command", arrived, sampleModel)
	}
	seq := r.inst.ChangeSeq()

	r.setTranscript(run,
		agent.TranscriptCommand{ToolUseID: sampleTool1, At: sampleTool1At, Command: "ls", Result: agent.CommandSuccess},
		agent.TranscriptCommand{ToolUseID: transcriptOne, At: sampleTool2At, Command: "make check", Result: agent.CommandFailure},
	)
	finishRun(t, r.agent, run, agent.OutcomeStopped, nil)
	rc := r.commandRecords(run)
	wantSources := []string{sampleTool1 + "/telemetry", transcriptOne + "/transcript"}
	if rc.State != telemetry.StateFilled || !slices.Equal(sources(rc), wantSources) {
		t.Errorf("command records = %s %v, want filled %v", rc.State, sources(rc), wantSources)
	}
	r.wantBackfill(run, arrived)
	if got := r.inst.ChangeSeq(); got <= seq {
		t.Errorf("change sequence %d after the completion, want above %d", got, seq)
	}

	r.clk.Advance(2 * settings().RawEventRetention)
	r.flush()
	expired := r.details(run)[run]
	if !expired.EventsExpired || expired.State != telemetry.StateFilled ||
		!reflect.DeepEqual(expired.Models, arrived.Models) || !reflect.DeepEqual(expired.Tools, arrived.Tools) {
		t.Errorf("detail after expiry = %+v, want the same summary, filled, with the events expired", expired)
	}
	if got := r.commandRecords(run); !reflect.DeepEqual(got, rc) {
		t.Errorf("command records after expiry = %+v, want %+v", got, rc)
	}
}

// TestStartMarksBeforeWriterAndStopDrains checks that a restart marks the
// runs it cannot vouch for before anything else and completes them, that
// stopping writes what was received, and that a failed marking fails the
// start without starting the writer.
func TestStartMarksBeforeWriterAndStopDrains(t *testing.T) {
	r := newRig(t)
	r.mustStart()
	pending := startRun(t, r.agent)
	r.post(pending, sample1)
	r.flush()
	if err := r.stop(); err != nil {
		t.Fatalf("stop: %v", err)
	}
	total := &agent.Usage{Models: []agent.ModelUsage{{Model: sampleModel, Tokens: agent.Tokens{Input: 10}}}, Cost: 5}
	finishRun(t, r.agent, pending, agent.OutcomeNoResult, total)
	ended := startRun(t, r.agent)
	finishRun(t, r.agent, ended, agent.OutcomeNoResult, total)
	if got := r.details(pending, ended); got[pending].State != telemetry.StatePending || len(got) != 1 {
		t.Fatalf("details before the restart = %+v, want only %s, pending", got, pending)
	}

	r.build()
	calls := len(r.agent.Calls())
	r.mustStart()
	var first []string
	for _, c := range r.agent.Calls()[calls:][:3] {
		first = append(first, c.Method)
	}
	if !slices.Equal(first, []string{"Runs", "Runs", "ChangeSeq"}) {
		t.Errorf("agent calls of Start begin with %v, want the marking's two reads before the triggers start", first)
	}
	for run, d := range r.waitFinal(pending, ended) {
		if !d.PossiblyIncomplete || d.State != telemetry.StateFilled {
			t.Errorf("%s after the restart = %+v, want flagged and filled", run, d)
		}
	}

	late := startRun(t, r.agent)
	r.post(late, sample1)
	if err := r.stop(); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if d, ok := r.details(late)[late]; !ok || len(d.Models) != 1 {
		t.Errorf("detail of the request offered before Stop = %+v (found %v), want it written", d, ok)
	}
	if err := r.inst.writer.Flush(r.ctx(), late); !errors.Is(err, queue.ErrStopped) {
		t.Errorf("Flush after Stop = %v, want queue.ErrStopped", err)
	}

	f := newRig(t)
	rosterDown := errors.New("roster down")
	f.tenants.err = rosterDown
	queued := startRun(t, f.agent)
	f.post(queued, sample1)
	calls = len(f.agent.Calls())
	if err := f.start(); !errors.Is(err, rosterDown) {
		t.Fatalf("start with a failing marking = %v, want %v", err, rosterDown)
	}
	for _, c := range f.agent.Calls()[calls:] {
		if c.Method == "ChangeSeq" || c.Method == "WaitChange" {
			t.Errorf("the triggers started after a failed marking: agent got %s", c.Method)
		}
	}
	if err := f.stop(); err != nil {
		t.Fatalf("stop after a failed start: %v", err)
	}
	if got := f.details(queued); len(got) != 0 {
		t.Errorf("details after a failed start = %+v, want the queued request unwritten: the writer never started", got)
	}
	if err := f.inst.writer.Flush(f.ctx(), queued); !errors.Is(err, queue.ErrStopped) {
		t.Errorf("Flush after a failed start and Stop = %v, want queue.ErrStopped", err)
	}
}

// TestRefusedAfterTokenEndIsNotAnomaly checks that a run killed without a
// total whose last batch never reached telemetry is filled from its transcript
// and backfilled with the sum of what arrived, with no drop counted for the
// missing batch.
func TestRefusedAfterTokenEndIsNotAnomaly(t *testing.T) {
	r := newRig(t)
	r.mustStart()
	run := startRun(t, r.agent)
	r.post(run, sample1)
	r.flush()
	arrived := r.details(run)[run]

	if _, err := r.agent.Terminate(r.t.Context(), run); err != nil {
		t.Fatalf("Terminate: %v", err)
	}
	r.setTranscript(run,
		agent.TranscriptCommand{ToolUseID: sampleTool1, At: sampleTool1At, Command: "ls", Result: agent.CommandSuccess},
		agent.TranscriptCommand{ToolUseID: sampleTool2, At: sampleTool2At, Command: "ls -la", Result: agent.CommandSuccess},
	)
	finishRun(t, r.agent, run, agent.OutcomeStopped, nil)

	rc := r.commandRecords(run)
	wantSources := []string{sampleTool1 + "/telemetry", sampleTool2 + "/transcript"}
	if rc.State != telemetry.StateFilled || !slices.Equal(sources(rc), wantSources) {
		t.Errorf("command records = %s %v, want filled %v", rc.State, sources(rc), wantSources)
	}
	r.wantBackfill(run, arrived)
	if d := r.details(run)[run]; d.PossiblyIncomplete {
		t.Errorf("detail = %+v, want the run not flagged: telemetry dropped nothing", d)
	}
	drops, err := r.inst.DropCounts(r.ctx(), nil, t0.AddDate(-1, 0, 0), t0.AddDate(1, 0, 0))
	if err != nil || len(drops) != 0 {
		t.Errorf("DropCounts = %+v, %v; want none", drops, err)
	}
}

// TestKindsCoverTelemetryTables checks that the instance's query kinds cover
// every telemetry table of the migrated database and that the command kind
// completes a run through the completer before it reads.
func TestKindsCoverTelemetryTables(t *testing.T) {
	r := newRig(t)
	var tables []string
	q := `SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'telemetry\_%' ESCAPE '\' ORDER BY name`
	if err := r.db.Raw(q).Scan(&tables).Error; err != nil || len(tables) == 0 {
		t.Fatalf("read tables: %v (%d found)", err, len(tables))
	}
	kinds := map[string]querykind.Kind{}
	for _, k := range r.inst.Kinds() {
		kinds[k.Descriptor().Name] = k
	}
	if err := querykind.Coverage(tables, r.inst.Kinds()); err != nil {
		t.Errorf("Coverage(%v) = %v, want nil", tables, err)
	}

	r.inst.writer.Start(r.logCtx())
	t.Cleanup(func() {
		if err := r.stop(); err != nil {
			t.Errorf("stop: %v", err)
		}
	})
	run := startRun(t, r.agent)
	r.post(run, sample1)
	r.setTranscript(run,
		agent.TranscriptCommand{ToolUseID: transcriptOne, At: sampleTool2At, Command: "make check", Result: agent.CommandSuccess},
	)
	finishRun(t, r.agent, run, agent.OutcomeStopped, nil)
	cmd, ok := kinds["telemetry.command"]
	if !ok {
		t.Fatalf("kinds = %v, want telemetry.command among them", slices.Sorted(maps.Keys(kinds)))
	}
	page, err := cmd.List(r.ctx(), nil, querykind.ListRequest{Filter: map[string]any{"run": string(run)}, Limit: 10})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	var got []string
	for _, s := range page.Items {
		got = append(got, s.ID)
	}
	want := []string{string(run) + ":" + sampleTool1, string(run) + ":" + transcriptOne}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("command kind lists %v, want %v including the transcript's command", got, want)
	}
}
