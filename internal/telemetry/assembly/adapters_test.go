package assembly

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/agenttest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
)

type callerFunc func(ctx context.Context) (agent.Caller, error)

func (f callerFunc) CallerOf(ctx context.Context) (agent.Caller, error) { return f(ctx) }

type transcriptFunc func(ctx context.Context, run ids.RunID) (agent.TranscriptCommands, error)

func (f transcriptFunc) RunCommands(ctx context.Context, run ids.RunID) (agent.TranscriptCommands, error) {
	return f(ctx, run)
}

type backfillFunc func(ctx context.Context, tx *gorm.DB, run ids.RunID, u agent.UsageBackfill) error

func (f backfillFunc) BackfillUsage(ctx context.Context, tx *gorm.DB, run ids.RunID, u agent.UsageBackfill) error {
	return f(ctx, tx, run, u)
}

// startRun starts a run of an engineer session in f.
func startRun(t *testing.T, f *agenttest.Fake) ids.RunID {
	t.Helper()
	st, err := f.Start(t.Context(), engineerStart())
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	return st.Run
}

func engineerStart() agent.StartRequest {
	return agent.StartRequest{
		Key:          ids.IdempotencyKey("key-" + string(ids.New[ids.ItemID]())),
		Kind:         agent.KindEngineer,
		Owner:        agent.Owner{Project: ids.New[ids.ProjectID](), Item: ids.New[ids.ItemID]()},
		Message:      "# Work",
		AllowedKinds: []string{"work_item_done"},
	}
}

func finishRun(t *testing.T, f *agenttest.Fake, run ids.RunID, kind agent.OutcomeKind, u *agent.Usage) {
	t.Helper()
	if err := f.FinishRun(run, agent.Outcome{Kind: kind}, u); err != nil {
		t.Fatalf("FinishRun(%s): %v", run, err)
	}
}

func endedAt(t *testing.T, f *agenttest.Fake, run ids.RunID) time.Time {
	t.Helper()
	rec, err := f.Run(t.Context(), nil, run)
	if err != nil {
		t.Fatalf("Run(%s): %v", run, err)
	}
	return rec.EndedAt
}

// TestCallersAdapter checks that the caller's tenant and run are passed on,
// that agent's no-caller error becomes telemetry's and that any other error
// passes through.
func TestCallersAdapter(t *testing.T) {
	f := agenttest.New()
	c := callers{src: f}
	run := ids.New[ids.RunID]()
	ctx := agenttest.WithCaller(t.Context(), agent.Caller{
		Tenant: tenantA, Run: run, Session: ids.New[ids.SessionID](), Kind: agent.KindEngineer, Live: true,
	})
	if got, err := c.CallerOf(ctx); err != nil || got != (telemetry.Caller{Tenant: tenantA, Run: run}) {
		t.Errorf("CallerOf = %+v, %v; want tenant %s, run %s", got, err, tenantA, run)
	}
	if _, err := c.CallerOf(t.Context()); !errors.Is(err, telemetry.ErrNoCaller) {
		t.Errorf("CallerOf without a caller = %v, want telemetry.ErrNoCaller", err)
	}
	wrapped := callers{src: callerFunc(func(context.Context) (agent.Caller, error) {
		return agent.Caller{}, fmt.Errorf("gate: %w", agent.ErrNoCaller)
	})}
	if _, err := wrapped.CallerOf(t.Context()); !errors.Is(err, telemetry.ErrNoCaller) {
		t.Errorf("CallerOf with a wrapped no-caller error = %v, want telemetry.ErrNoCaller", err)
	}
	boom := errors.New("caller store down")
	failing := callers{src: callerFunc(func(context.Context) (agent.Caller, error) { return agent.Caller{}, boom })}
	if _, err := failing.CallerOf(t.Context()); !errors.Is(err, boom) || errors.Is(err, telemetry.ErrNoCaller) {
		t.Errorf("CallerOf with another error = %v, want it passed through", err)
	}
}

// TestRunRecordsAdapter checks how run records become run infos for each kind
// of run, the bounds of EndedSince, the runs Running lists, that an unknown
// run is absent from Infos and that the waiter is agent's.
func TestRunRecordsAdapter(t *testing.T) {
	f := agenttest.New()
	ctx := t.Context()
	running := startRun(t, f)
	withTotal := startRun(t, f)
	finishRun(t, f, withTotal, agent.OutcomeNoResult, &agent.Usage{
		Models: []agent.ModelUsage{{Model: "claude-a", Tokens: agent.Tokens{Input: 1}}},
	})
	noTotal := startRun(t, f)
	finishRun(t, f, noTotal, agent.OutcomeStopped, nil)
	lost := startRun(t, f)
	finishRun(t, f, lost, agent.OutcomeLost, nil)
	terminated := startRun(t, f)
	if _, err := f.Terminate(ctx, terminated); err != nil {
		t.Fatalf("Terminate: %v", err)
	}
	finishRun(t, f, terminated, agent.OutcomeStopped, nil)
	f.ScriptNotStarted(agent.NotStartedNoCapacity, nil, "")
	var ns *agent.NotStartedError
	if _, err := f.Start(ctx, engineerStart()); !errors.As(err, &ns) {
		t.Fatalf("scripted Start = %v, want a NotStartedError", err)
	}
	neverStarted := ns.Run
	unknown := ids.New[ids.RunID]()

	rr := runRecords{src: f}
	want := map[ids.RunID]telemetry.RunInfo{
		running:      {Run: running},
		withTotal:    {Run: withTotal, Ended: true, EndedAt: endedAt(t, f, withTotal), HasTotal: true},
		noTotal:      {Run: noTotal, Ended: true, EndedAt: endedAt(t, f, noTotal)},
		lost:         {Run: lost, Ended: true, EndedAt: endedAt(t, f, lost), Lost: true},
		terminated:   {Run: terminated, Ended: true, EndedAt: endedAt(t, f, terminated), TerminatedByUser: true},
		neverStarted: {Run: neverStarted, Ended: true, EndedAt: endedAt(t, f, neverStarted), NeverStarted: true},
	}
	all := []ids.RunID{running, withTotal, noTotal, lost, terminated, neverStarted, unknown}
	if got, err := rr.Infos(ctx, all); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("Infos = %+v, %v; want %+v", got, err, want)
	}
	if got, err := rr.Infos(ctx, nil); err != nil || len(got) != 0 {
		t.Errorf("Infos of no runs = %+v, %v; want none", got, err)
	}

	if got, err := rr.Running(ctx); err != nil || !slices.Equal(got, []ids.RunID{running}) {
		t.Errorf("Running = %v, %v; want [%s]", got, err, running)
	}
	ended, err := rr.EndedSince(ctx, endedAt(t, f, noTotal))
	if err != nil {
		t.Fatalf("EndedSince: %v", err)
	}
	var endedRuns []ids.RunID
	for _, info := range ended {
		if info != want[info.Run] {
			t.Errorf("EndedSince gave %+v, want %+v", info, want[info.Run])
		}
		endedRuns = append(endedRuns, info.Run)
	}
	if !slices.Equal(endedRuns, []ids.RunID{noTotal, lost, terminated, neverStarted}) {
		t.Errorf("EndedSince the end of %s = %v, want it and the runs that ended after it", noTotal, endedRuns)
	}
	if got, err := rr.EndedSince(ctx, endedAt(t, f, neverStarted).Add(time.Nanosecond)); err != nil || len(got) != 0 {
		t.Errorf("EndedSince after the last end = %+v, %v; want none", got, err)
	}

	if rr.ChangeSeq() != f.ChangeSeq() {
		t.Errorf("ChangeSeq = %d, want agent's %d", rr.ChangeSeq(), f.ChangeSeq())
	}
	if seq, err := rr.WaitChange(ctx, 0); err != nil || seq != f.ChangeSeq() {
		t.Errorf("WaitChange(0) = %d, %v; want agent's %d", seq, err, f.ChangeSeq())
	}
}

// TestTranscriptsAdapter checks how transcript commands are mapped: results,
// source, executor, the text cut at the limit with its full length, an
// unreadable transcript, an unknown run and another error.
func TestTranscriptsAdapter(t *testing.T) {
	f := agenttest.New()
	ctx := t.Context()
	tr := transcripts{src: f, limit: 8}
	run := startRun(t, f)
	err := f.SetTranscript(run, agent.TranscriptCommands{Commands: []agent.TranscriptCommand{
		{ToolUseID: "toolu_1", At: t0, Command: "ls", Result: agent.CommandSuccess},
		{ToolUseID: "toolu_2", Executor: "sub-1", At: t0.Add(time.Second), Command: "make test-all", Result: agent.CommandFailure},
		{ToolUseID: "toolu_3", At: t0.Add(2 * time.Second), Command: "ls 日本語", Result: agent.CommandUnknown},
		{ToolUseID: "toolu_4", At: t0.Add(3 * time.Second), Command: "pwd", Result: "interrupted"},
	}})
	if err != nil {
		t.Fatalf("SetTranscript: %v", err)
	}
	want := telemetry.TranscriptCommands{Commands: []telemetry.Command{
		{
			ToolUseID: "toolu_1", At: t0, CommandText: telemetry.CommandText{Text: "ls", FullLength: 2},
			Result: telemetry.ResultSuccess, Source: telemetry.SourceTranscript,
		},
		{
			ToolUseID: "toolu_2", At: t0.Add(time.Second), CommandText: telemetry.CommandText{Text: "make tes", FullLength: 13},
			Result: telemetry.ResultFailure, Executor: "sub-1", Source: telemetry.SourceTranscript,
		},
		{
			ToolUseID: "toolu_3", At: t0.Add(2 * time.Second), CommandText: telemetry.CommandText{Text: "ls 日", FullLength: 12},
			Result: telemetry.ResultUnknown, Source: telemetry.SourceTranscript,
		},
		{
			ToolUseID: "toolu_4", At: t0.Add(3 * time.Second), CommandText: telemetry.CommandText{Text: "pwd", FullLength: 3},
			Result: telemetry.ResultUnknown, Source: telemetry.SourceTranscript,
		},
	}}
	if got, err := tr.RunCommands(ctx, run); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("RunCommands = %+v, %v; want %+v", got, err, want)
	}

	gone := startRun(t, f)
	if err := f.SetTranscript(gone, agent.TranscriptCommands{Unreadable: true, Reason: "transcript is gone"}); err != nil {
		t.Fatalf("SetTranscript: %v", err)
	}
	wantGone := telemetry.TranscriptCommands{Unreadable: true, Reason: "transcript is gone"}
	if got, err := tr.RunCommands(ctx, gone); err != nil || !reflect.DeepEqual(got, wantGone) {
		t.Errorf("RunCommands of an unreadable transcript = %+v, %v; want %+v", got, err, wantGone)
	}

	if _, err := tr.RunCommands(ctx, ids.New[ids.RunID]()); !errors.Is(err, telemetry.ErrUnknownRun) {
		t.Errorf("RunCommands of an unknown run = %v, want telemetry.ErrUnknownRun", err)
	}
	boom := errors.New("sandbox unreachable")
	failing := transcripts{src: transcriptFunc(func(context.Context, ids.RunID) (agent.TranscriptCommands, error) {
		return agent.TranscriptCommands{}, boom
	}), limit: 8}
	if _, err := failing.RunCommands(ctx, run); !errors.Is(err, boom) {
		t.Errorf("RunCommands with another error = %v, want it passed through", err)
	}
}

// TestUsageBackfillerAdapter checks that the models, cost and flag reach
// agent as a backfill with a cost, that the transaction is passed unchanged,
// and that agent's two errors become telemetry's.
func TestUsageBackfillerAdapter(t *testing.T) {
	f := agenttest.New()
	ctx := t.Context()
	b := backfiller{src: f}
	tx := &gorm.DB{}

	lost := startRun(t, f)
	finishRun(t, f, lost, agent.OutcomeLost, nil)
	u := telemetry.UsageBackfill{
		Models: []telemetry.ModelTokens{
			{Model: "claude-a", Tokens: telemetry.Tokens{Input: 1, Output: 2, CacheRead: 3, CacheWrite: 4}},
			{Model: "claude-b", Tokens: telemetry.Tokens{Input: 5, Output: 6, CacheRead: 7, CacheWrite: 8}},
		},
		CostMicroUSD: 1234,
		PossiblyLow:  true,
	}
	if err := b.BackfillUsage(ctx, tx, lost, u); err != nil {
		t.Fatalf("BackfillUsage: %v", err)
	}
	want := &agent.RunUsage{
		Usage: agent.Usage{Models: []agent.ModelUsage{
			{Model: "claude-a", Tokens: agent.Tokens{Input: 1, Output: 2, CacheRead: 3, CacheWrite: 4}},
			{Model: "claude-b", Tokens: agent.Tokens{Input: 5, Output: 6, CacheRead: 7, CacheWrite: 8}},
		}, Cost: 1234},
		Source:      agent.UsageSourceBackfill,
		PossiblyLow: true,
	}
	if rec, err := f.Run(ctx, nil, lost); err != nil || !reflect.DeepEqual(rec.Usage, want) {
		t.Errorf("agent's usage of %s = %+v, %v; want %+v", lost, rec.Usage, err, want)
	}

	stopped := startRun(t, f)
	finishRun(t, f, stopped, agent.OutcomeStopped, nil)
	if err := b.BackfillUsage(ctx, tx, stopped, telemetry.UsageBackfill{}); err != nil {
		t.Fatalf("BackfillUsage of nothing: %v", err)
	}
	wantZero := &agent.RunUsage{Source: agent.UsageSourceBackfill}
	if rec, err := f.Run(ctx, nil, stopped); err != nil || !reflect.DeepEqual(rec.Usage, wantZero) {
		t.Errorf("agent's usage of %s = %+v, %v; want %+v", stopped, rec.Usage, err, wantZero)
	}

	var gotTx *gorm.DB
	recording := backfiller{src: backfillFunc(func(_ context.Context, tx *gorm.DB, _ ids.RunID, _ agent.UsageBackfill) error {
		gotTx = tx
		return nil
	})}
	if err := recording.BackfillUsage(ctx, tx, lost, u); err != nil || gotTx != tx {
		t.Errorf("BackfillUsage passed tx %p (error %v), want %p", gotTx, err, tx)
	}

	withTotal := startRun(t, f)
	finishRun(t, f, withTotal, agent.OutcomeNoResult, &agent.Usage{Cost: 1})
	running := startRun(t, f)
	for _, tc := range []struct {
		name string
		run  ids.RunID
		want error
	}{
		{"unknown run", ids.New[ids.RunID](), telemetry.ErrUnknownRun},
		{"run with a total", withTotal, telemetry.ErrNotBackfillable},
		{"running run", running, telemetry.ErrNotBackfillable},
	} {
		if err := b.BackfillUsage(ctx, tx, tc.run, u); !errors.Is(err, tc.want) {
			t.Errorf("BackfillUsage of a %s = %v, want %v", tc.name, err, tc.want)
		}
	}
	boom := errors.New("database is read-only")
	failing := backfiller{src: backfillFunc(func(context.Context, *gorm.DB, ids.RunID, agent.UsageBackfill) error { return boom })}
	if err := failing.BackfillUsage(ctx, tx, lost, u); !errors.Is(err, boom) {
		t.Errorf("BackfillUsage with another error = %v, want it passed through", err)
	}
}
