package assembly

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
)

// callerSource is what the callers adapter calls of agent.Callers.
type callerSource interface {
	CallerOf(ctx context.Context) (agent.Caller, error)
}

// runSource is what the run records adapter calls of agent.Reads.
type runSource interface {
	changeseq.Waiter
	Runs(ctx context.Context, tx *gorm.DB, q agent.RunQuery) ([]agent.RunRecord, error)
}

// transcriptSource is what the transcripts adapter calls of
// agent.TelemetrySupport.
type transcriptSource interface {
	RunCommands(ctx context.Context, run ids.RunID) (agent.TranscriptCommands, error)
}

// backfillSource is what the usage backfiller adapter calls of
// agent.TelemetrySupport.
type backfillSource interface {
	BackfillUsage(ctx context.Context, tx *gorm.DB, run ids.RunID, u agent.UsageBackfill) error
}

var (
	_ callerSource     = agent.Callers(nil)
	_ runSource        = agent.Reads(nil)
	_ transcriptSource = agent.TelemetrySupport(nil)
	_ backfillSource   = agent.TelemetrySupport(nil)

	_ telemetry.Callers         = callers{}
	_ telemetry.RunRecords      = runRecords{}
	_ telemetry.Transcripts     = transcripts{}
	_ telemetry.UsageBackfiller = backfiller{}
)

// callers is telemetry.Callers over agent's caller reader.
type callers struct {
	src callerSource
}

func (c callers) CallerOf(ctx context.Context) (telemetry.Caller, error) {
	got, err := c.src.CallerOf(ctx)
	if errors.Is(err, agent.ErrNoCaller) {
		return telemetry.Caller{}, telemetry.ErrNoCaller
	}
	if err != nil {
		return telemetry.Caller{}, err
	}
	return telemetry.Caller{Tenant: got.Tenant, Run: got.Run}, nil
}

// runRecords is telemetry.RunRecords over agent's run records, read in
// read-only transactions of agent's own.
type runRecords struct {
	src runSource
}

func (r runRecords) ChangeSeq() uint64 { return r.src.ChangeSeq() }

func (r runRecords) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	return r.src.WaitChange(ctx, seen)
}

func (r runRecords) Infos(ctx context.Context, runs []ids.RunID) (map[ids.RunID]telemetry.RunInfo, error) {
	out := map[ids.RunID]telemetry.RunInfo{}
	// An empty run list does not restrict agent's query.
	if len(runs) == 0 {
		return out, nil
	}
	recs, err := r.src.Runs(ctx, nil, agent.RunQuery{Runs: runs, Running: true, Ended: true})
	if err != nil {
		return nil, err
	}
	for _, rec := range recs {
		out[rec.ID] = runInfo(rec)
	}
	return out, nil
}

func (r runRecords) Running(ctx context.Context) ([]ids.RunID, error) {
	recs, err := r.src.Runs(ctx, nil, agent.RunQuery{Running: true})
	if err != nil {
		return nil, err
	}
	out := make([]ids.RunID, len(recs))
	for i, rec := range recs {
		out[i] = rec.ID
	}
	return out, nil
}

func (r runRecords) EndedSince(ctx context.Context, from time.Time) ([]telemetry.RunInfo, error) {
	recs, err := r.src.Runs(ctx, nil, agent.RunQuery{Ended: true, EndedFrom: from})
	if err != nil {
		return nil, err
	}
	out := make([]telemetry.RunInfo, len(recs))
	for i, rec := range recs {
		out[i] = runInfo(rec)
	}
	return out, nil
}

func runInfo(rec agent.RunRecord) telemetry.RunInfo {
	info := telemetry.RunInfo{
		Run:              rec.ID,
		EndedAt:          rec.EndedAt,
		HasTotal:         rec.Usage != nil && rec.Usage.Source == agent.UsageSourceTotal,
		TerminatedByUser: rec.TerminatedByUser,
	}
	if rec.Outcome != nil {
		info.Ended = true
		info.Lost = rec.Outcome.Kind == agent.OutcomeLost
		info.NeverStarted = rec.Outcome.Kind == agent.OutcomeNotStarted
	}
	return info
}

// transcripts is telemetry.Transcripts over agent's transcript reader; it
// cuts each command's text to limit bytes.
type transcripts struct {
	src   transcriptSource
	limit int
}

func (t transcripts) RunCommands(ctx context.Context, run ids.RunID) (telemetry.TranscriptCommands, error) {
	got, err := t.src.RunCommands(ctx, run)
	if errors.Is(err, agent.ErrUnknownRun) {
		return telemetry.TranscriptCommands{}, telemetry.ErrUnknownRun
	}
	if err != nil {
		return telemetry.TranscriptCommands{}, err
	}
	if got.Unreadable {
		return telemetry.TranscriptCommands{Unreadable: true, Reason: got.Reason}, nil
	}
	out := telemetry.TranscriptCommands{Commands: make([]telemetry.Command, len(got.Commands))}
	for i, c := range got.Commands {
		out.Commands[i] = telemetry.Command{
			ToolUseID:   c.ToolUseID,
			At:          c.At,
			CommandText: telemetry.TruncateCommand(c.Command, t.limit),
			Result:      result(c.Result),
			Executor:    telemetry.Executor(c.Executor),
			Source:      telemetry.SourceTranscript,
		}
	}
	return out, nil
}

// result maps a command result of agent to telemetry's; a value outside the
// three is unknown.
func result(r agent.CommandResult) telemetry.Result {
	switch r {
	case agent.CommandSuccess:
		return telemetry.ResultSuccess
	case agent.CommandFailure:
		return telemetry.ResultFailure
	}
	return telemetry.ResultUnknown
}

// backfiller is telemetry.UsageBackfiller over agent's usage write-back.
type backfiller struct {
	src backfillSource
}

func (b backfiller) BackfillUsage(ctx context.Context, tx *gorm.DB, run ids.RunID, u telemetry.UsageBackfill) error {
	var models []agent.ModelUsage
	for _, m := range u.Models {
		t := m.Tokens
		models = append(models, agent.ModelUsage{
			Model:  m.Model,
			Tokens: agent.Tokens{Input: t.Input, Output: t.Output, CacheRead: t.CacheRead, CacheWrite: t.CacheWrite},
		})
	}
	err := b.src.BackfillUsage(ctx, tx, run, agent.UsageBackfill{
		Usage:       agent.Usage{Models: models, Cost: u.CostMicroUSD},
		PossiblyLow: u.PossiblyLow,
	})
	switch {
	case errors.Is(err, agent.ErrUnknownRun):
		return telemetry.ErrUnknownRun
	case errors.Is(err, agent.ErrNotBackfillable):
		return telemetry.ErrNotBackfillable
	}
	return err
}
