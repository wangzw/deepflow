package telemetry

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
)

// RunInfo is what agent knows of a run that the completion decides on.
type RunInfo struct {
	Run ids.RunID
	// Ended is set once the run has an outcome.
	Ended bool
	// EndedAt is when the run ended; zero while it runs.
	EndedAt time.Time
	// NeverStarted is set for the outcome not_started: no command ever ran.
	NeverStarted bool
	// HasTotal is set when the run's usage is its own total.
	HasTotal bool
	// Lost is set for the outcome lost.
	Lost bool
	// TerminatedByUser is set when a user terminated the run.
	TerminatedByUser bool
}

// RunRecords reads agent's run records under the tenant of ctx. The embedded
// waiter is agent's change sequence, which rises when a run ends.
type RunRecords interface {
	changeseq.Waiter

	// Infos returns what agent knows of each of runs; a run agent does not
	// know is absent from the map.
	Infos(ctx context.Context, runs []ids.RunID) (map[ids.RunID]RunInfo, error)

	// Running returns the runs that have not ended.
	Running(ctx context.Context) ([]ids.RunID, error)

	// EndedSince returns the runs whose end time is at or after from.
	EndedSince(ctx context.Context, from time.Time) ([]RunInfo, error)
}

// TranscriptCommands is what a run's transcript yields.
type TranscriptCommands struct {
	// Unreadable is set with a Reason when the transcript could not be read;
	// Commands is then empty.
	Unreadable bool
	Reason     string
	// Commands have source transcript, a result that may lie outside the
	// three values, and a text cut to the command limit with its full length.
	Commands []Command
}

// Transcripts reads the commands of a run's transcript under the tenant of
// ctx.
type Transcripts interface {
	// RunCommands reads outside any transaction. An unreadable transcript is
	// not an error. It returns an error matching ErrUnknownRun when agent does
	// not know the run.
	RunCommands(ctx context.Context, run ids.RunID) (TranscriptCommands, error)
}

// ModelTokens is the tokens used of one model.
type ModelTokens struct {
	Model  string
	Tokens Tokens
}

// UsageBackfill is the usage of a run without a total, summed from its
// requests.
type UsageBackfill struct {
	Models       []ModelTokens
	CostMicroUSD money.MicroUSD
	// PossiblyLow says that requests may be missing from the sum.
	PossiblyLow bool
}

// UsageBackfiller writes back the usage of a run without a total under the
// tenant of ctx.
type UsageBackfiller interface {
	// BackfillUsage writes u as run's usage in tx, telemetry's write
	// transaction, which the caller opened with speed's db.Transact. It
	// returns an error matching ErrUnknownRun when agent does not know the
	// run, and one matching ErrNotBackfillable when the run has a total or
	// no outcome.
	BackfillUsage(ctx context.Context, tx *gorm.DB, run ids.RunID, u UsageBackfill) error
}
