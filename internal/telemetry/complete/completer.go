// Package complete completes telemetry's record of the runs that ended: it
// has the writer write what is queued for a run, adds the commands the run's
// transcript has and telemetry lacks, writes back the summed usage of a run
// without a total, and records the completion state.
package complete

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/internal/store"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

// shortFieldLimit bounds the tool-use id and the executor of a transcript
// command in bytes, as the receiver bounds those of events, so that the ids
// of both sources match.
const shortFieldLimit = 256

// Tenants lists the tenants and enters one whatever its status. speed's
// tenant.Catalog satisfies it.
type Tenants interface {
	// List returns every registered tenant.
	List(ctx context.Context) ([]tenant.Tenant, error)
	// EnterRegistered returns ctx entered into tenant id, or an error when id
	// is not registered.
	EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error)
}

// Config is what New needs; every field is required.
type Config struct {
	// DB is the handle on the database that holds telemetry's tables; the
	// completion reads through it and the startup marking writes through it.
	DB *gorm.DB
	// Tenants lists the tenants the startup marking and the sweeps visit.
	Tenants Tenants
	// Flusher has the writer write what is queued for a run.
	Flusher queue.Flusher
	// Applier runs the completion's writes on the writer.
	Applier queue.Applier
	// Runs, Transcripts and Usage are the ports onto agent.
	Runs        telemetry.RunRecords
	Transcripts telemetry.Transcripts
	Usage       telemetry.UsageBackfiller
	// Seq is telemetry's change sequence.
	Seq changeseq.Seq
	// Clock times the sweeps.
	Clock clock.Clock
	// CommandTextLimit is telemetry.Options.CommandTextLimit.
	CommandTextLimit int
}

func (c Config) validate() error {
	var errs []error
	for _, f := range []struct {
		missing bool
		name    string
	}{
		{c.DB == nil, "DB"},
		{c.Tenants == nil, "Tenants"},
		{c.Flusher == nil, "Flusher"},
		{c.Applier == nil, "Applier"},
		{c.Runs == nil, "Runs"},
		{c.Transcripts == nil, "Transcripts"},
		{c.Usage == nil, "Usage"},
		{c.Seq == nil, "Seq"},
		{c.Clock == nil, "Clock"},
	} {
		if f.missing {
			errs = append(errs, fmt.Errorf("telemetry/complete: %s is required", f.name))
		}
	}
	if c.CommandTextLimit <= 0 {
		errs = append(errs, errors.New("telemetry/complete: CommandTextLimit must be positive"))
	}
	return errors.Join(errs...)
}

// Completer completes the runs that ended. Its methods are safe for
// concurrent use; a run is completed by one call at a time.
type Completer struct {
	cfg     Config
	flights flights
	trig    triggers
}

// New returns a Completer for c, or an error naming every missing or
// non-positive field. It starts nothing.
func New(c Config) (*Completer, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	return &Completer{cfg: c, flights: flights{m: map[flightKey]*flight{}}}, nil
}

// CompleteEnded completes, one at a time and under the tenant of ctx, those of
// runs that agent reports ended and started and whose stored state is not
// final. It also makes intact the pending row of a run that agent reports
// never started, which the startup marking gives to a run then running, with
// no transcript read and no usage written back; such a run without a row
// gets none. A call that finds a run being completed by another waits for it,
// until ctx ends, and does not complete it again. Failures leave their runs
// pending and are logged through log.FromContext(ctx) only while ctx is live:
// once ctx has ended the call returns without logging.
func (c *Completer) CompleteEnded(ctx context.Context, runs []ids.RunID) {
	c.completeEnded(ctx, runs)
}

// completeEnded is CompleteEnded; it returns the runs agent reports ended and
// started, whether or not their completion succeeded.
func (c *Completer) completeEnded(ctx context.Context, runs []ids.RunID) []ids.RunID {
	logger := log.FromContext(ctx)
	id, ok := tenant.FromContext(ctx)
	if !ok {
		logger.Error("telemetry completion needs a tenant in the context")
		return nil
	}
	runs = distinct(runs)
	if len(runs) == 0 {
		return nil
	}
	infos, err := c.cfg.Runs.Infos(ctx, runs)
	if err != nil {
		logFailure(ctx, logger, slog.LevelError, "telemetry completion could not read agent's run records", "error", errorClass(err))
		return nil
	}
	var ended []telemetry.RunInfo
	var endedRuns, started []ids.RunID
	for _, run := range runs {
		if info, ok := infos[run]; ok && info.Ended {
			info.Run = run
			ended = append(ended, info)
			endedRuns = append(endedRuns, run)
			if !info.NeverStarted {
				started = append(started, run)
			}
		}
	}
	if len(ended) == 0 {
		return nil
	}
	stored, err := readRuns(ctx, c.cfg.DB, endedRuns, store.RunDetails)
	if err != nil {
		logFailure(ctx, logger, slog.LevelError, "telemetry completion could not read the runs' states", "error", errorClass(err))
		return started
	}
	for _, info := range ended {
		d, recorded := stored[info.Run]
		if d.State.Final() || (info.NeverStarted && !recorded) {
			continue
		}
		if ctx.Err() != nil {
			return started
		}
		err = c.flights.do(ctx, flightKey{tenant: id, run: info.Run}, func() error { return c.complete(ctx, info) })
		if err != nil {
			logFailure(ctx, logger, slog.LevelWarn, "telemetry completion failed; the run stays pending",
				"run", info.Run, "error", errorClass(err))
		}
	}
	return started
}

// complete completes one ended run. Any error leaves the run as it was. A run
// found final, before the transaction or in it, is left alone: the
// transaction then rolls back and the call succeeds. A run telemetry has no
// record of is possibly incomplete, as every event of it may have been lost.
// A run that never started becomes intact with nothing read or written back.
func (c *Completer) complete(ctx context.Context, info telemetry.RunInfo) error {
	run := info.Run
	if err := c.cfg.Flusher.Flush(ctx, run); err != nil {
		return fmt.Errorf("flush: %w", err)
	}
	stored, err := readRuns(ctx, c.cfg.DB, []ids.RunID{run}, store.RunDetails)
	if err != nil {
		return err
	}
	d, recorded := stored[run]
	if d.State.Final() {
		return nil
	}
	state := telemetry.StateIntact
	var cmds []telemetry.Command
	mayLack := !recorded || d.PossiblyIncomplete || !info.HasTotal || info.Lost || info.TerminatedByUser
	if mayLack && !info.NeverStarted {
		if state, cmds, err = c.readTranscript(ctx, run); err != nil {
			return err
		}
	}
	err = c.cfg.Applier.Apply(ctx, func(ctx context.Context, tx *gorm.DB) error {
		return c.write(ctx, tx, info, cmds, state)
	})
	if errors.Is(err, store.ErrFinal) {
		return nil
	}
	return err
}

// readTranscript reads run's transcript and returns the state it leads to
// and the commands to add.
func (c *Completer) readTranscript(ctx context.Context, run ids.RunID) (telemetry.CompletionState, []telemetry.Command, error) {
	tc, err := c.cfg.Transcripts.RunCommands(ctx, run)
	if err != nil {
		return "", nil, fmt.Errorf("read transcript: %w", err)
	}
	if tc.Unreadable {
		logFailure(ctx, log.FromContext(ctx), slog.LevelWarn, "telemetry completion found the transcript unreadable",
			"run", run, "reason", tc.Reason)
		return telemetry.StateIncomplete, nil, nil
	}
	return telemetry.StateFilled, transcriptCommands(ctx, run, tc.Commands), nil
}

func (c *Completer) write(
	ctx context.Context, tx *gorm.DB, info telemetry.RunInfo, cmds []telemetry.Command, state telemetry.CompletionState,
) error {
	if len(cmds) > 0 {
		if _, err := store.AddTranscriptCommands(ctx, tx, info.Run, cmds, c.cfg.CommandTextLimit); err != nil {
			return err
		}
	}
	if !info.HasTotal && !info.NeverStarted {
		if err := c.backfill(ctx, tx, info.Run, state); err != nil {
			return err
		}
	}
	return store.Complete(ctx, tx, info.Run, state)
}

// transcriptCommands prepares a transcript's commands for storing: the
// tool-use id and the executor are cut as the receiver cuts them, a result
// outside the three values becomes unknown, and a command without a tool-use
// id is skipped and counted in a log line. The store cuts the texts.
func transcriptCommands(ctx context.Context, run ids.RunID, in []telemetry.Command) []telemetry.Command {
	out := make([]telemetry.Command, 0, len(in))
	skipped := 0
	for _, cmd := range in {
		if cmd.ToolUseID == "" {
			skipped++
			continue
		}
		cmd.ToolUseID = shortText(cmd.ToolUseID)
		cmd.Executor = telemetry.Executor(shortText(string(cmd.Executor)))
		switch cmd.Result {
		case telemetry.ResultSuccess, telemetry.ResultFailure, telemetry.ResultUnknown:
		default:
			cmd.Result = telemetry.ResultUnknown
		}
		cmd.Source = telemetry.SourceTranscript
		out = append(out, cmd)
	}
	if skipped > 0 {
		log.FromContext(ctx).Info("telemetry completion skipped transcript commands without a tool-use id",
			"run", run, "count", skipped)
	}
	return out
}

func shortText(s string) string {
	return telemetry.TruncateCommand(s, shortFieldLimit).Text
}

// backfill writes back the summed usage of run in a savepoint of tx, so that
// agent refusing it undoes only the backfill.
func (c *Completer) backfill(ctx context.Context, tx *gorm.DB, run ids.RunID, state telemetry.CompletionState) error {
	stored, err := store.RunDetails(ctx, tx, []ids.RunID{run})
	if err != nil {
		return err
	}
	u, err := usageBackfill(stored[run].Models, state)
	if err != nil {
		return fmt.Errorf("backfill of run %s: %w", run, err)
	}
	err = db.Transact(ctx, tx, func(ctx context.Context, tx *gorm.DB) error {
		return c.cfg.Usage.BackfillUsage(ctx, tx, run, u)
	})
	if errors.Is(err, telemetry.ErrNotBackfillable) {
		log.FromContext(ctx).Info("telemetry completion wrote back no usage", "run", run, "error", errorClass(err))
		return nil
	}
	return err
}

// logFailure logs msg at level, or nothing once ctx has ended: a failure
// then comes from the cancellation, whose error need not be context.Canceled,
// because database/sql reports a transaction rolled back.
func logFailure(ctx context.Context, logger *slog.Logger, level slog.Level, msg string, args ...any) {
	if ctx.Err() != nil {
		return
	}
	logger.Log(ctx, level, msg, args...)
}

// classes are the error classes logged in place of an error's text, which
// may carry the words of speed, the database driver or agent, host paths
// among them, while sessions can read the service log.
var classes = []struct {
	err  error
	name string
}{
	{context.Canceled, "canceled"},
	{context.DeadlineExceeded, "deadline exceeded"},
	{queue.ErrStopped, "writer stopped"},
	{telemetry.ErrUnknownRun, "unknown run"},
	{telemetry.ErrNotBackfillable, "not backfillable"},
	{store.ErrOverflow, "counter overflow"},
}

// errorClass names the class of err for a log record, never its text.
func errorClass(err error) string {
	for _, c := range classes {
		if errors.Is(err, c.err) {
			return c.name
		}
	}
	return "failed"
}

// readRuns runs read on runs in a read-only transaction of its own on h.
func readRuns[V any](
	ctx context.Context, h *gorm.DB, runs []ids.RunID,
	read func(context.Context, *gorm.DB, []ids.RunID) (map[ids.RunID]V, error),
) (map[ids.RunID]V, error) {
	var out map[ids.RunID]V
	err := dbtx.ReadOnly(ctx, h, nil, func(tx *gorm.DB) error {
		var err error
		out, err = read(ctx, tx, runs)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// distinct returns runs without repeats, in the order of first appearance.
func distinct(runs []ids.RunID) []ids.RunID {
	seen := make(map[ids.RunID]bool, len(runs))
	out := make([]ids.RunID, 0, len(runs))
	for _, r := range runs {
		if !seen[r] {
			seen[r] = true
			out = append(out, r)
		}
	}
	return out
}
