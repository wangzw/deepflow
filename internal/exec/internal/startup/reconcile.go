package startup

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// Command is an unfinished command record, as Run needs it.
type Command struct {
	ID    ids.CommandID
	State exec.CommandState
	// BackendCommandID is the sandbox module's id of the command; empty when none is recorded.
	BackendCommandID string
}

// Records is the port to the command records, one transaction per method. The tenant comes from ctx.
type Records interface {
	// Unfinished returns every record of the tenant that is not finished, in creation order.
	Unfinished(ctx context.Context) ([]Command, error)
	// EndQueued ends a queued record as lost at the given time, never confirmed started. A record that
	// is no longer queued is left alone, and the call fails with an error matching ErrNotQueued.
	EndQueued(ctx context.Context, id ids.CommandID, at time.Time) error
}

// ErrNotQueued is the failure of Records.EndQueued for a record that is no longer queued: it has moved
// on since Unfinished read it.
var ErrNotQueued = errors.New("startup: command record is no longer queued")

// Commands is the port to the command service.
type Commands interface {
	// TakeOver tracks again a running record, or a starting one with a backend command id.
	TakeOver(ctx context.Context, id ids.CommandID) error
	// Relaunch requests the start of a starting record without a backend command id again.
	Relaunch(ctx context.Context, id ids.CommandID) (exec.StartResult, error)
}

// Config holds the dependencies of Run.
type Config struct {
	Records  Records
	Commands Commands
	// Now is the clock; nil is time.Now.
	Now func() time.Time
	// Logger receives the service log; nil discards it.
	Logger *slog.Logger
}

// errUnexpectedState is the failure of a record Unfinished returned in a state Run does not settle.
var errUnexpectedState = errors.New("startup: record in a state that is not settled")

// classes are the failure classes Run logs, matched in this order.
var classes = []struct {
	err  error
	name string
}{
	{context.Canceled, "cancelled"},
	{context.DeadlineExceeded, "deadline exceeded"},
	{tenant.ErrNoTenantInContext, "no tenant"},
	{errUnexpectedState, "unexpected state"},
	{exec.ErrNoSuchCommand, "no such command"},
	{exec.ErrNoSuchSandbox, "no such sandbox"},
	{exec.ErrInvalidRequest, "invalid request"},
	{exec.ErrBackendUnavailable, "backend unavailable"},
	{exec.ErrIdempotencyConflict, "idempotency conflict"},
	{exec.ErrNotStarted, "not started"},
}

// className names the class of err for the log, never its text.
func className(err error) string {
	for _, c := range classes {
		if errors.Is(err, c.err) {
			return c.name
		}
	}
	return "unclassified"
}

// What Run did with a record, counted in its summary.
const (
	endedLost = iota
	movedOn
	tookOver
	relaunched
	failed
)

// Run settles the unfinished commands of the tenant in ctx. It ends the queued records lost at Now,
// leaving alone one that is no longer queued by then, which has moved on and is no failure, then
// takes over each running record and each starting one with a backend command id, and relaunches
// each starting one without, in creation order. A record that fails is logged as a warning with its
// ids, state and the class of the failure, never the failure's text, and is left for the next start;
// the other records go on. One info record at the end counts what was done.
//
// Run fails when the records cannot be read and when ctx ends before every record is handled. A
// context without a tenant fails with an error matching speed's tenant.ErrNoTenantInContext.
func Run(ctx context.Context, c Config) error {
	tid, ok := tenant.FromContext(ctx)
	if !ok {
		return fmt.Errorf("startup: %w", tenant.ErrNoTenantInContext)
	}
	now, logger := c.Now, c.Logger
	if now == nil {
		now = time.Now
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	recs, err := c.Records.Unfinished(ctx)
	if err != nil {
		return fmt.Errorf("startup: read the unfinished commands: %w", err)
	}
	order := make([]Command, 0, len(recs))
	for _, r := range recs {
		if r.State == exec.CommandQueued {
			order = append(order, r)
		}
	}
	for _, r := range recs {
		if r.State != exec.CommandQueued {
			order = append(order, r)
		}
	}
	var counts [failed + 1]int
	for _, r := range order {
		did, step, err := settle(ctx, c, now, r)
		if ctx.Err() != nil {
			return fmt.Errorf("startup: stopped before every unfinished command was handled: %w", ctx.Err())
		}
		if err != nil {
			did = failed
			logger.WarnContext(ctx, "startup: unfinished command left for the next start",
				slog.String("tenant", string(tid)), slog.String("command", string(r.ID)),
				slog.String("state", string(r.State)), slog.String("step", step),
				slog.String("class", className(err)))
		}
		counts[did]++
	}
	logger.InfoContext(ctx, "startup: unfinished commands handled",
		slog.String("tenant", string(tid)), slog.Int("lost", counts[endedLost]),
		slog.Int("moved_on", counts[movedOn]), slog.Int("taken_over", counts[tookOver]),
		slog.Int("relaunched", counts[relaunched]), slog.Int("failed", counts[failed]))
	return nil
}

// settle handles one record and says what it did and by which step.
func settle(ctx context.Context, c Config, now func() time.Time, r Command) (int, string, error) {
	switch {
	case r.State == exec.CommandQueued:
		err := c.Records.EndQueued(ctx, r.ID, now())
		if errors.Is(err, ErrNotQueued) {
			return movedOn, "end lost", nil
		}
		return endedLost, "end lost", err
	case r.State == exec.CommandRunning, r.State == exec.CommandStarting && r.BackendCommandID != "":
		return tookOver, "take over", c.Commands.TakeOver(ctx, r.ID)
	case r.State == exec.CommandStarting:
		_, err := c.Commands.Relaunch(ctx, r.ID)
		return relaunched, "relaunch", err
	default:
		return failed, "none", errUnexpectedState
	}
}
