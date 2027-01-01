package telemetry

import (
	"context"
	"net/http"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

var _ changeseq.Waiter = Reads(nil)

// Reads is what the rest of the system reads from telemetry.
//
// ctx carries the tenant. A tx parameter is the caller's read-only
// transaction; nil means the method opens one with dbtx.ReadOnly. Partial
// data (states incomplete and filled, a run still going) is never an error:
// the state and the flags carry it. Any other error is a database or context
// failure.
//
// The embedded changeseq.Waiter reports a sequence that rises after every
// commit of telemetry's own write transactions. The sequence is kept in
// memory only.
type Reads interface {
	changeseq.Waiter

	// CommandRecords returns the commands of each run, ordered by time and
	// then tool-call identifier. It takes no transaction: a finished run that
	// is not completed yet is completed first, which writes, so the caller
	// must not be inside its own transaction. A run that is not found is
	// absent from the map. A completion that fails to write is not an error:
	// the commands received so far come back in state pending.
	CommandRecords(ctx context.Context, runs []ids.RunID) (map[ids.RunID]RunCommands, error)

	// RunDetail returns the summary and completion state of one run. A run
	// still going gives what was received so far. It returns ErrUnknownRun
	// when the run is not found.
	RunDetail(ctx context.Context, tx *gorm.DB, run ids.RunID) (RunDetail, error)

	// RunDetails is the batch form of RunDetail. A run that is not found is
	// absent from the map, not an error. Duplicates in runs are answered once.
	RunDetails(ctx context.Context, tx *gorm.DB, runs []ids.RunID) (map[ids.RunID]RunDetail, error)

	// DropCounts returns the drop counts whose UTC day lies between the days
	// of from and to, inclusive, ordered by day and then reason.
	DropCounts(ctx context.Context, tx *gorm.DB, from, to time.Time) ([]DropCount, error)
}

// Receiver is the receive address of telemetry.
type Receiver interface {
	// Handler returns the OTLP/HTTP logs handler that host mounts. The
	// handler never writes the database, always answers in OTLP form, and
	// counts and drops what it cannot use.
	Handler() http.Handler
}
