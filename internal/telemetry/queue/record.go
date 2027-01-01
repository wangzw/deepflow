// Package queue holds what the receiver, the writer and the completion of telemetry share: the records offered for writing, the bounded queue they wait in, and the ports with which the completion waits for the writer (Flusher) and has it run a write (Applier).
package queue

import (
	"context"
	"errors"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/telemetry"
)

// ErrStopped reports that the writer has stopped and can no longer flush.
var ErrStopped = errors.New("telemetry/queue: writer stopped")

// EventKind is the kind of a telemetry event.
type EventKind string

// The kinds of event the writer stores.
const (
	KindAPIRequest EventKind = "api_request"
	KindAPIError   EventKind = "api_error"
	KindToolResult EventKind = "tool_result"
)

// Event is one telemetry event of a run. Fields that do not apply to its kind stay zero.
type Event struct {
	// Sequence identifies the event within its run.
	Sequence     int64
	Kind         EventKind
	Time         time.Time
	Executor     telemetry.Executor
	Model        string
	Tokens       telemetry.Tokens
	CostMicroUSD money.MicroUSD
	DurationMs   int64
	StatusCode   int
	Attempt      int
	Tool         string
	ToolUseID    string
	Result       telemetry.Result
	ErrorClass   string
	// Command is set only for a Bash tool_result.
	Command *telemetry.CommandText
}

// Key returns the key that identifies the event within its run. Events are
// stored once per (run, Key); commands once per (run, ToolUseID).
func (e Event) Key() int64 { return e.Sequence }

// Batch is the events of one request for one run.
type Batch struct {
	Tenant tenant.ID
	Run    ids.RunID
	Events []Event
}

// Len returns the number of events in b.
func (b Batch) Len() int { return len(b.Events) }

// Drop counts telemetry that was dropped. An empty Run means the run was not
// recognised; an empty Tenant means service level.
type Drop struct {
	Tenant tenant.ID
	Run    ids.RunID
	// Day is the UTC day of the drop.
	Day    time.Time
	Reason telemetry.DropReason
	Count  int64
}

// Flusher waits until what was offered for a run is written.
type Flusher interface {
	// Flush returns when every batch and drop offered for run before the call
	// has been committed, or has failed and been counted as a drop. It fails
	// only with ctx.Err() or ErrStopped.
	Flush(ctx context.Context, run ids.RunID) error
}

// Applier runs writes to telemetry's tables on the writer.
type Applier interface {
	// Apply runs fn on the writer's goroutine, between batches, in one
	// transaction under the tenant of ctx. fn receives the transaction's
	// context, which carries that tenant, and its handle. Telemetry's change
	// sequence rises once after the transaction commits. Apply returns fn's
	// error unchanged after rolling back, or the commit's error; ctx.Err()
	// when ctx ends before fn starts; an error matching
	// tenant.ErrNoTenantInContext when ctx carries no tenant; ErrStopped
	// once the writer is stopping. fn must not call the writer.
	Apply(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) error
}
