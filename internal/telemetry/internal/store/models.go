// Package store reads and writes telemetry's tables in the handle its caller
// gives. It opens no transaction and reads no clock; the context carries the
// tenant, and every statement is scoped to it.
package store

import (
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

// The row types are the GORM models of telemetry's tables. A nil time is NULL.

// RunRow is a row of telemetry_runs: a run telemetry knows.
type RunRow struct {
	tenant.Model
	RunID              ids.RunID `gorm:"primaryKey"`
	State              telemetry.CompletionState
	PossiblyIncomplete bool
	// EventsExpired is set once cleanup has deleted any of the run's raw events.
	EventsExpired bool
	// LastEventAt is the time of the run's latest stored event, nil before the first.
	LastEventAt *time.Time
}

// TableName returns the table of the row type.
func (RunRow) TableName() string { return "telemetry_runs" }

// RawEventRow is a row of telemetry_raw_events: one stored event. Fields that
// do not apply to the event's kind are zero.
type RawEventRow struct {
	tenant.Model
	RunID            ids.RunID `gorm:"primaryKey"`
	Sequence         int64     `gorm:"primaryKey"`
	Kind             queue.EventKind
	At               time.Time
	Executor         telemetry.Executor
	ModelName        string `gorm:"column:model"`
	InputTokens      int64
	OutputTokens     int64
	CacheReadTokens  int64
	CacheWriteTokens int64
	CostMicroUSD     money.MicroUSD
	DurationMs       int64
	StatusCode       int
	Attempt          int
	Tool             string
	ToolUseID        string
	Result           telemetry.Result
	ErrorClass       string
}

// TableName returns the table of the row type.
func (RawEventRow) TableName() string { return "telemetry_raw_events" }

// CommandRow is a row of telemetry_commands: one command of a run.
type CommandRow struct {
	tenant.Model
	RunID     ids.RunID `gorm:"primaryKey"`
	ToolUseID string    `gorm:"primaryKey"`
	At        time.Time
	Text      string
	// FullLength is the original length of the command text in bytes.
	FullLength int
	Result     telemetry.Result
	Executor   telemetry.Executor
	Source     telemetry.Source
}

// TableName returns the table of the row type.
func (CommandRow) TableName() string { return "telemetry_commands" }

// ModelUsageRow is a row of telemetry_model_usage: what one executor of a run
// used of one model.
type ModelUsageRow struct {
	tenant.Model
	RunID            ids.RunID          `gorm:"primaryKey"`
	ModelName        string             `gorm:"column:model;primaryKey"`
	Executor         telemetry.Executor `gorm:"primaryKey"`
	InputTokens      int64
	OutputTokens     int64
	CacheReadTokens  int64
	CacheWriteTokens int64
	CostMicroUSD     money.MicroUSD
	Requests         int64
	Errors           int64
}

// TableName returns the table of the row type.
func (ModelUsageRow) TableName() string { return "telemetry_model_usage" }

// ToolUsageRow is a row of telemetry_tool_usage: a run's use of one tool.
type ToolUsageRow struct {
	tenant.Model
	RunID           ids.RunID `gorm:"primaryKey"`
	Tool            string    `gorm:"primaryKey"`
	Calls           int64
	Failures        int64
	TotalDurationMs int64
}

// TableName returns the table of the row type.
func (ToolUsageRow) TableName() string { return "telemetry_tool_usage" }

// DropCountRow is a row of telemetry_drop_counts: what was dropped for one
// reason on one UTC day.
type DropCountRow struct {
	tenant.Model
	// Day is 00:00 UTC of the day.
	Day    time.Time            `gorm:"primaryKey"`
	Reason telemetry.DropReason `gorm:"primaryKey"`
	Count  int64
}

// TableName returns the table of the row type.
func (DropCountRow) TableName() string { return "telemetry_drop_counts" }
