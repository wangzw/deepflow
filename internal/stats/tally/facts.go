package tally

import (
	"errors"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/stats"
)

// ErrInconsistent reports facts that contradict each other: a run of the scope
// without the item or project it names, an engineer run whose item is a task,
// or a unit whose task is missing.
var ErrInconsistent = errors.New("tally: inconsistent facts")

// Amount is a usage as a record or telemetry reports it: tokens and cost only.
type Amount struct {
	Tokens stats.TokenCounts
	Cost   money.MicroUSD
}

// SessionKind is the kind of session a run belongs to.
type SessionKind string

// The session kinds, one for each kind of session agent runs.
const (
	KindArchitect  SessionKind = "architect"
	KindEngineer   SessionKind = "engineer"
	KindReviewer   SessionKind = "reviewer"
	KindTriager    SessionKind = "triager"
	KindDispatcher SessionKind = "dispatcher"
	KindAssistant  SessionKind = "assistant"
)

// ProjectFact is a project.
type ProjectFact struct {
	ID   ids.ProjectID
	Name string
}

// ItemKind tells a task from a unit.
type ItemKind string

// The item kinds.
const (
	ItemTask ItemKind = "task"
	ItemUnit ItemKind = "unit"
)

// ItemFact is a ledger item, a task or a unit.
type ItemFact struct {
	ID      ids.ItemID
	Kind    ItemKind
	Project ids.ProjectID
	// Task is the parent task of a unit, empty for a task.
	Task          ids.ItemID
	Title, Status string
	// EndedAt is the ledger's end time, zero when the item has not ended.
	EndedAt time.Time
	// Origin is set for tasks.
	Origin stats.Origin
	// Rejections is a unit's count of review rejections over all time.
	Rejections int
}

// RunFact is one run of a session.
type RunFact struct {
	ID   ids.RunID
	Kind SessionKind
	// Project is empty only for the global assistant.
	Project ids.ProjectID
	// Item is the unit for engineer and reviewer runs, the task for architect
	// runs, and empty otherwise.
	Item      ids.ItemID
	StartedAt time.Time
	// EndedAt is zero while the run is running.
	EndedAt time.Time
	// NotStarted means the run ended as not started.
	NotStarted bool
	// WithoutValidResult means the run's outcome is no result, an invalid
	// result or lost.
	WithoutValidResult bool
	// Backfilled means Usage came from telemetry's backfill.
	Backfilled bool
	// NoCost means the record of the finished run carries no cost figure, so
	// the cost of Usage is zero.
	NoCost bool
	// Usage is nil when the finished run has no usage.
	Usage *Amount
	// Provisional is set for running runs only: telemetry's total so far, nil
	// when telemetry has nothing.
	Provisional *Amount
	// Subagents is set for finished engineer and reviewer runs: telemetry's
	// usage of the run's subagents. Nil when telemetry's detail is missing, not
	// final or possibly incomplete, which makes the unit's split incomplete.
	Subagents *Amount
}

// Input is everything Compute needs for one scope. Now and Location decide
// today's date and the date each run ended on. Facts the scope does not need
// are ignored.
type Input struct {
	Scope    stats.Scope
	Dates    *stats.DateRange
	Now      time.Time
	Location *time.Location
	Projects []ProjectFact
	Items    []ItemFact
	Runs     []RunFact
}
