package store

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// ReadRepository is every read of the store, and ReadOnly to run several
// reads in one transaction. A read's tx is the caller's transaction, or nil
// for a read-only one the store opens.
type ReadRepository interface {
	ReadOnly(ctx context.Context, fn func(tx *gorm.DB) error) error
	Project(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (ProjectRecord, error)
	Projects(ctx context.Context, tx *gorm.DB) ([]ProjectRecord, error)
	Targets(ctx context.Context, tx *gorm.DB, f TargetFilter) ([]TargetRecord, error)
	Entries(ctx context.Context, tx *gorm.DB, f EntryFilter) ([]EntryRecord, error)
	Segments(ctx context.Context, tx *gorm.DB, f SegmentFilter) ([]SegmentRecord, error)
	Reports(ctx context.Context, tx *gorm.DB, f ReportFilter) ([]ReportRecord, error)
	Events(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]train.Event, error)
	Actions(ctx context.Context, tx *gorm.DB, f ActionFilter) ([]ActionRecord, error)
	Periods(ctx context.Context, tx *gorm.DB, f PeriodFilter) ([]PeriodRecord, error)
	BaseCheck(ctx context.Context, tx *gorm.DB, project ids.ProjectID, base train.Commit, digest string) (BaseCheckRecord, bool, error)
	BaseChecks(ctx context.Context, tx *gorm.DB, project ids.ProjectID, digest string, bases []train.Commit) ([]BaseCheckRecord, error)
	LandedEntries(ctx context.Context, tx *gorm.DB, f LandedFilter) ([]LandedEntry, error)
	EntryPage(ctx context.Context, tx *gorm.DB, f EntryFilter, after *Position, limit int) ([]EntryRecord, int, error)
	SegmentPage(ctx context.Context, tx *gorm.DB, f SegmentFilter, after *Position, limit int) ([]SegmentRecord, int, error)
	ReportPage(ctx context.Context, tx *gorm.DB, f ReportFilter, after *Position, limit int) ([]ReportRecord, int, error)
	ActionPage(ctx context.Context, tx *gorm.DB, f ActionFilter, after *Position, limit int) ([]ActionRecord, int, error)
	EventPage(ctx context.Context, tx *gorm.DB, f EventFilter, after *Position, limit int) ([]train.Event, int, error)
	PeriodPage(ctx context.Context, tx *gorm.DB, f PeriodFilter, after *Position, limit int) ([]PeriodRecord, int, error)
	BaseCheckPage(ctx context.Context, tx *gorm.DB, f BaseCheckFilter, after *Position, limit int) ([]BaseCheckRecord, int, error)
}

// WriteRepository is every write of the store. Each method needs the ctx
// and tx that Transact hands to its function and returns ErrOutsideTransact
// for any other.
type WriteRepository interface {
	PutParams(ctx context.Context, tx *gorm.DB, project ids.ProjectID, p train.Params) error
	SetPaused(ctx context.Context, tx *gorm.DB, project ids.ProjectID, since time.Time) error
	SetSandbox(ctx context.Context, tx *gorm.DB, project ids.ProjectID, c *SandboxRecord) error
	AdvanceCounters(ctx context.Context, tx *gorm.DB, project ids.ProjectID, c Counters) error
	PutTarget(ctx context.Context, tx *gorm.DB, t TargetRecord) error
	PutEntry(ctx context.Context, tx *gorm.DB, e EntryRecord) error
	PutSegment(ctx context.Context, tx *gorm.DB, seg SegmentRecord) error
	PutReport(ctx context.Context, tx *gorm.DB, r ReportRecord) error
	AppendEvents(ctx context.Context, tx *gorm.DB, project ids.ProjectID, events []train.Event) ([]train.Event, error)
	AddAction(ctx context.Context, tx *gorm.DB, a ActionRecord) (ActionRecord, bool, error)
	UpdateAction(ctx context.Context, tx *gorm.DB, a ActionRecord) (ActionRecord, error)
	RenewAction(ctx context.Context, tx *gorm.DB, a ActionRecord, keepFailures bool) (ActionRecord, error)
	PruneActions(ctx context.Context, tx *gorm.DB, project ids.ProjectID, before time.Time, keep ...ids.IdempotencyKey) (int, error)
	OpenPeriod(ctx context.Context, tx *gorm.DB, p PeriodRecord) (PeriodRecord, bool, error)
	ClosePeriod(ctx context.Context, tx *gorm.DB, project ids.ProjectID, target string, reason train.UnavailableReason, endedAt time.Time) (bool, error)
	PutBaseCheck(ctx context.Context, tx *gorm.DB, b BaseCheckRecord) (BaseCheckRecord, bool, error)
}

// Repository is what the units that use the store depend on: the reads, the
// writes, Transact and the change sequence. *Store implements it.
type Repository interface {
	ReadRepository
	WriteRepository
	changeseq.Waiter

	// Transact runs fn in a write transaction; see Store.Transact.
	Transact(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) error
}

var _ Repository = (*Store)(nil)
