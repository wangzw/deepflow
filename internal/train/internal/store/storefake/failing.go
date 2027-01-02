// Package storefake wraps a train store repository so that tests of its users
// can make chosen methods fail.
package storefake

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// FailingRepository delegates to a repository, counts the calls of each
// method and fails the methods it was told to. It is safe for concurrent use.
type FailingRepository struct {
	inner store.Repository

	mu    sync.Mutex
	fails map[string]*failure
	calls map[string]int
}

var _ store.Repository = (*FailingRepository)(nil)

type failure struct {
	err   error
	times int
}

// Failing returns a FailingRepository on r that fails nothing yet.
func Failing(r store.Repository) *FailingRepository {
	return &FailingRepository{inner: r, fails: map[string]*failure{}, calls: map[string]int{}}
}

func checkName(method string) {
	if _, ok := reflect.TypeFor[store.Repository]().MethodByName(method); !ok {
		panic(fmt.Sprintf("storefake: %q is not a method of store.Repository", method))
	}
}

// FailNext makes the next times calls of method return err without reaching
// the wrapped repository; a negative times fails every call, zero ends the
// failing. It panics when method is not a method of store.Repository.
func (f *FailingRepository) FailNext(method string, err error, times int) {
	checkName(method)
	f.mu.Lock()
	defer f.mu.Unlock()
	if times == 0 {
		delete(f.fails, method)
		return
	}
	f.fails[method] = &failure{err: err, times: times}
}

// Calls returns how many times method was called, failed calls included. It
// panics when method is not a method of store.Repository.
func (f *FailingRepository) Calls(method string) int {
	checkName(method)
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[method]
}

func (f *FailingRepository) enter(method string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[method]++
	fl := f.fails[method]
	if fl == nil {
		return nil
	}
	if fl.times > 0 {
		if fl.times--; fl.times == 0 {
			delete(f.fails, method)
		}
	}
	return fl.err
}

func call[T any](f *FailingRepository, method string, fn func() (T, error)) (T, error) {
	if err := f.enter(method); err != nil {
		var zero T
		return zero, err
	}
	return fn()
}

// ChangeSeq counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) ChangeSeq() uint64 {
	_ = f.enter("ChangeSeq")
	return f.inner.ChangeSeq()
}

// WaitChange counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	return call(f, "WaitChange", func() (uint64, error) { return f.inner.WaitChange(ctx, seen) })
}

// Transact counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) Transact(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) error {
	if err := f.enter("Transact"); err != nil {
		return err
	}
	return f.inner.Transact(ctx, fn)
}

// ReadOnly counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) ReadOnly(ctx context.Context, fn func(tx *gorm.DB) error) error {
	if err := f.enter("ReadOnly"); err != nil {
		return err
	}
	return f.inner.ReadOnly(ctx, fn)
}

// Project counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) Project(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (store.ProjectRecord, error) {
	return call(f, "Project", func() (store.ProjectRecord, error) { return f.inner.Project(ctx, tx, project) })
}

// Projects counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) Projects(ctx context.Context, tx *gorm.DB) ([]store.ProjectRecord, error) {
	return call(f, "Projects", func() ([]store.ProjectRecord, error) { return f.inner.Projects(ctx, tx) })
}

// Targets counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) Targets(ctx context.Context, tx *gorm.DB, q store.TargetFilter) ([]store.TargetRecord, error) {
	return call(f, "Targets", func() ([]store.TargetRecord, error) { return f.inner.Targets(ctx, tx, q) })
}

// Entries counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) Entries(ctx context.Context, tx *gorm.DB, q store.EntryFilter) ([]store.EntryRecord, error) {
	return call(f, "Entries", func() ([]store.EntryRecord, error) { return f.inner.Entries(ctx, tx, q) })
}

// Segments counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) Segments(ctx context.Context, tx *gorm.DB, q store.SegmentFilter) ([]store.SegmentRecord, error) {
	return call(f, "Segments", func() ([]store.SegmentRecord, error) { return f.inner.Segments(ctx, tx, q) })
}

// Reports counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) Reports(ctx context.Context, tx *gorm.DB, q store.ReportFilter) ([]store.ReportRecord, error) {
	return call(f, "Reports", func() ([]store.ReportRecord, error) { return f.inner.Reports(ctx, tx, q) })
}

// Events counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) Events(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]train.Event, error) {
	return call(f, "Events", func() ([]train.Event, error) { return f.inner.Events(ctx, tx, project, after, limit) })
}

// Actions counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) Actions(ctx context.Context, tx *gorm.DB, q store.ActionFilter) ([]store.ActionRecord, error) {
	return call(f, "Actions", func() ([]store.ActionRecord, error) { return f.inner.Actions(ctx, tx, q) })
}

// Periods counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) Periods(ctx context.Context, tx *gorm.DB, q store.PeriodFilter) ([]store.PeriodRecord, error) {
	return call(f, "Periods", func() ([]store.PeriodRecord, error) { return f.inner.Periods(ctx, tx, q) })
}

// BaseCheck counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) BaseCheck(ctx context.Context, tx *gorm.DB, project ids.ProjectID, base train.Commit, digest string) (store.BaseCheckRecord, bool, error) {
	if err := f.enter("BaseCheck"); err != nil {
		return store.BaseCheckRecord{}, false, err
	}
	return f.inner.BaseCheck(ctx, tx, project, base, digest)
}

// BaseChecks counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) BaseChecks(ctx context.Context, tx *gorm.DB, project ids.ProjectID, digest string, bases []train.Commit) ([]store.BaseCheckRecord, error) {
	return call(f, "BaseChecks", func() ([]store.BaseCheckRecord, error) {
		return f.inner.BaseChecks(ctx, tx, project, digest, bases)
	})
}

// LandedEntries counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) LandedEntries(ctx context.Context, tx *gorm.DB, q store.LandedFilter) ([]store.LandedEntry, error) {
	return call(f, "LandedEntries", func() ([]store.LandedEntry, error) { return f.inner.LandedEntries(ctx, tx, q) })
}

func callPage[T any](f *FailingRepository, method string, fn func() ([]T, int, error)) ([]T, int, error) {
	if err := f.enter(method); err != nil {
		return nil, 0, err
	}
	return fn()
}

// EntryPage counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) EntryPage(ctx context.Context, tx *gorm.DB, q store.EntryFilter, after *store.Position, limit int) ([]store.EntryRecord, int, error) {
	return callPage(f, "EntryPage", func() ([]store.EntryRecord, int, error) { return f.inner.EntryPage(ctx, tx, q, after, limit) })
}

// SegmentPage counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) SegmentPage(ctx context.Context, tx *gorm.DB, q store.SegmentFilter, after *store.Position, limit int) ([]store.SegmentRecord, int, error) {
	return callPage(f, "SegmentPage", func() ([]store.SegmentRecord, int, error) { return f.inner.SegmentPage(ctx, tx, q, after, limit) })
}

// ReportPage counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) ReportPage(ctx context.Context, tx *gorm.DB, q store.ReportFilter, after *store.Position, limit int) ([]store.ReportRecord, int, error) {
	return callPage(f, "ReportPage", func() ([]store.ReportRecord, int, error) { return f.inner.ReportPage(ctx, tx, q, after, limit) })
}

// ActionPage counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) ActionPage(ctx context.Context, tx *gorm.DB, q store.ActionFilter, after *store.Position, limit int) ([]store.ActionRecord, int, error) {
	return callPage(f, "ActionPage", func() ([]store.ActionRecord, int, error) { return f.inner.ActionPage(ctx, tx, q, after, limit) })
}

// EventPage counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) EventPage(ctx context.Context, tx *gorm.DB, q store.EventFilter, after *store.Position, limit int) ([]train.Event, int, error) {
	return callPage(f, "EventPage", func() ([]train.Event, int, error) { return f.inner.EventPage(ctx, tx, q, after, limit) })
}

// PeriodPage counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) PeriodPage(ctx context.Context, tx *gorm.DB, q store.PeriodFilter, after *store.Position, limit int) ([]store.PeriodRecord, int, error) {
	return callPage(f, "PeriodPage", func() ([]store.PeriodRecord, int, error) { return f.inner.PeriodPage(ctx, tx, q, after, limit) })
}

// BaseCheckPage counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) BaseCheckPage(ctx context.Context, tx *gorm.DB, q store.BaseCheckFilter, after *store.Position, limit int) ([]store.BaseCheckRecord, int, error) {
	return callPage(f, "BaseCheckPage", func() ([]store.BaseCheckRecord, int, error) {
		return f.inner.BaseCheckPage(ctx, tx, q, after, limit)
	})
}

// PutParams counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) PutParams(ctx context.Context, tx *gorm.DB, project ids.ProjectID, p train.Params) error {
	if err := f.enter("PutParams"); err != nil {
		return err
	}
	return f.inner.PutParams(ctx, tx, project, p)
}

// SetPaused counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) SetPaused(ctx context.Context, tx *gorm.DB, project ids.ProjectID, since time.Time) error {
	if err := f.enter("SetPaused"); err != nil {
		return err
	}
	return f.inner.SetPaused(ctx, tx, project, since)
}

// SetSandbox counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) SetSandbox(ctx context.Context, tx *gorm.DB, project ids.ProjectID, c *store.SandboxRecord) error {
	if err := f.enter("SetSandbox"); err != nil {
		return err
	}
	return f.inner.SetSandbox(ctx, tx, project, c)
}

// AdvanceCounters counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) AdvanceCounters(ctx context.Context, tx *gorm.DB, project ids.ProjectID, c store.Counters) error {
	if err := f.enter("AdvanceCounters"); err != nil {
		return err
	}
	return f.inner.AdvanceCounters(ctx, tx, project, c)
}

// PutTarget counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) PutTarget(ctx context.Context, tx *gorm.DB, t store.TargetRecord) error {
	if err := f.enter("PutTarget"); err != nil {
		return err
	}
	return f.inner.PutTarget(ctx, tx, t)
}

// PutEntry counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) PutEntry(ctx context.Context, tx *gorm.DB, e store.EntryRecord) error {
	if err := f.enter("PutEntry"); err != nil {
		return err
	}
	return f.inner.PutEntry(ctx, tx, e)
}

// PutSegment counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) PutSegment(ctx context.Context, tx *gorm.DB, seg store.SegmentRecord) error {
	if err := f.enter("PutSegment"); err != nil {
		return err
	}
	return f.inner.PutSegment(ctx, tx, seg)
}

// PutReport counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) PutReport(ctx context.Context, tx *gorm.DB, r store.ReportRecord) error {
	if err := f.enter("PutReport"); err != nil {
		return err
	}
	return f.inner.PutReport(ctx, tx, r)
}

// AppendEvents counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) AppendEvents(ctx context.Context, tx *gorm.DB, project ids.ProjectID, events []train.Event) ([]train.Event, error) {
	return call(f, "AppendEvents", func() ([]train.Event, error) { return f.inner.AppendEvents(ctx, tx, project, events) })
}

// AddAction counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) AddAction(ctx context.Context, tx *gorm.DB, a store.ActionRecord) (store.ActionRecord, bool, error) {
	if err := f.enter("AddAction"); err != nil {
		return store.ActionRecord{}, false, err
	}
	return f.inner.AddAction(ctx, tx, a)
}

// UpdateAction counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) UpdateAction(ctx context.Context, tx *gorm.DB, a store.ActionRecord) (store.ActionRecord, error) {
	return call(f, "UpdateAction", func() (store.ActionRecord, error) { return f.inner.UpdateAction(ctx, tx, a) })
}

// RenewAction counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) RenewAction(ctx context.Context, tx *gorm.DB, a store.ActionRecord, keepFailures bool) (store.ActionRecord, error) {
	return call(f, "RenewAction", func() (store.ActionRecord, error) { return f.inner.RenewAction(ctx, tx, a, keepFailures) })
}

// PruneActions counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) PruneActions(ctx context.Context, tx *gorm.DB, project ids.ProjectID, before time.Time, keep ...ids.IdempotencyKey) (int, error) {
	return call(f, "PruneActions", func() (int, error) { return f.inner.PruneActions(ctx, tx, project, before, keep...) })
}

// OpenPeriod counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) OpenPeriod(ctx context.Context, tx *gorm.DB, p store.PeriodRecord) (store.PeriodRecord, bool, error) {
	if err := f.enter("OpenPeriod"); err != nil {
		return store.PeriodRecord{}, false, err
	}
	return f.inner.OpenPeriod(ctx, tx, p)
}

// ClosePeriod counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) ClosePeriod(ctx context.Context, tx *gorm.DB, project ids.ProjectID, target string, reason train.UnavailableReason, endedAt time.Time) (bool, error) {
	return call(f, "ClosePeriod", func() (bool, error) { return f.inner.ClosePeriod(ctx, tx, project, target, reason, endedAt) })
}

// PutBaseCheck counts the call and fails or delegates as FailNext says.
func (f *FailingRepository) PutBaseCheck(ctx context.Context, tx *gorm.DB, b store.BaseCheckRecord) (store.BaseCheckRecord, bool, error) {
	if err := f.enter("PutBaseCheck"); err != nil {
		return store.BaseCheckRecord{}, false, err
	}
	return f.inner.PutBaseCheck(ctx, tx, b)
}
