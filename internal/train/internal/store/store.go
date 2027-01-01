package store

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
)

const (
	tableProjects     = "train_projects"
	tableTargets      = "train_targets"
	tableEntries      = "train_entries"
	tableDependencies = "train_entry_dependencies"
	tableSegments     = "train_segments"
	tableCheckRuns    = "train_check_runs"
	tableReports      = "train_reports"
	tableActions      = "train_actions"
	tableEvents       = "train_events"
	tablePeriods      = "train_unavailable_periods"
	tableBaseChecks   = "train_base_checks"
)

// Tables returns the names of train's tables, a new slice on every call.
func Tables() []string {
	return []string{
		tableProjects, tableTargets, tableEntries, tableDependencies, tableSegments, tableCheckRuns,
		tableReports, tableActions, tableEvents, tablePeriods, tableBaseChecks,
	}
}

// Config is what New needs. Both fields are required.
type Config struct {
	// DB is the service's database handle, with speed's tenant plugin
	// installed and train's migrations applied.
	DB *gorm.DB
	// Seq is train's change sequence; it grows after every committed
	// transaction that changed train's tables.
	Seq changeseq.Seq
}

// Store reads and writes train's tables. It holds no state besides its
// configuration and is safe for concurrent use.
type Store struct {
	db  *gorm.DB
	seq changeseq.Seq
}

var _ changeseq.Waiter = (*Store)(nil)

// New returns a store on c. It returns an error matching ErrInvalid, naming
// the field, when a field of c is nil.
func New(c Config) (*Store, error) {
	switch {
	case c.DB == nil:
		return nil, fmt.Errorf("%w: Config.DB is nil", ErrInvalid)
	case c.Seq == nil:
		return nil, fmt.Errorf("%w: Config.Seq is nil", ErrInvalid)
	}
	return &Store{db: c.DB, seq: c.Seq}, nil
}

// ChangeSeq returns the current value of train's change sequence.
func (s *Store) ChangeSeq() uint64 {
	return s.seq.ChangeSeq()
}

// WaitChange returns train's change sequence as soon as it is greater than
// seen, at once when it already is, and ctx.Err() when ctx ends first.
func (s *Store) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	return s.seq.WaitChange(ctx, seen)
}
