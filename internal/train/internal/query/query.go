package query

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// Snapshots gives the core's states of a project's target branches.
type Snapshots interface {
	// Branches returns the state of every target branch of project that has
	// a row, as the project's next processing loads it, reading in tx and
	// writing nothing.
	Branches(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]core.State, error)
}

// Config is what New needs.
type Config struct {
	// Store reads train's tables; required.
	Store store.ReadRepository
	// Snapshots gives the states the views explain; required.
	Snapshots Snapshots
}

// Queries has the query methods of train.Reader but ReadEvents and the
// change sequence. Each runs its reads in the caller's tx, or in one
// read-only transaction the store opens when tx is nil, and writes nothing.
// It holds no state besides its configuration and is safe for concurrent
// use.
type Queries struct {
	store     store.ReadRepository
	snapshots Snapshots
}

var (
	errNilStore     = errors.New("train query: Config.Store is nil")
	errNilSnapshots = errors.New("train query: Config.Snapshots is nil")
)

// New returns the queries on c, or an error naming each nil field of c.
func New(c Config) (*Queries, error) {
	var errs []error
	if c.Store == nil {
		errs = append(errs, errNilStore)
	}
	if c.Snapshots == nil {
		errs = append(errs, errNilSnapshots)
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return &Queries{store: c.Store, snapshots: c.Snapshots}, nil
}

// inSnapshot runs fn in tx, or in one read-only transaction the store opens
// when tx is nil, so that all reads of a query see one snapshot.
func (q *Queries) inSnapshot(ctx context.Context, tx *gorm.DB, fn func(tx *gorm.DB) error) error {
	if tx != nil {
		return fn(tx)
	}
	return q.store.ReadOnly(ctx, fn)
}

// checkFilter returns an error wrapping train.ErrInvalidRequest that names
// each malformed field of f.
func checkFilter(f train.Filter) error {
	var bad []string
	if _, err := ids.Parse[ids.ProjectID](string(f.Project)); err != nil {
		bad = append(bad, "Filter.Project is not a canonical identifier")
	}
	if !f.Since.IsZero() && !f.Until.IsZero() && f.Since.After(f.Until) {
		bad = append(bad, "Filter.Since is after Filter.Until")
	}
	if len(bad) == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s", train.ErrInvalidRequest, strings.Join(bad, "; "))
}
