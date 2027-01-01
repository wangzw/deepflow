package reads

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Loader loads the records a scope names, as model.Store.Load does. The
// queries read through it and have no way to write.
type Loader interface {
	Load(ctx context.Context, tx *gorm.DB, s model.Scope) (*model.Book, error)
}

var _ Loader = model.Store(nil)

// Config holds the parts of a Reader. DB is the database handle outside any
// transaction, on which a query given no transaction opens its own.
type Config struct {
	DB     *gorm.DB
	Store  Loader
	Lookup model.Lookup
}

// Reader is the implementation of Queries. It keeps nothing between calls and
// is safe for concurrent use when its parts are.
type Reader struct {
	db     *gorm.DB
	store  Loader
	lookup model.Lookup
}

// New returns the Reader over c. A nil DB, Store or Lookup is an error naming
// each one missing.
func New(c Config) (*Reader, error) {
	var missing []string
	if c.DB == nil {
		missing = append(missing, "DB")
	}
	if c.Store == nil {
		missing = append(missing, "Store")
	}
	if c.Lookup == nil {
		missing = append(missing, "Lookup")
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("reads: New needs %s", strings.Join(missing, ", "))
	}
	return &Reader{db: c.DB, store: c.Store, lookup: c.Lookup}, nil
}

// Queries is ledger.Reader without its change reads and its wait for change:
// the methods, with their signatures and contract, of ledger.Reader that
// Reader answers.
type Queries interface {
	Items(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]ledger.Item, error)
	ListItems(ctx context.Context, tx *gorm.DB, f ledger.ItemFilter) (ledger.ItemPage, error)
	Plans(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]ledger.ItemPlans, error)
	StartableAt(ctx context.Context, tx *gorm.DB, units []ids.ItemID) (map[ids.ItemID]time.Time, error)
	TaskVerdicts(ctx context.Context, tx *gorm.DB, tasks []ids.ItemID) ([]ledger.TaskVerdict, error)
	Constraints(ctx context.Context, tx *gorm.DB, f ledger.ConstraintFilter) ([]ledger.Constraint, error)
	Waiters(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error)
	Holds(ctx context.Context, tx *gorm.DB, f ledger.HoldFilter) ([]ledger.HoldRecord, error)
	HoldsNaming(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ledger.HoldRecord, error)
	Decisions(ctx context.Context, tx *gorm.DB, f ledger.DecisionFilter) (ledger.DecisionPage, error)
	Pendings(ctx context.Context, tx *gorm.DB, f ledger.PendingFilter) (ledger.PendingPage, error)
	Events(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]ledger.EventRecord, error)
	Event(ctx context.Context, tx *gorm.DB, id ids.EventID) (ledger.EventRecord, error)
	CheckCycle(ctx context.Context, tx *gorm.DB, p ledger.CycleProposal) (ledger.CycleResult, error)
}

// read runs fn in one transaction once ctx is known to carry a tenant: in tx
// when the caller gives one, else in a read-only transaction of its own that
// commits when fn returns nil. An error of fn is returned unchanged.
func (r *Reader) read(ctx context.Context, tx *gorm.DB, fn func(tx *gorm.DB) error) error {
	if err := requireTenant(ctx); err != nil {
		return err
	}
	return dbtx.ReadOnly(ctx, r.db, tx, fn)
}

// requireTenant fails with an error wrapping tenant.ErrNoTenantInContext when
// ctx carries no tenant. A query that returns before it reads still checks.
func requireTenant(ctx context.Context) error {
	if _, ok := tenant.FromContext(ctx); !ok {
		return fmt.Errorf("reads: %w", tenant.ErrNoTenantInContext)
	}
	return nil
}
