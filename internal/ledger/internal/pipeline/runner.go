package pipeline

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/vislake/speed/pkg/changelog"
	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// ErrInvalidConfig reports a Config that lacks a part the constructor needs.
var ErrInvalidConfig = errors.New("pipeline: invalid config")

// Derivation is the pipeline's port to the derivation of the ledger's state.
// Its methods are pure: they read their arguments only and modify none.
type Derivation interface {
	// Apply returns the Book that results from writing w into before.
	Apply(before *model.Book, w model.Writes) (*model.Book, error)
	// Compare returns the changes w makes from before to after, in the order
	// the change log keeps them, each with Project, Item, Kind, Records and
	// Detail set and Number, At and By zero.
	Compare(before, after *model.Book, w model.Writes) ([]ledger.Change, error)
	// ChangedItems returns the items whose records w changes in b, each once,
	// in ascending order of identifier.
	ChangedItems(b *model.Book, w model.Writes) ([]ids.ItemID, error)
}

// Config holds the parts of the pipeline. New needs Store, Derivation, IDs,
// Projects, Clock, Log and Seq; DB and Keys serve the reads of changes.
type Config struct {
	// DB is the ledger's database handle, outside any transaction.
	DB *gorm.DB
	// Store loads and persists the ledger's records.
	Store model.Store
	// Derivation derives the Book after a write, its changes and the items
	// it changed.
	Derivation Derivation
	// IDs gives the identifiers of new records.
	IDs model.IDSource
	// Projects answers which of a scope's projects were registered.
	Projects model.Projects
	// Clock gives the time of each write.
	Clock clock.Clock
	// Log holds the change stream StreamName; Keys reads it by key.
	Log  changelog.Log
	Keys changelog.KeyReader
	// Seq is bumped once after the commit of each Run that appended changes.
	Seq changeseq.Seq
}

// Runner is the ledger's write pipeline. It keeps nothing between calls and is
// safe for concurrent use when its parts are.
type Runner struct {
	store      model.Store
	derivation Derivation
	ids        model.IDSource
	projects   model.Projects
	clock      clock.Clock
	log        changelog.Log
	seq        changeseq.Seq
}

var _ model.Runner = (*Runner)(nil)

// New returns the Runner over c. A nil Store, Derivation, IDs, Projects, Clock,
// Log or Seq is an error wrapping ErrInvalidConfig that names each one missing.
func New(c Config) (*Runner, error) {
	var missing []string
	for _, part := range []struct {
		name   string
		absent bool
	}{
		{"Store", c.Store == nil},
		{"Derivation", c.Derivation == nil},
		{"IDs", c.IDs == nil},
		{"Projects", c.Projects == nil},
		{"Clock", c.Clock == nil},
		{"Log", c.Log == nil},
		{"Seq", c.Seq == nil},
	} {
		if part.absent {
			missing = append(missing, part.name)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("%w: New needs %s", ErrInvalidConfig, strings.Join(missing, ", "))
	}
	return &Runner{
		store: c.Store, derivation: c.Derivation, ids: c.IDs, projects: c.Projects,
		clock: c.Clock, log: c.Log, seq: c.Seq,
	}, nil
}

// Run runs m as one write of the tenant of ctx in tx, a transaction the caller
// opened with db.Transact; ctx is the context Transact handed to its function,
// or one derived from it.
//
// Every call loads m's scope in tx, so it sees tx's earlier writes, and asks
// Config.Projects for the scope's projects before m applies; m's error is
// returned unchanged. Writes that are a duplicate or hold no row are returned
// without writing anything. Other Writes need a valid registrant in By and at
// least one change, each with a project, a valid kind and valid enumeration
// values in its records and detail. Run gives every change By.Registrant and
// the time of the write, then, in a savepoint of tx, persists the rows,
// appends the changes in the derivation's order, numbering them, and
// registers the bump of Config.Seq for after the commit. Changed is the
// derivation's ChangedItems, which must be in ascending order without
// repeats.
//
// A nil tx or one outside a transaction is refused with an error wrapping
// dbtx.ErrNotTransaction, and a ctx without a tenant with one wrapping
// tenant.ErrNoTenantInContext, before anything is read. A transaction not
// opened with db.Transact gives an error wrapping db.ErrNoAfterCommit. On every
// error nothing is written.
func (r *Runner) Run(ctx context.Context, tx *gorm.DB, m model.Mutation) (model.Applied, error) {
	if tx == nil || tx.Statement == nil {
		return model.Applied{}, fmt.Errorf("pipeline: run: %w", dbtx.ErrNotTransaction)
	}
	if _, ok := tx.Statement.ConnPool.(gorm.TxCommitter); !ok {
		return model.Applied{}, fmt.Errorf("pipeline: run: %w", dbtx.ErrNotTransaction)
	}
	t, ok := tenant.FromContext(ctx)
	if !ok {
		return model.Applied{}, fmt.Errorf("pipeline: run: %w", tenant.ErrNoTenantInContext)
	}

	scope := m.Scope()
	before, err := r.store.Load(ctx, tx, scope)
	if err != nil {
		return model.Applied{}, fmt.Errorf("pipeline: load: %w", err)
	}
	if before == nil {
		return model.Applied{}, errors.New("pipeline: load returned no book")
	}
	if err = r.fillProjects(ctx, tx, before, scope.Projects); err != nil {
		return model.Applied{}, err
	}
	env := model.Env{Now: clock.NowUTC(r.clock), IDs: r.ids}
	w, err := m.Apply(before, env)
	if err != nil {
		return model.Applied{}, err
	}
	if w.Duplicate != (ledger.RecordRef{}) || !hasRows(w) {
		return model.Applied{Writes: w}, nil
	}

	if !validRegistrant(w.By.Registrant) {
		return model.Applied{}, fmt.Errorf("pipeline: writes registrant %+v is invalid", w.By.Registrant)
	}
	changed, err := r.derivation.ChangedItems(before, w)
	if err != nil {
		return model.Applied{}, fmt.Errorf("pipeline: changed items: %w", err)
	}
	for i := 1; i < len(changed); i++ {
		if changed[i-1] >= changed[i] {
			return model.Applied{}, fmt.Errorf("pipeline: changed items not strictly ascending: %q after %q", changed[i], changed[i-1])
		}
	}
	after, err := r.derivation.Apply(before, w)
	if err != nil {
		return model.Applied{}, fmt.Errorf("pipeline: apply: %w", err)
	}
	derived, err := r.derivation.Compare(before, after, w)
	if err != nil {
		return model.Applied{}, fmt.Errorf("pipeline: compare: %w", err)
	}
	if len(derived) == 0 {
		return model.Applied{}, errors.New("pipeline: writes with rows gave no change")
	}
	changes := slices.Clone(derived)
	records := make([]changelog.Record, len(changes))
	for i := range changes {
		changes[i].By = w.By.Registrant
		changes[i].At = env.Now
		if records[i], err = encodeChange(t, changes[i]); err != nil {
			return model.Applied{}, fmt.Errorf("pipeline: change %d of %d: %w", i+1, len(changes), err)
		}
	}

	err = db.Transact(ctx, tx, func(sctx context.Context, stx *gorm.DB) error {
		if berr := changeseq.BumpAfterCommit(sctx, r.seq); berr != nil {
			return berr
		}
		if perr := r.store.Persist(sctx, stx, w); perr != nil {
			return fmt.Errorf("persist: %w", perr)
		}
		for i, rec := range records {
			n, aerr := r.log.Append(stx, StreamName, rec)
			if aerr != nil {
				return fmt.Errorf("append change %d of %d: %w", i+1, len(records), aerr)
			}
			changes[i].Number = n
		}
		return nil
	})
	if err != nil {
		return model.Applied{}, fmt.Errorf("pipeline: write: %w", err)
	}
	return model.Applied{Writes: w, Changes: changes, Changed: changed}, nil
}

// fillProjects sets b.Projects[p] for every distinct p of projects from the
// Projects port, read in tx.
func (r *Runner) fillProjects(ctx context.Context, tx *gorm.DB, b *model.Book, projects []ids.ProjectID) error {
	if len(projects) == 0 {
		return nil
	}
	if b.Projects == nil {
		b.Projects = make(map[ids.ProjectID]bool, len(projects))
	}
	asked := make(map[ids.ProjectID]bool, len(projects))
	for _, p := range projects {
		if asked[p] {
			continue
		}
		asked[p] = true
		registered, err := r.projects.Registered(ctx, tx, p)
		if err != nil {
			return fmt.Errorf("pipeline: project %q: %w", p, err)
		}
		b.Projects[p] = registered
	}
	return nil
}

// hasRows reports whether w holds a row. Every slice field of Writes holds
// rows, so a field added to Writes counts without a change here.
func hasRows(w model.Writes) bool {
	v := reflect.ValueOf(w)
	for i := range v.NumField() {
		if f := v.Field(i); f.Kind() == reflect.Slice && f.Len() > 0 {
			return true
		}
	}
	return false
}
