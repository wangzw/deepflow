package queries

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// State computes the state of items, the queues and what sessions and
// reports wait for. Items, Queues and SessionWaits follow flow.StateQueries
// and always get a transaction. ReportWaits runs in tx, which is never nil,
// and returns the waits of each report given (design-reconcile "任务、需求和跨项
// 目的报告").
type State interface {
	Items(ctx context.Context, tx *gorm.DB, q flow.ItemQuery) ([]flow.ItemView, error)
	Queues(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (flow.QueueView, error)
	SessionWaits(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]flow.SessionWait, error)
	ReportWaits(ctx context.Context, tx *gorm.DB, reports []ids.ReportID) (map[ids.ReportID][]flow.WaitRecord, error)
}

// Config is what Queries are built from; every part is required.
type Config struct {
	DB     *gorm.DB
	Store  store.Repository
	Ledger port.LedgerReader
	Agent  port.Agent
	Clock  clock.Clock
	State  State
}

// Queries implements flow's queries over its tables and passes the rest to
// State.
type Queries struct {
	db     *gorm.DB
	store  store.Repository
	ledger port.LedgerReader
	agent  port.Agent
	clock  clock.Clock
	state  State
}

// New returns Queries over c. The error wraps core.ErrInvalid and names every
// missing part among DB, Store, Ledger, Agent, Clock and State.
func New(c Config) (*Queries, error) {
	var missing []string
	for _, p := range []struct {
		name string
		nil  bool
	}{
		{"DB", c.DB == nil},
		{"Store", c.Store == nil},
		{"Ledger", c.Ledger == nil},
		{"Agent", c.Agent == nil},
		{"Clock", c.Clock == nil},
		{"State", c.State == nil},
	} {
		if p.nil {
			missing = append(missing, "missing "+p.name)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("%w: queries: %s", core.ErrInvalid, strings.Join(missing, ", "))
	}
	return &Queries{db: c.DB, store: c.Store, ledger: c.Ledger, agent: c.Agent, clock: c.Clock, state: c.State}, nil
}

// read runs fn after the tenant check, in tx or in a read-only transaction of
// its own when tx is nil.
func (q *Queries) read(ctx context.Context, tx *gorm.DB, fn func(tx *gorm.DB) error) error {
	if err := requireTenant(ctx); err != nil {
		return err
	}
	var fnErr error
	err := dbtx.ReadOnly(ctx, q.db, tx, func(tx *gorm.DB) error {
		fnErr = fn(tx)
		return fnErr
	})
	switch {
	case fnErr != nil:
		return fnErr
	case err != nil:
		return readFailed("its transaction", err)
	}
	return nil
}

func requireTenant(ctx context.Context) error {
	if _, ok := tenant.FromContext(ctx); !ok {
		return tenant.ErrNoTenantInContext
	}
	return nil
}

// checkProject returns nil for an empty project or an identifier, and
// flow.ErrInvalidRequest naming the field otherwise.
func checkProject(project ids.ProjectID) error {
	if project == "" {
		return nil
	}
	if _, err := ids.Parse[ids.ProjectID](string(project)); err != nil {
		return fmt.Errorf("%w: project: %w", flow.ErrInvalidRequest, err)
	}
	return nil
}

// readError is an error of a read whose text names the operation and the
// class of its cause, never the cause's text.
type readError struct {
	text  string
	cause error
}

func (e *readError) Error() string { return e.text }
func (e *readError) Unwrap() error { return e.cause }

var readClasses = []errclass.Named{
	{Err: db.ErrBusy, Name: "busy"},
	{Err: core.ErrInvalid, Name: "invalid"},
	{Err: store.ErrConflict, Name: "conflict"},
	{Err: store.ErrNotFound, Name: "not found"},
}

// readFailed returns err, the failure of what a read was doing, as an error
// that wraps it and names only its class.
func readFailed(what string, err error) error {
	var re *readError
	if errors.As(err, &re) {
		return err
	}
	return &readError{text: fmt.Sprintf("flow: read: %s failed: %s", what, errclass.Of(err, readClasses...)), cause: err}
}

// delegate checks the tenant and check's result, then runs call in tx or in a
// read-only transaction of its own and returns what call returns.
func delegate[T any](ctx context.Context, q *Queries, tx *gorm.DB, check error, call func(tx *gorm.DB) (T, error)) (T, error) {
	var out T
	if err := requireTenant(ctx); err != nil {
		return out, err
	}
	if check != nil {
		return out, check
	}
	err := q.read(ctx, tx, func(tx *gorm.DB) error {
		var err error
		out, err = call(tx)
		return err
	})
	return out, err
}

// Items returns State.Items for iq.
func (q *Queries) Items(ctx context.Context, tx *gorm.DB, iq flow.ItemQuery) ([]flow.ItemView, error) {
	return delegate(ctx, q, tx, iq.Validate(), func(tx *gorm.DB) ([]flow.ItemView, error) {
		items, err := q.state.Items(ctx, tx, iq)
		if err != nil {
			return nil, readFailed("the items", err)
		}
		return items, nil
	})
}

// Queues returns State.Queues for project.
func (q *Queries) Queues(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (flow.QueueView, error) {
	return delegate(ctx, q, tx, checkProject(project), func(tx *gorm.DB) (flow.QueueView, error) {
		view, err := q.state.Queues(ctx, tx, project)
		if err != nil {
			return flow.QueueView{}, readFailed("the queues", err)
		}
		return view, nil
	})
}

// SessionWaits returns State.SessionWaits for project.
func (q *Queries) SessionWaits(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]flow.SessionWait, error) {
	return delegate(ctx, q, tx, checkProject(project), func(tx *gorm.DB) ([]flow.SessionWait, error) {
		waits, err := q.state.SessionWaits(ctx, tx, project)
		if err != nil {
			return nil, readFailed("the session waits", err)
		}
		return waits, nil
	})
}
