package service

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/inputs"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// defaultTellWait is how long a tell waits for its outcome when Config.TellWait
// is zero.
const defaultTellWait = 10 * time.Second

// RecordFunc records the result of a project registration. The registrar
// calls it exactly once: inside the write transaction of the store's Transact
// in which it stores the registered project, or in a transaction of its own
// when the registration is refused (project is empty then). reply passes
// flow.ControlReply.Validate for a register-project control.
type RecordFunc = func(ctx context.Context, tx *gorm.DB, project ids.ProjectID, reply flow.ControlReply) error

// Registrar carries out the registration of a project (design-flow "登记项目").
// It returns nil once the transaction that called record has committed; an
// error means nothing was recorded.
type Registrar interface {
	Register(ctx context.Context, c flow.RegisterProject, record RecordFunc) error
}

// Precheck runs outside any transaction after the generic checks of a call.
// A non-empty refusal is recorded as not applied; a detail goes with the
// pending reply, as for the credential names the directory lacks; an error is
// returned and nothing is recorded.
type Precheck func(ctx context.Context, req flow.ControlRequest, project ids.ProjectID) (refusal string, detail flow.ControlDetail, err error)

// Config is what a Service is built from. Prechecks and TellWait are
// optional; TellWait zero means ten seconds.
type Config struct {
	DB        *gorm.DB
	Store     store.Repository
	Changes   changeseq.Waiter
	Journal   *inputs.Journal
	Ledger    port.LedgerReader
	Agent     port.Agent
	Clock     clock.Clock
	Registrar Registrar
	Prechecks map[flow.ControlKind]Precheck
	TellWait  time.Duration
}

// Service implements flow.Controls, flow.StalledRuns and changeseq.Waiter.
type Service struct {
	db        *gorm.DB
	store     store.Repository
	changes   changeseq.Waiter
	journal   *inputs.Journal
	ledger    port.LedgerReader
	agent     port.Agent
	clock     clock.Clock
	registrar Registrar
	prechecks map[flow.ControlKind]Precheck
	tellWait  time.Duration
}

var (
	_ flow.Controls    = (*Service)(nil)
	_ flow.StalledRuns = (*Service)(nil)
	_ changeseq.Waiter = (*Service)(nil)
)

// New returns a Service over c. The error wraps core.ErrInvalid and names
// every missing part among DB, Store, Changes, Journal, Ledger, Agent, Clock
// and Registrar; a precheck for register-project or tell-session, which
// cannot have one, or for an unknown kind, or a nil precheck, is refused too.
func New(c Config) (*Service, error) {
	var problems []string
	for _, p := range []struct {
		name string
		nil  bool
	}{
		{"DB", c.DB == nil},
		{"Store", c.Store == nil},
		{"Changes", c.Changes == nil},
		{"Journal", c.Journal == nil},
		{"Ledger", c.Ledger == nil},
		{"Agent", c.Agent == nil},
		{"Clock", c.Clock == nil},
		{"Registrar", c.Registrar == nil},
	} {
		if p.nil {
			problems = append(problems, "missing "+p.name)
		}
	}
	for kind, check := range c.Prechecks {
		switch {
		case !kind.Valid():
			problems = append(problems, fmt.Sprintf("precheck for unknown kind %q", kind))
		case kind == flow.ControlRegisterProject || kind == flow.ControlTellSession:
			problems = append(problems, fmt.Sprintf("a %s control cannot have a precheck", kind))
		case check == nil:
			problems = append(problems, fmt.Sprintf("nil precheck for %s", kind))
		}
	}
	if len(problems) > 0 {
		slices.Sort(problems)
		return nil, fmt.Errorf("%w: service: %s", core.ErrInvalid, strings.Join(problems, ", "))
	}
	wait := c.TellWait
	if wait == 0 {
		wait = defaultTellWait
	}
	return &Service{
		db: c.DB, store: c.Store, changes: c.Changes, journal: c.Journal, ledger: c.Ledger, agent: c.Agent,
		clock: c.Clock, registrar: c.Registrar, prechecks: maps.Clone(c.Prechecks), tellWait: wait,
	}, nil
}

// With returns the whole contract of flow: s for the controls, the stalled
// runs and the waiter, q for the queries.
func (s *Service) With(q flow.Queries) flow.Service {
	return whole{Service: s, Queries: q}
}

type whole struct {
	*Service
	flow.Queries
}

// ChangeSeq returns the change sequence of flow's store.
func (s *Service) ChangeSeq() uint64 { return s.changes.ChangeSeq() }

// WaitChange returns the change sequence as soon as it is greater than seen.
// It returns tenant.ErrNoTenantInContext without a tenant in ctx, and ctx.Err()
// itself when ctx ends first.
func (s *Service) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	if err := requireTenant(ctx); err != nil {
		return 0, err
	}
	return s.changes.WaitChange(ctx, seen)
}

func requireTenant(ctx context.Context) error {
	if _, ok := tenant.FromContext(ctx); !ok {
		return tenant.ErrNoTenantInContext
	}
	return nil
}

var errNotImplemented = errors.New("service: not implemented")

// Call executes req; the control path is not implemented yet.
func (s *Service) Call(ctx context.Context, req flow.ControlRequest) (flow.ControlReply, error) {
	if err := requireTenant(ctx); err != nil {
		return flow.ControlReply{}, err
	}
	return flow.ControlReply{}, errNotImplemented
}

// ProposeStall proposes that run is stalled in situation sit; not implemented yet.
func (s *Service) ProposeStall(ctx context.Context, run ids.RunID, sit flow.Situation) error {
	if err := requireTenant(ctx); err != nil {
		return err
	}
	return errNotImplemented
}

// ClearStall says that situation sit of run has passed; not implemented yet.
func (s *Service) ClearStall(ctx context.Context, run ids.RunID, sit flow.Situation) error {
	if err := requireTenant(ctx); err != nil {
		return err
	}
	return errNotImplemented
}
