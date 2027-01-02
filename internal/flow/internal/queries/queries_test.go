package queries_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/queries"
)

// TestNewRefusesMissingParts checks that New names every missing part, alone
// and all together.
func TestNewRefusesMissingParts(t *testing.T) {
	r := open(t)
	drop := map[string]func(*queries.Config){
		"DB":     func(c *queries.Config) { c.DB = nil },
		"Store":  func(c *queries.Config) { c.Store = nil },
		"Ledger": func(c *queries.Config) { c.Ledger = nil },
		"Agent":  func(c *queries.Config) { c.Agent = nil },
		"Clock":  func(c *queries.Config) { c.Clock = nil },
		"State":  func(c *queries.Config) { c.State = nil },
	}
	for name, edit := range drop {
		c := r.config()
		edit(&c)
		q, err := queries.New(c)
		if !errors.Is(err, core.ErrInvalid) || q != nil {
			t.Errorf("without %s: %v, %v; want core.ErrInvalid", name, q, err)
			continue
		}
		for other := range drop {
			if named := strings.Contains(err.Error(), "missing "+other); named != (other == name) {
				t.Errorf("without %s: %q names %s: %v", name, err, other, named)
			}
		}
	}
	_, err := queries.New(queries.Config{})
	for name := range drop {
		if err == nil || !strings.Contains(err.Error(), "missing "+name) {
			t.Errorf("empty config: %v does not name %s", err, name)
		}
	}
}

// delegations calls each query passed to State once with ctx and tx.
func delegations(q *queries.Queries) map[string]func(ctx context.Context, tx *gorm.DB) error {
	return map[string]func(ctx context.Context, tx *gorm.DB) error{
		"Items": func(ctx context.Context, tx *gorm.DB) error {
			_, err := q.Items(ctx, tx, flow.ItemQuery{Project: projectA})
			return err
		},
		"Queues": func(ctx context.Context, tx *gorm.DB) error {
			_, err := q.Queues(ctx, tx, projectA)
			return err
		},
		"SessionWaits": func(ctx context.Context, tx *gorm.DB) error {
			_, err := q.SessionWaits(ctx, tx, projectA)
			return err
		},
	}
}

// TestRequireTenant checks that each query passed to State returns speed's
// error itself without a tenant, before State is called.
func TestRequireTenant(t *testing.T) {
	r := open(t)
	for name, call := range delegations(r.q) {
		if err := call(t.Context(), nil); !errors.Is(err, tenant.ErrNoTenantInContext) || errors.Unwrap(err) != nil {
			t.Errorf("%s without a tenant = %v, want tenant.ErrNoTenantInContext itself", name, err)
		}
	}
	if calls := r.state.got(); len(calls) != 0 {
		t.Errorf("State was called without a tenant: %+v", calls)
	}
}

// TestStateDelegation checks that Items, Queues and SessionWaits reach State
// with their arguments, the caller's context and the caller's transaction,
// or a read-only transaction when the caller gives none, and that State's
// results and errors come back unchanged. A malformed query never reaches
// State.
func TestStateDelegation(t *testing.T) {
	r := open(t)
	r.state.items = []flow.ItemView{{Object: flow.ObjectRef{Kind: flow.ObjectUnit, Project: projectA, ID: string(unitA)}}}
	r.state.queues = flow.QueueView{Architect: []flow.QueueEntry{{Project: projectA, Units: []ids.ItemID{unitA}}}}
	r.state.waits = []flow.SessionWait{{Owner: flow.ObjectRef{Kind: flow.ObjectUnit, Project: projectA, ID: string(unitA)}}}
	iq := flow.ItemQuery{Project: projectA, Items: []ids.ItemID{unitA}, Open: true}

	items, err := r.q.Items(r.ctx, nil, iq)
	if err != nil || !reflect.DeepEqual(items, r.state.items) {
		t.Fatalf("Items = %+v, %v; want State's %+v", items, err, r.state.items)
	}
	queues, err := r.q.Queues(r.ctx, nil, projectA)
	if err != nil || !reflect.DeepEqual(queues, r.state.queues) {
		t.Errorf("Queues = %+v, %v; want State's", queues, err)
	}
	waits, err := r.q.SessionWaits(r.ctx, nil, "")
	if err != nil || !reflect.DeepEqual(waits, r.state.waits) {
		t.Errorf("SessionWaits = %+v, %v; want State's", waits, err)
	}
	want := []stateCall{
		{method: "Items", items: iq, tenant: true, inTx: true, readOnly: true},
		{method: "Queues", project: projectA, tenant: true, inTx: true, readOnly: true},
		{method: "SessionWaits", tenant: true, inTx: true, readOnly: true},
	}
	calls := r.state.got()
	for i := range calls {
		calls[i].pool = nil
	}
	if !reflect.DeepEqual(calls, want) {
		t.Errorf("without a transaction State got\n%+v\nwant read-only transactions\n%+v", calls, want)
	}

	var pool gorm.ConnPool
	err = r.inTx(func(ctx context.Context, tx *gorm.DB) error {
		pool = tx.Statement.ConnPool
		for name, call := range delegations(r.q) {
			if callErr := call(ctx, tx); callErr != nil {
				t.Errorf("%s in the caller's transaction: %v", name, callErr)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("transaction: %v", err)
	}
	for _, c := range r.state.got()[len(want):] {
		if c.pool != pool || c.readOnly || !c.tenant {
			t.Errorf("%s in the caller's transaction got another handle or context: %+v", c.method, c)
		}
	}

	r.state.err = errors.New("secret-state-marker")
	for name, call := range delegations(r.q) {
		if err := call(r.ctx, nil); !errors.Is(err, r.state.err) || strings.Contains(err.Error(), "secret-state-marker") {
			t.Errorf("%s when State fails = %v, want its class without State's text", name, err)
		}
	}

	r.state.err = nil
	before := len(r.state.got())
	malformed := map[string]error{}
	_, malformed["Items"] = r.q.Items(r.ctx, nil, flow.ItemQuery{Items: []ids.ItemID{unitA, unitA}})
	_, malformed["Queues"] = r.q.Queues(r.ctx, nil, "p1")
	_, malformed["SessionWaits"] = r.q.SessionWaits(r.ctx, nil, "p1")
	for name, err := range malformed {
		if !errors.Is(err, flow.ErrInvalidRequest) {
			t.Errorf("%s with a malformed argument: err = %v, want ErrInvalidRequest", name, err)
		}
	}
	if after := len(r.state.got()); after != before {
		t.Errorf("malformed queries reached State %d times", after-before)
	}
}
