package reads

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// probe is a Loader and the Items method of model.Lookup over book; it records
// the scope of every Load and the handle of every call. The other Lookup
// methods are not implemented.
type probe struct {
	model.Lookup
	book   *model.Book
	scopes []model.Scope
	txs    []*gorm.DB
}

func (p *probe) Load(_ context.Context, tx *gorm.DB, s model.Scope) (*model.Book, error) {
	p.scopes = append(p.scopes, s)
	p.txs = append(p.txs, tx)
	out := newBook()
	for _, id := range s.Items {
		rec, ok := p.book.Items[id]
		if !ok {
			continue
		}
		out.Items[id] = rec
		out.Events[id] = p.book.Events[id]
		for _, c := range p.book.Constraints {
			if c.Key.Waiting == id {
				out.Constraints = append(out.Constraints, c)
			}
		}
	}
	return out, nil
}

func (p *probe) Items(_ context.Context, tx *gorm.DB, q model.ItemQuery) ([]ids.ItemID, error) {
	p.txs = append(p.txs, tx)
	var out []ids.ItemID
	for _, id := range q.IDs {
		if _, ok := p.book.Items[id]; ok && !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out, nil
}

func tenantContext(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), tenant.ID("reads-tenant"))
}

// newProbeReader returns a Reader over a database with the one table
// reads_probe and a probe over an empty book. The database logs to t, since
// a test writes in a read-only transaction on purpose.
func newProbeReader(t *testing.T) (*Reader, *probe, *gorm.DB) {
	t.Helper()
	handle := dbtest.OpenWith(t, sqlitetest.Options{Log: t}).DB()
	if err := handle.Exec("CREATE TABLE reads_probe (id INTEGER PRIMARY KEY)").Error; err != nil {
		t.Fatalf("create table: %v", err)
	}
	p := &probe{book: newBook()}
	r, err := New(Config{DB: handle, Store: p, Lookup: p})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r, p, handle
}

// loadThroughProbe is a query body that calls the Loader once with its
// transaction.
func loadThroughProbe(ctx context.Context, r *Reader) func(*gorm.DB) error {
	return func(h *gorm.DB) error {
		_, err := r.store.Load(ctx, h, model.Scope{})
		return err
	}
}

// TestReadRequiresTenant checks that a query without a tenant in its context
// fails before any port is called.
func TestReadRequiresTenant(t *testing.T) {
	r, p, _ := newProbeReader(t)
	err := r.read(context.Background(), nil, loadThroughProbe(context.Background(), r))
	if !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Fatalf("error = %v, want one wrapping tenant.ErrNoTenantInContext", err)
	}
	if len(p.txs) != 0 {
		t.Fatalf("ports called %d times, want none", len(p.txs))
	}
}

// TestReadUsesCallerTransaction checks that a query given the caller's
// transaction runs in it and leaves it open.
func TestReadUsesCallerTransaction(t *testing.T) {
	r, p, handle := newProbeReader(t)
	ctx := tenantContext(t)
	same := false
	err := db.Transact(ctx, handle, func(ctx context.Context, tx *gorm.DB) error {
		if err := r.read(ctx, tx, loadThroughProbe(ctx, r)); err != nil {
			return err
		}
		same = len(p.txs) == 1 && p.txs[0].Statement.ConnPool == tx.Statement.ConnPool
		return tx.Exec("INSERT INTO reads_probe (id) VALUES (1)").Error
	})
	if err != nil {
		t.Fatalf("caller's transaction after the query: %v", err)
	}
	if !same {
		t.Fatal("the port did not run in the caller's transaction")
	}
}

// TestReadOpensReadOnlyTransaction checks that a query given no transaction
// runs its ports in a read-only transaction of its own.
func TestReadOpensReadOnlyTransaction(t *testing.T) {
	r, p, _ := newProbeReader(t)
	ctx := tenantContext(t)
	var insert error
	err := r.read(ctx, nil, func(h *gorm.DB) error {
		if err := loadThroughProbe(ctx, r)(h); err != nil {
			return err
		}
		insert = h.Exec("INSERT INTO reads_probe (id) VALUES (1)").Error
		return nil
	})
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(p.txs) != 1 {
		t.Fatalf("ports called %d times, want 1", len(p.txs))
	}
	if _, ok := p.txs[0].Statement.ConnPool.(gorm.TxCommitter); !ok {
		t.Fatal("the port received a handle outside a transaction")
	}
	if insert == nil {
		t.Fatal("a write in the query's transaction succeeded")
	}
}

// TestReadRefusesNonTransaction checks that a caller's handle that is not
// inside a transaction is refused before any port is called.
func TestReadRefusesNonTransaction(t *testing.T) {
	r, p, handle := newProbeReader(t)
	ctx := tenantContext(t)
	err := r.read(ctx, handle, loadThroughProbe(ctx, r))
	if !errors.Is(err, dbtx.ErrNotTransaction) {
		t.Fatalf("error = %v, want one wrapping dbtx.ErrNotTransaction", err)
	}
	if len(p.txs) != 0 {
		t.Fatalf("ports called %d times, want none", len(p.txs))
	}
}

// TestNewRejectsMissingParts checks that New refuses a Config without a
// database, a loader or a lookup and names what is missing.
func TestNewRejectsMissingParts(t *testing.T) {
	handle := dbtest.Open(t).DB()
	p := &probe{book: newBook()}
	cases := []struct {
		name string
		c    Config
		want []string
	}{
		{"nothing", Config{}, []string{"DB", "Store", "Lookup"}},
		{"no DB", Config{Store: p, Lookup: p}, []string{"DB"}},
		{"no Store", Config{DB: handle, Lookup: p}, []string{"Store"}},
		{"no Lookup", Config{DB: handle, Store: p}, []string{"Lookup"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r, err := New(c.c)
			if err == nil || r != nil {
				t.Fatalf("New = %v, %v; want an error", r, err)
			}
			for _, part := range c.want {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("error %q does not name %s", err, part)
				}
			}
		})
	}
	if r, err := New(Config{DB: handle, Store: p, Lookup: p}); err != nil || r == nil {
		t.Fatalf("New with every part = %v, %v", r, err)
	}
}
