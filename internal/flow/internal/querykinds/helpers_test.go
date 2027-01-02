package querykinds_test

import (
	"context"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storetest"
)

const (
	tenantA tenant.ID = "tenant-a"
	tenantB tenant.ID = "tenant-b"
)

var t0 = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

// fixture is flow's store on a fresh database and a context per tenant.
type fixture struct {
	db         *gorm.DB
	store      *store.Store
	ctxA, ctxB context.Context
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	db := storetest.Open(t)
	s, err := store.New(store.Config{DB: db, Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	return &fixture{
		db:    db,
		store: s,
		ctxA:  tenanttest.Enter(t, t.Context(), tenantA),
		ctxB:  tenanttest.Enter(t, t.Context(), tenantB),
	}
}

// write runs fn in a transaction of the store in the tenant of ctx.
func (f *fixture) write(t *testing.T, ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) {
	t.Helper()
	if err := f.store.Transact(ctx, fn); err != nil {
		t.Fatalf("write: %v", err)
	}
}

// list returns the page k lists for req, in a read-only transaction whose
// statements carry ctx.
func (f *fixture) list(t *testing.T, ctx context.Context, k querykind.Kind, req querykind.ListRequest) (querykind.Page, error) {
	t.Helper()
	var page querykind.Page
	var listErr error
	err := dbtx.ReadOnly(ctx, f.db, nil, func(tx *gorm.DB) error {
		page, listErr = k.List(ctx, tx, req)
		return nil
	})
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return page, listErr
}

// get returns the record k reads under id, in a read-only transaction whose
// statements carry ctx.
func (f *fixture) get(t *testing.T, ctx context.Context, k querykind.Kind, id string) (querykind.Record, error) {
	t.Helper()
	var rec querykind.Record
	var getErr error
	err := dbtx.ReadOnly(ctx, f.db, nil, func(tx *gorm.DB) error {
		rec, getErr = k.Get(ctx, tx, id)
		return nil
	})
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return rec, getErr
}

// summaryIDs returns the identifiers of the summaries of p.
func summaryIDs(p querykind.Page) []string {
	out := make([]string, len(p.Items))
	for i, s := range p.Items {
		out[i] = s.ID
	}
	return out
}
