package querykinds_test

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow/internal/querykinds"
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

// kindNamed returns the kind of Kinds() with the name.
func kindNamed(t *testing.T, name string) querykind.Kind {
	t.Helper()
	for _, k := range querykinds.Kinds() {
		if k.Descriptor().Name == name {
			return k
		}
	}
	t.Fatalf("Kinds() has no kind %q", name)
	return nil
}

// wantIDs checks that k lists, for filter in the tenant of ctx, the identifiers
// want in order, with Total counting them.
func wantIDs(t *testing.T, f *fixture, ctx context.Context, k querykind.Kind, filter map[string]any, want ...string) {
	t.Helper()
	if want == nil {
		want = []string{}
	}
	got, _ := pages(t, f, ctx, k, filter, 10, len(want))
	if !slices.Equal(got, want) {
		t.Errorf("%s with filter %v: got %v, want %v", k.Descriptor().Name, filter, got, want)
	}
}

// wantNotFound checks that k has no record under the identifiers.
func wantNotFound(t *testing.T, f *fixture, ctx context.Context, k querykind.Kind, idents ...string) {
	t.Helper()
	for _, id := range idents {
		if _, err := f.get(t, ctx, k, id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("%s Get %q: got %v, want ErrNotFound", k.Descriptor().Name, id, err)
		}
	}
}

// wantRecord checks that k's record under id is want, and that it holds
// exactly the fields k declares.
func wantRecord(t *testing.T, f *fixture, ctx context.Context, k querykind.Kind, id string, want querykind.Record) {
	t.Helper()
	got, err := f.get(t, ctx, k, id)
	if err != nil {
		t.Errorf("%s Get %q: %v", k.Descriptor().Name, id, err)
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s Get %q: got %#v, want %#v", k.Descriptor().Name, id, got, want)
	}
	var fields []string
	for _, fd := range k.Descriptor().Fields {
		fields = append(fields, fd.Name)
	}
	if keys := slices.Sorted(maps.Keys(got)); !slices.Equal(keys, slices.Sorted(slices.Values(fields))) {
		t.Errorf("%s record keys %v, declared fields %v", k.Descriptor().Name, keys, fields)
	}
}

// wantSummary checks the first summary k lists for filter.
func wantSummary(t *testing.T, f *fixture, ctx context.Context, k querykind.Kind, filter map[string]any, want querykind.Summary) {
	t.Helper()
	page, err := f.list(t, ctx, k, querykind.ListRequest{Filter: filter, Limit: 1})
	if err != nil || len(page.Items) != 1 || page.Items[0] != want {
		t.Errorf("%s summary for %v: got %+v, %v; want %+v", k.Descriptor().Name, filter, page.Items, err, want)
	}
}
