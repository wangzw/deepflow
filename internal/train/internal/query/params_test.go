package query

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/train"
)

// TestNewRequiresStore checks that New refuses a Config without a store and
// names the field.
func TestNewRequiresStore(t *testing.T) {
	if q, err := New(Config{}); err == nil || q != nil || !errors.Is(err, errNilStore) {
		t.Errorf("New(Config{}) = %v, %v; want nil and an error naming Config.Store", q, err)
	}
}

// TestParamsDefaultsAndStored checks that Params gives the defaults for a
// project the store has not seen and the stored params afterwards, in the
// tenant that stored them only.
func TestParamsDefaultsAndStored(t *testing.T) {
	f := newFixture(t)
	check := func(what string, ctx context.Context, want train.Params) {
		t.Helper()
		got, err := f.queries.Params(ctx, nil, projA)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: Params = %+v, %v; want %+v", what, got, err, want)
		}
	}
	check("unseen project", f.first, train.DefaultParams())

	stored := train.DefaultParams()
	stored.MaxSegments, stored.FailureDeadline = 3, time.Hour
	err := f.store.Transact(f.first, func(ctx context.Context, tx *gorm.DB) error {
		return f.store.PutParams(ctx, tx, projA, stored)
	})
	if err != nil {
		t.Fatalf("PutParams: %v", err)
	}
	check("stored params", f.first, stored)
	check("other tenant", f.second, train.DefaultParams())
}
