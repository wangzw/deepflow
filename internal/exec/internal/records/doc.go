// Package records implements the record ports of exec's command service,
// sandbox lifecycle, credential delivery and startup check over exec's store.
//
// Every method runs in one transaction of its own on the handle the adapter
// was built with, committed or rolled back before it returns, so no
// transaction spans a call to the sandbox or credential module. The tenant
// comes from ctx; a context without one fails with an error matching
// tenant.ErrNoTenantInContext. exec's sentinels pass through; the store's
// *store.StateError becomes the consumer's own *StateError where the consumer
// declares one, startup.ErrNotQueued in the startup check's EndQueued, and
// passes through otherwise.
package records

import (
	"context"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
)

// read runs fn in a read-only transaction of its own on h and returns its
// result.
func read[T any](ctx context.Context, h *gorm.DB, fn func(tx *gorm.DB) (T, error)) (T, error) {
	var out T
	err := dbtx.ReadOnly(ctx, h, nil, func(tx *gorm.DB) error {
		var err error
		out, err = fn(tx)
		return err
	})
	return out, err
}

// write runs fn in a write transaction of its own on h and returns its
// result.
func write[T any](ctx context.Context, h *gorm.DB, fn func(ctx context.Context, tx *gorm.DB) (T, error)) (T, error) {
	var out T
	err := db.Transact(ctx, h, func(ctx context.Context, tx *gorm.DB) error {
		var err error
		out, err = fn(ctx, tx)
		return err
	})
	return out, err
}
