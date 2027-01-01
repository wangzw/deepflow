package records

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec/internal/cred"
	"github.com/wangzw/deepflow/internal/exec/internal/store"
)

// Delivery is cred.Records over exec's store. Safe for concurrent use.
type Delivery struct{ h *gorm.DB }

var _ cred.Records = (*Delivery)(nil)

// NewDelivery returns the delivery records on the database handle h.
func NewDelivery(h *gorm.DB) *Delivery { return &Delivery{h: h} }

// Plan is the Plan field of store.GetSandbox.
func (d *Delivery) Plan(ctx context.Context, sandbox ids.SandboxID) ([]byte, error) {
	return read(ctx, d.h, func(tx *gorm.DB) ([]byte, error) {
		s, err := store.GetSandbox(ctx, tx, sandbox)
		return s.Plan, err
	})
}

// SetPlan is store.SetPlan; for a destroyed sandbox it returns the store's
// *store.StateError.
func (d *Delivery) SetPlan(ctx context.Context, sandbox ids.SandboxID, plan []byte) error {
	_, err := write(ctx, d.h, func(ctx context.Context, tx *gorm.DB) (struct{}, error) {
		return struct{}{}, store.SetPlan(ctx, tx, sandbox, plan)
	})
	return err
}

// InsertFetch is store.InsertFetch.
func (d *Delivery) InsertFetch(ctx context.Context, f cred.Fetch) error {
	_, err := write(ctx, d.h, func(ctx context.Context, tx *gorm.DB) (store.Fetch, error) {
		return store.InsertFetch(ctx, tx, store.Fetch{
			Command: f.Command,
			Origin:  f.Origin,
			At:      f.At,
			Names:   f.Names,
			OK:      f.OK,
			Missing: f.Missing,
		})
	})
	return err
}
