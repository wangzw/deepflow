package reads

import (
	"cmp"
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
	"github.com/wangzw/deepflow/internal/ledger/internal/cycle"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// CheckCycle returns what cycle.CheckProposal answers for p over the open
// items of the tenant and the existing items p names, its errors included. An
// item takes part while its current status has not ended; an error deriving
// that status is returned in place of the answer.
func (r *Reader) CheckCycle(ctx context.Context, tx *gorm.DB, p ledger.CycleProposal) (ledger.CycleResult, error) {
	var out ledger.CycleResult
	err := r.read(ctx, tx, func(tx *gorm.DB) error {
		b, err := r.store.Load(ctx, tx, model.Scope{Items: named(p), OpenGraph: true})
		if err != nil {
			return err
		}
		var statusErr error
		open := func(id ids.ItemID) bool {
			if _, held := b.Items[id]; !held {
				return false
			}
			s, sErr := derive.Status(b, id)
			if sErr != nil {
				statusErr = cmp.Or(statusErr, sErr)
				return false
			}
			return !s.Ended()
		}
		res, err := cycle.CheckProposal(b, open, p)
		if err = cmp.Or(err, statusErr); err != nil {
			return err
		}
		out = res
		return nil
	})
	if err != nil {
		return ledger.CycleResult{}, err
	}
	return out, nil
}

// named returns the existing items p names as parents, waiting items or
// counterparts, in ascending order, each once.
func named(p ledger.CycleProposal) []ids.ItemID {
	var list []ids.ItemID
	add := func(ref ledger.ItemRef) {
		if ref.ID != "" {
			list = append(list, ref.ID)
		}
	}
	for _, it := range p.Items {
		add(it.Parent)
	}
	for _, c := range p.Constraints {
		add(c.Waiting)
		add(c.Counterpart)
	}
	return unique(list)
}
