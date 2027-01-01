package endtoend

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
	"github.com/wangzw/deepflow/internal/ledger/internal/cycle"
	"github.com/wangzw/deepflow/internal/ledger/internal/pipeline"
	"github.com/wangzw/deepflow/internal/ledger/model"
	"github.com/wangzw/deepflow/internal/ledger/ops/items"
	"github.com/wangzw/deepflow/internal/ledger/ops/records"
)

const (
	projectP ids.ProjectID = "project-p"
	projectQ ids.ProjectID = "project-q"
)

// derivation is the pipeline's Derivation over derive's functions.
type derivation struct{}

var _ pipeline.Derivation = derivation{}

func (derivation) Apply(before *model.Book, w model.Writes) (*model.Book, error) {
	return derive.Apply(before, w)
}

func (derivation) Compare(before, after *model.Book, w model.Writes) ([]ledger.Change, error) {
	return derive.Compare(before, after, w)
}

func (derivation) ChangedItems(b *model.Book, w model.Writes) ([]ids.ItemID, error) {
	return derive.ChangedItems(b, w)
}

// rules is the Derivation and the Cycles of the items and records write rules,
// over derive's functions and cycle.Check.
type rules struct{}

var (
	_ items.Derivation   = rules{}
	_ items.Cycles       = rules{}
	_ records.Derivation = rules{}
	_ records.Cycles     = rules{}
)

func (rules) Ended(b *model.Book, item ids.ItemID) (bool, error) {
	s, err := derive.Status(b, item)
	if err != nil {
		return false, err
	}
	return s.Ended(), nil
}

func (rules) StatusEvent(b *model.Book, item ids.ItemID) (ledger.EventRecord, bool, error) {
	return derive.StatusEvent(b, item)
}

func (rules) PlanVersionState(b *model.Book, item ids.ItemID, version int) (ledger.PlanVersionState, bool, error) {
	plans, err := derive.Plans(b, item)
	if err != nil {
		return "", false, err
	}
	for _, v := range plans.Versions {
		if v.Version == version {
			return v.State, true, nil
		}
	}
	return "", false, nil
}

// CheckCycle treats an item as open when b holds it and its status is not an
// ended one. The first error of derive.Status is returned after the check.
func (rules) CheckCycle(b *model.Book, newItems []ledger.ItemRecord, added, removed []ledger.ConstraintKey) error {
	var statusErr error
	open := func(id ids.ItemID) bool {
		if b == nil {
			return false
		}
		if _, ok := b.Items[id]; !ok {
			return false
		}
		s, err := derive.Status(b, id)
		if err != nil {
			if statusErr == nil {
				statusErr = err
			}
			return false
		}
		return !s.Ended()
	}
	err := cycle.Check(b, open, cycle.Addition{Items: newItems, Constraints: added, Removed: removed})
	if statusErr != nil {
		return statusErr
	}
	return err
}

// projects registers projectP and projectQ in every tenant.
type projects struct{}

var _ model.Projects = projects{}

func (projects) Registered(_ context.Context, _ *gorm.DB, project ids.ProjectID) (bool, error) {
	return project == projectP || project == projectQ, nil
}
