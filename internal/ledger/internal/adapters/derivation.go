package adapters

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
	"github.com/wangzw/deepflow/internal/ledger/internal/pipeline"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Derivation is the pipeline's Derivation over package derive.
type Derivation struct{}

var _ pipeline.Derivation = Derivation{}

// Apply returns what derive.Apply gives.
func (Derivation) Apply(before *model.Book, w model.Writes) (*model.Book, error) {
	return derive.Apply(before, w)
}

// Compare returns what derive.Compare gives.
func (Derivation) Compare(before, after *model.Book, w model.Writes) ([]ledger.Change, error) {
	return derive.Compare(before, after, w)
}

// ChangedItems returns what derive.ChangedItems gives.
func (Derivation) ChangedItems(b *model.Book, w model.Writes) ([]ids.ItemID, error) {
	return derive.ChangedItems(b, w)
}
