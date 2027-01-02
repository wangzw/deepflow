package assembly

import (
	"context"
	"errors"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/ledger"
)

// ledgerAdapter is flow's ledger port over the ledger module. It converts
// each call and its answer and decides nothing.
type ledgerAdapter struct {
	db     *gorm.DB
	ledger ledger.Ledger
}

// NewLedger returns flow's ledger port over l. db is the service's handle
// outside any transaction, used only to open a read-only transaction when a
// read made of several ledger reads is given a nil tx.
func NewLedger(db *gorm.DB, l ledger.Ledger) port.Ledger {
	return &ledgerAdapter{db: db, ledger: l}
}

// errNotConverted is returned by a port method the adapter does not convert.
var errNotConverted = errors.New("assembly: the ledger adapter does not convert this method")

func (a *ledgerAdapter) Units(context.Context, *gorm.DB, []ids.ItemID) ([]port.UnitValues, error) {
	return nil, errNotConverted
}

func (a *ledgerAdapter) Tasks(context.Context, *gorm.DB, []ids.ItemID) ([]port.TaskValues, error) {
	return nil, errNotConverted
}

func (a *ledgerAdapter) Write(context.Context, *gorm.DB, port.LedgerWrite) (port.WriteResult, error) {
	return port.WriteResult{}, errNotConverted
}
