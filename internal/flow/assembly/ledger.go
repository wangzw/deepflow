package assembly

import (
	"gorm.io/gorm"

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
// outside any transaction, used only by Units and Tasks: given a nil tx, each
// opens one read-only transaction on it for all the ledger reads of the call.
// Every other method passes its tx to the ledger as given, nil included.
func NewLedger(db *gorm.DB, l ledger.Ledger) port.Ledger {
	return &ledgerAdapter{db: db, ledger: l}
}

var (
	_ port.LedgerReader = (*ledgerAdapter)(nil)
	_ port.Ledger       = (*ledgerAdapter)(nil)
)
