package host

import (
	"github.com/vislake/speed/pkg/core"

	ledgerassembly "github.com/wangzw/deepflow/internal/ledger/assembly"
)

// wireLedger returns the ledger module, which has no setting and no glue.
func wireLedger(wireInput) ([]core.Module, error) {
	return []core.Module{ledgerassembly.Module()}, nil
}
