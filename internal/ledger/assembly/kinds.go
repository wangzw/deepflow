package assembly

import (
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger/internal/querykinds"
)

var _ querykind.Source = (*Instance)(nil)

// Kinds returns the ledger's query kinds, each reading through the instance.
func (i *Instance) Kinds() []querykind.Kind { return querykinds.Kinds(i) }
