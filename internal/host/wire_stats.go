package host

import (
	"github.com/vislake/speed/pkg/core"

	"github.com/wangzw/deepflow/internal/stats"
	statsassembly "github.com/wangzw/deepflow/internal/stats/assembly"
)

// wireStats returns the stats module, which has no setting, endpoint or glue.
func wireStats(wireInput) ([]core.Module, error) {
	return []core.Module{statsassembly.Module(stats.Options{})}, nil
}
