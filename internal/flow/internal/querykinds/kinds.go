package querykinds

import (
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

// Kinds returns flow's query kinds sorted by name, one value per kind.
func Kinds() []querykind.Kind {
	kinds := []querykind.Kind{
		requirementKind(), grantKind(), instructionKind(), reportKind(),
		policyKind(), pauseKind(), dispatchStopKind(),
		positionKind(), inputKind(), stallKind(), controlKind(), actionKind(), timerKind(),
		queueItemKind(), deliveryKind(), planBatchKind(), dispatchEntryKind(), dispatcherRunKind(), branchFaultKind(),
		trainUnitKind(), worktreeKind(), unitRecordKind(), taskRecordKind(), runRecordKind(),
	}
	slices.SortFunc(kinds, func(a, b querykind.Kind) int {
		return strings.Compare(a.Descriptor().Name, b.Descriptor().Name)
	})
	return kinds
}
