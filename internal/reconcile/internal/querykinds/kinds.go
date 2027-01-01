package querykinds

import "github.com/wangzw/deepflow/internal/base/querykind"

// Kinds returns reconcile's query kinds sorted by name: one for each family
// of records in reconcile's four tables.
func Kinds() []querykind.Kind {
	return []querykind.Kind{anomalyKind{}, checkKind{}, excludedPeriodKind{}, waitingUnitKind{}}
}
