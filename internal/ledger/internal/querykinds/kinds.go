package querykinds

import (
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
)

// Kinds returns the query kinds of the ledger, sorted by name, each reading
// through r.
func Kinds(r ledger.Reader) []querykind.Kind {
	kinds := []querykind.Kind{
		itemKind{r},
		eventKind{r},
		planVersionKind{r},
		submissionKind{r},
		constraintKind{r},
		holdKind{r},
		decisionKind{r},
		pendingKind{r},
		changeKind{r},
	}
	slices.SortFunc(kinds, func(a, b querykind.Kind) int {
		return strings.Compare(a.Descriptor().Name, b.Descriptor().Name)
	})
	return kinds
}
