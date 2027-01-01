package querykinds

import (
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

// Kinds returns agent's query kinds sorted by name.
func Kinds() []querykind.Kind {
	kinds := []querykind.Kind{
		sessionKind{}, runKind{}, questionKind{}, messageKind{}, changeKind{},
	}
	slices.SortFunc(kinds, func(a, b querykind.Kind) int {
		return strings.Compare(a.Descriptor().Name, b.Descriptor().Name)
	})
	return kinds
}
