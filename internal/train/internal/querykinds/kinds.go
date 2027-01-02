package querykinds

import (
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// Kinds returns train's query kinds sorted by name: one for each family of
// records in train's tables, and the view of the train. They read through s
// and r, both required.
func Kinds(s store.ReadRepository, r train.Reader) []querykind.Kind {
	kinds := []querykind.Kind{
		actionKind{s},
		baseCheckKind{s},
		entryKind{s},
		eventKind{s},
		periodKind{s},
		projectKind{s},
		reportKind{s},
		segmentKind{s, r},
		viewKind{s, r},
	}
	slices.SortFunc(kinds, func(a, b querykind.Kind) int {
		return strings.Compare(a.Descriptor().Name, b.Descriptor().Name)
	})
	return kinds
}
