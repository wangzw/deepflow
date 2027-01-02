package querykinds

import (
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// The external tests, which need the migrated database, reach the kinds
// and the cursor through these.

func ProjectKind(s store.ReadRepository) querykind.Kind { return projectKind{s: s} }

func ViewKind(s store.ReadRepository, r train.Reader) querykind.Kind { return viewKind{s: s, r: r} }

var EncodeCursor = encodeCursor

func EntryKind(s store.ReadRepository) querykind.Kind { return entryKind{s: s} }

func ReportKind(s store.ReadRepository) querykind.Kind { return reportKind{s: s} }

func SegmentKind(s store.ReadRepository, r train.Reader) querykind.Kind {
	return segmentKind{s: s, r: r}
}

func ActionKind(s store.ReadRepository) querykind.Kind { return actionKind{s: s} }

func EventKind(s store.ReadRepository) querykind.Kind { return eventKind{s: s} }

func PeriodKind(s store.ReadRepository) querykind.Kind { return periodKind{s: s} }

func BaseCheckKind(s store.ReadRepository) querykind.Kind { return baseCheckKind{s: s} }
