package stop

import (
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// WaitsOnOthers reports whether unit, handed to train, waits for other items
// (design-flow "现状的构成", row 在等别的条目). It is false for a unit without
// a train record.
func WaitsOnOthers(s *core.Snapshot, unit ids.ItemID) bool {
	u := s.Units[unit]
	if u == nil || u.Flow.Train == nil {
		return false
	}
	var planned time.Time
	for _, v := range u.Ledger.Versions {
		if v.RegisteredAt.After(planned) {
			planned = v.RegisteredAt
		}
	}
	for _, d := range u.Ledger.Dependencies {
		if d.Value == port.ConstraintValueMet {
			continue
		}
		switch d.Dependency.Blocks {
		case port.BlocksBoard:
			if !slices.Contains(u.Flow.Train.Dependencies, d.Dependency) {
				return true
			}
		case port.BlocksPlan:
			if d.RegisteredAt.After(planned) {
				return true
			}
		}
	}
	return slices.ContainsFunc(u.Ledger.Waits, func(w port.DependencyValue) bool {
		return w.Value != port.ConstraintValueMet
	})
}
