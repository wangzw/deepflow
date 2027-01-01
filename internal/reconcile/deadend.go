package reconcile

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// DeadEndAnomalies returns one item-unexplained anomaly for each unit whose
// walk in dead stops at a session, at a merge segment or in a cycle with no
// item on it; a dead end at an item or a train entry gives nothing. A unit
// that OnReadExcluded leaves out is not reported; one that Managed reports
// is. Each anomaly is shaped like those
// of JudgeOnRead: source SourceReconcile, Since s.Now and one affected
// object, the unit, with what DirectWaits gives it and the Since of its
// open-item fact, zero when s has none. The result is sorted by key, then by
// object. The error joins one error per unit whose id cannot be keyed, each
// matching ErrInvalidCauseKey; the result is then nil.
func DeadEndAnomalies(s Snapshot, dead []DeadEnd) ([]Anomaly, error) {
	waits := DirectWaits(s)
	var found []Anomaly
	var errs []error
	done := map[Object]bool{}
	for _, d := range dead {
		if done[d.Unit] || !deadEndReported(d) || OnReadExcluded(s, d.Unit) {
			continue
		}
		done[d.Unit] = true
		key, err := ItemUnexplainedKey(ids.ItemID(d.Unit.ID))
		if err != nil {
			errs = append(errs, fmt.Errorf("waiting unit %q: %w", d.Unit.ID, err))
			continue
		}
		a := Affected{Object: d.Unit, Waiting: waits.Of(d.Unit), Since: deadEndOpenSince(s, d.Unit)}
		found = append(found, Anomaly{Key: key, Source: SourceReconcile, Affected: []Affected{a}, Since: s.Now})
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	slices.SortFunc(found, func(a, b Anomaly) int {
		return cmp.Or(cmp.Compare(a.Key, b.Key), onReadCompareObject(a.Affected[0].Object, b.Affected[0].Object))
	})
	return found, nil
}

func deadEndReported(d DeadEnd) bool {
	return d.Reason == DeadEndObjectCycle || d.Node.Kind == ObjectSession || d.Node.Kind == ObjectMergeSegment
}

func deadEndOpenSince(s Snapshot, unit Object) time.Time {
	for _, it := range s.Ledger.Open {
		if it.Object == unit {
			return it.Since
		}
	}
	return time.Time{}
}
