package reconcile

import (
	"cmp"
	"slices"
	"time"
)

// Synthesize merges the findings of one check into one anomaly per cause key.
// Found anomalies with the same key become one: its affected objects are their
// union by object, the first occurrence of each kept, and its Since is the
// earliest. A candidate joins the anomaly of its key when that key is a shared
// marker carried by a found anomaly or by a stall record in stalls, the anomaly
// being created when only a stall record carries it; other candidates are
// dropped. Nothing else of a stall record is taken. For a key reported on
// read, Since is the earlier of its own and the earliest Since of the same key
// in previous. A zero Since, an unknown start, never counts as the earliest:
// an anomaly's Since is zero only when every Since it is taken from is zero.
// Every anomaly has source SourceReconcile,
// StopsDispatch false and Known nil; affected objects are sorted by project,
// kind and ID, and anomalies by Since, then key. Keys are taken as given, so
// the result holds valid keys when the inputs do. The inputs are not modified.
func Synthesize(found, candidates []Anomaly, stalls []StallFact, previous []Anomaly) []Anomaly {
	merged := map[CauseKey]*Anomaly{}
	join := func(a Anomaly) {
		m := merged[a.Key]
		if m == nil {
			m = &Anomaly{Key: a.Key, Source: SourceReconcile, Since: a.Since}
			merged[a.Key] = m
		}
		if synthEarlier(a.Since, m.Since) {
			m.Since = a.Since
		}
		for _, af := range a.Affected {
			if !slices.ContainsFunc(m.Affected, func(x Affected) bool { return x.Object == af.Object }) {
				m.Affected = append(m.Affected, af)
			}
		}
	}
	for _, a := range found {
		join(a)
	}
	stalled := map[CauseKey]bool{}
	for _, f := range stalls {
		stalled[f.Key] = true
	}
	for _, c := range candidates {
		if c.Key.IsShared() && (merged[c.Key] != nil || stalled[c.Key]) {
			join(c)
		}
	}

	first := map[CauseKey]time.Time{}
	for _, p := range previous {
		if p.Key.ReportedOnRead() && synthEarlier(p.Since, first[p.Key]) {
			first[p.Key] = p.Since
		}
	}
	var result []Anomaly
	for _, m := range merged {
		if t := first[m.Key]; synthEarlier(t, m.Since) {
			m.Since = t
		}
		slices.SortFunc(m.Affected, func(a, b Affected) int { return onReadCompareObject(a.Object, b.Object) })
		result = append(result, *m)
	}
	slices.SortFunc(result, func(a, b Anomaly) int {
		return cmp.Or(a.Since.Compare(b.Since), cmp.Compare(a.Key, b.Key))
	})
	return result
}

// synthEarlier reports whether t is to replace earliest as the earliest
// time: t is not zero, and earliest is zero or later than t.
func synthEarlier(t, earliest time.Time) bool {
	return !t.IsZero() && (earliest.IsZero() || t.Before(earliest))
}
