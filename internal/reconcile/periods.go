package reconcile

import (
	"slices"
	"time"
)

// NewElapsed returns the Elapsed of periods at the instant now, by the rules
// of the Elapsed, Period and Exclusion doc comments. It reads periods only
// while it runs and keeps no reference to the slice.
//
// Inputs that are invalid or come from a clock problem are not corrected but
// handled as the contract's fake does: a closed period that ends after now
// makes SilentSince return that end, later than now; a period whose end is
// before its start is not subtracted by Waited, though its end still counts
// for SilentSince; a period of kind PeriodKindUnknown matches an Exclusion
// whose Kinds contains PeriodKindUnknown.
func NewElapsed(now time.Time, periods []Period) Elapsed {
	e := &elapsed{now: now, groups: make(map[periodKey]*periodGroup)}
	for _, p := range periods {
		end := now
		if p.End != nil {
			end = *p.End
		}
		key := periodKey{kind: p.Kind, scope: p.Scope}
		g, ok := e.groups[key]
		if !ok {
			g = &periodGroup{lastEnd: end}
			e.groups[key] = g
		} else if end.After(g.lastEnd) {
			g.lastEnd = end
		}
		to := end
		if to.After(now) {
			to = now
		}
		if to.After(p.Start) {
			g.spans = append(g.spans, span{from: p.Start, to: to})
		}
	}
	for _, g := range e.groups {
		slices.SortFunc(g.spans, func(a, b span) int { return a.from.Compare(b.from) })
	}
	return e
}

// elapsed groups the periods by kind and scope, because an Exclusion matches
// whole groups: per kind, the service scope and the scopes of its project,
// branch and item. A group keeps the latest end of its periods for
// SilentSince, and for Waited only the non-empty parts before now, sorted by
// start. Waited merges the sorted spans of the matching groups by always
// taking the earliest remaining start, so a call costs the matching periods
// times the number of matching groups, at most four per kind.
type elapsed struct {
	now    time.Time
	groups map[periodKey]*periodGroup
}

type periodKey struct {
	kind  PeriodKind
	scope Object
}

type periodGroup struct {
	spans   []span
	lastEnd time.Time
}

type span struct{ from, to time.Time }

var _ Elapsed = (*elapsed)(nil)

func (e *elapsed) Waited(start time.Time, ex Exclusion) time.Duration {
	if !start.Before(e.now) {
		return 0
	}
	groups := e.matching(ex)
	next := make([]int, len(groups))
	var covered time.Duration
	var cur span
	merging := false
	for {
		best := -1
		for i, g := range groups {
			if next[i] < len(g.spans) && (best < 0 || g.spans[next[i]].from.Before(groups[best].spans[next[best]].from)) {
				best = i
			}
		}
		if best < 0 {
			break
		}
		s := groups[best].spans[next[best]]
		next[best]++
		if !s.to.After(start) {
			continue
		}
		if s.from.Before(start) {
			s.from = start
		}
		if merging && !s.from.After(cur.to) {
			if s.to.After(cur.to) {
				cur.to = s.to
			}
			continue
		}
		if merging {
			covered += cur.to.Sub(cur.from)
		}
		cur, merging = s, true
	}
	if merging {
		covered += cur.to.Sub(cur.from)
	}
	return max(e.now.Sub(start)-covered, 0)
}

func (e *elapsed) SilentSince(last time.Time, ex Exclusion) time.Time {
	since := last
	for _, g := range e.matching(ex) {
		if g.lastEnd.After(since) {
			since = g.lastEnd
		}
	}
	return since
}

func (e *elapsed) matching(ex Exclusion) []*periodGroup {
	scopes := []Object{{}, {Project: ex.Project, Kind: ObjectProject}}
	if ex.Branch != "" {
		scopes = append(scopes, Object{Project: ex.Project, Kind: ObjectProject, ID: ex.Branch})
	}
	if ex.Item != "" {
		scopes = append(scopes, Object{Project: ex.Project, Kind: ObjectItem, ID: string(ex.Item)})
	}
	var groups []*periodGroup
	for i, k := range ex.Kinds {
		if slices.Contains(ex.Kinds[:i], k) {
			continue
		}
		for _, s := range scopes {
			if g, ok := e.groups[periodKey{kind: k, scope: s}]; ok {
				groups = append(groups, g)
			}
		}
	}
	return groups
}
