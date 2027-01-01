package reconciletest

import (
	"slices"
	"sort"
	"time"

	"github.com/wangzw/deepflow/internal/reconcile"
)

var _ reconcile.Elapsed = (*FakeElapsed)(nil)

// FakeElapsed implements reconcile.Elapsed over an explicit list of periods
// at the instant Now, by the rules the interface documents.
type FakeElapsed struct {
	Now     time.Time
	Periods []reconcile.Period
}

// NewFakeElapsed returns a FakeElapsed at now over periods.
func NewFakeElapsed(now time.Time, periods ...reconcile.Period) *FakeElapsed {
	return &FakeElapsed{Now: now, Periods: periods}
}

// Waited returns now minus start minus the overlap of [start, now] with the
// matching periods, overlapping periods counted once; never negative.
func (f *FakeElapsed) Waited(start time.Time, ex reconcile.Exclusion) time.Duration {
	if !start.Before(f.Now) {
		return 0
	}
	type span struct{ from, to time.Time }
	var spans []span
	for _, p := range f.Periods {
		if !matches(p, ex) {
			continue
		}
		from, to := p.Start, f.end(p)
		if from.Before(start) {
			from = start
		}
		if to.After(f.Now) {
			to = f.Now
		}
		if to.After(from) {
			spans = append(spans, span{from, to})
		}
	}
	sort.Slice(spans, func(i, j int) bool { return spans[i].from.Before(spans[j].from) })
	var overlap time.Duration
	var cur *span
	for i := range spans {
		s := spans[i]
		if cur == nil || s.from.After(cur.to) {
			if cur != nil {
				overlap += cur.to.Sub(cur.from)
			}
			cur = &s
			continue
		}
		if s.to.After(cur.to) {
			cur.to = s.to
		}
	}
	if cur != nil {
		overlap += cur.to.Sub(cur.from)
	}
	return max(f.Now.Sub(start)-overlap, 0)
}

// SilentSince returns last, or the end of the latest matching period that
// ended after last, or Now while a matching period is open.
func (f *FakeElapsed) SilentSince(last time.Time, ex reconcile.Exclusion) time.Time {
	since := last
	for _, p := range f.Periods {
		if !matches(p, ex) {
			continue
		}
		if end := f.end(p); end.After(since) {
			since = end
		}
	}
	return since
}

func (f *FakeElapsed) end(p reconcile.Period) time.Time {
	if p.End == nil {
		return f.Now
	}
	return *p.End
}

func matches(p reconcile.Period, ex reconcile.Exclusion) bool {
	if !slices.Contains(ex.Kinds, p.Kind) {
		return false
	}
	s := p.Scope
	switch {
	case s == (reconcile.Object{}):
		return true
	case s.Kind == reconcile.ObjectProject && s.ID == "":
		return s.Project == ex.Project
	case s.Kind == reconcile.ObjectProject:
		return s.Project == ex.Project && ex.Branch != "" && s.ID == ex.Branch
	case s.Kind == reconcile.ObjectItem:
		return s.Project == ex.Project && ex.Item != "" && s.ID == string(ex.Item)
	}
	return false
}
