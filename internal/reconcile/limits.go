package reconcile

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// minHistory is the number of past durations a multiple-form limit needs
// before it leaves its floor.
const minHistory = 5

func isFixed(s LimitSpec) bool {
	return s.Fixed > 0 && s.Multiple == 0 && s.Floor == 0
}

func isMultiple(s LimitSpec) bool {
	return s.Multiple > 0 && !math.IsInf(s.Multiple, 0) && !math.IsNaN(s.Multiple) &&
		s.Floor > 0 && s.Fixed == 0
}

// median returns the median of the positive durations of h, and how many
// there are. The median of an even count is the mean of the two middle values.
func median(h []time.Duration) (time.Duration, int) {
	pos := make([]time.Duration, 0, len(h))
	for _, d := range h {
		if d > 0 {
			pos = append(pos, d)
		}
	}
	slices.Sort(pos)
	n := len(pos)
	if n == 0 {
		return 0, 0
	}
	if n%2 == 1 {
		return pos[n/2], n
	}
	a, b := pos[n/2-1], pos[n/2]
	return a/2 + b/2 + (a%2+b%2)/2, n
}

// resolveSpec returns the duration of spec given the past durations of the
// same limit. A spec in neither form resolves to zero.
func resolveSpec(spec LimitSpec, history []time.Duration) time.Duration {
	switch {
	case isFixed(spec):
		return spec.Fixed
	case isMultiple(spec):
		m, n := median(history)
		if n < minHistory {
			return spec.Floor
		}
		v := float64(m) * spec.Multiple
		d := time.Duration(math.MaxInt64)
		if v < float64(math.MaxInt64) {
			d = time.Duration(v)
		}
		return max(d, spec.Floor)
	}
	return 0
}

// limitRef is one limit of a Limits: its name, its spec, the matching field
// of a ResolvedLimits, and whether it has a history and so may be written
// in multiple form.
type limitRef struct {
	name     string
	spec     *LimitSpec
	out      *time.Duration
	multiple bool
}

// valid reports whether the spec is in a form the limit allows.
func (r limitRef) valid() bool {
	return isFixed(*r.spec) || r.multiple && isMultiple(*r.spec)
}

// limitRefs returns the limits of l in a fixed order with the matching
// fields of r.
func limitRefs(l *Limits, r *ResolvedLimits) []limitRef {
	return []limitRef{
		{"SilentFor", &l.SilentFor, &r.SilentFor, false},
		{"StopGrace", &l.StopGrace, &r.StopGrace, false},
		{"SegmentBuild", &l.SegmentBuild, &r.SegmentBuild, true},
		{"SegmentCheck", &l.SegmentCheck, &r.SegmentCheck, true},
		{"ActionBlocked", &l.ActionBlocked, &r.ActionBlocked, false},
		{"Retrying", &l.Retrying, &r.Retrying, false},
		{"Mismatch", &l.Mismatch, &r.Mismatch, false},
		{"PlatformUnreadable", &l.PlatformUnreadable, &r.PlatformUnreadable, false},
	}
}

// ValidateLimits reports every limit of l whose spec is in neither form, and
// every limit other than SegmentBuild and SegmentCheck whose spec is in
// multiple form, naming the limit.
func ValidateLimits(l Limits) error {
	var errs []error
	for _, ref := range limitRefs(&l, &ResolvedLimits{}) {
		switch {
		case ref.valid():
		case isMultiple(*ref.spec):
			errs = append(errs, fmt.Errorf("limit %s: %+v is a multiple of the usual duration, which only the build and check limits may be",
				ref.name, *ref.spec))
		default:
			errs = append(errs, fmt.Errorf("limit %s: %+v is neither a fixed duration nor a multiple with a floor",
				ref.name, *ref.spec))
		}
	}
	return errors.Join(errs...)
}

// resolveFor resolves the limits of one project: a spec in a form its limit
// does not allow is replaced by the default's spec for the same limit.
func resolveFor(own, def Limits, h ProjectHistory) Limits {
	out := own
	defRefs := limitRefs(&def, &ResolvedLimits{})
	for i, ref := range limitRefs(&out, &out.Resolved) {
		if !ref.valid() {
			*ref.spec = *defRefs[i].spec
		}
		var hist []time.Duration
		switch ref.name {
		case "SegmentBuild":
			hist = h.Build
		case "SegmentCheck":
			hist = h.Check
		}
		*ref.out = resolveSpec(*ref.spec, hist)
	}
	return out
}

// ResolveLimits returns the limits of s with Resolved filled: for the service
// default, for every project with limits of its own and for every project
// in s.Train.History.
func ResolveLimits(s Snapshot) LimitSet {
	hist := map[ids.ProjectID]ProjectHistory{}
	for _, h := range s.Train.History {
		acc := hist[h.Project]
		acc.Build = append(acc.Build, h.Build...)
		acc.Check = append(acc.Check, h.Check...)
		hist[h.Project] = acc
	}

	def := s.Limits.Default
	out := LimitSet{
		Default:  def,
		Projects: make(map[ids.ProjectID]Limits, len(s.Limits.Projects)+len(hist)),
	}
	for _, ref := range limitRefs(&out.Default, &out.Default.Resolved) {
		*ref.out = resolveSpec(*ref.spec, nil)
	}
	for p, own := range s.Limits.Projects {
		out.Projects[p] = resolveFor(own, def, hist[p])
	}
	for p, h := range hist {
		if _, ok := out.Projects[p]; !ok {
			out.Projects[p] = resolveFor(def, def, h)
		}
	}
	return out
}
