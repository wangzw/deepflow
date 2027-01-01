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

func validSpec(s LimitSpec) bool { return isFixed(s) || isMultiple(s) }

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

// limitRefs returns the specs of l in a fixed order, with their names, and
// the matching fields of r.
func limitRefs(l *Limits, r *ResolvedLimits) []struct {
	name string
	spec *LimitSpec
	out  *time.Duration
} {
	return []struct {
		name string
		spec *LimitSpec
		out  *time.Duration
	}{
		{"SilentFor", &l.SilentFor, &r.SilentFor},
		{"StopGrace", &l.StopGrace, &r.StopGrace},
		{"SegmentBuild", &l.SegmentBuild, &r.SegmentBuild},
		{"SegmentCheck", &l.SegmentCheck, &r.SegmentCheck},
		{"ActionBlocked", &l.ActionBlocked, &r.ActionBlocked},
		{"Retrying", &l.Retrying, &r.Retrying},
		{"Mismatch", &l.Mismatch, &r.Mismatch},
		{"PlatformUnreadable", &l.PlatformUnreadable, &r.PlatformUnreadable},
	}
}

// ValidateLimits reports every limit of l whose spec is in neither form.
func ValidateLimits(l Limits) error {
	var errs []error
	for _, ref := range limitRefs(&l, &ResolvedLimits{}) {
		if !validSpec(*ref.spec) {
			errs = append(errs, fmt.Errorf("limit %s: %+v is neither a fixed duration nor a multiple with a floor",
				ref.name, *ref.spec))
		}
	}
	return errors.Join(errs...)
}

type projectHistory struct {
	build, check []time.Duration
}

// resolveFor resolves the limits of one project: a spec in neither form is
// replaced by the default's spec for the same limit.
func resolveFor(own, def Limits, h projectHistory) Limits {
	out := own
	defRefs := limitRefs(&def, &ResolvedLimits{})
	for i, ref := range limitRefs(&out, &out.Resolved) {
		if !validSpec(*ref.spec) {
			*ref.spec = *defRefs[i].spec
		}
		var hist []time.Duration
		switch ref.name {
		case "SegmentBuild":
			hist = h.build
		case "SegmentCheck":
			hist = h.check
		}
		*ref.out = resolveSpec(*ref.spec, hist)
	}
	return out
}

// ResolveLimits returns the limits of s with Resolved filled: for the service
// default, for every project with limits of its own and for every project
// with segments in s.Train.Segments.
func ResolveLimits(s Snapshot) LimitSet {
	hist := map[ids.ProjectID]*projectHistory{}
	for _, seg := range s.Train.Segments {
		h := hist[seg.Object.Project]
		if h == nil {
			h = &projectHistory{}
			hist[seg.Object.Project] = h
		}
		h.build = append(h.build, seg.BuildDurations...)
		h.check = append(h.check, seg.CheckDurations...)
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
		var h projectHistory
		if ph := hist[p]; ph != nil {
			h = *ph
		}
		out.Projects[p] = resolveFor(own, def, h)
	}
	for p, ph := range hist {
		if _, ok := out.Projects[p]; !ok {
			out.Projects[p] = resolveFor(def, def, *ph)
		}
	}
	return out
}
