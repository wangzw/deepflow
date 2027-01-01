package reconcile

import (
	"errors"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// timedJudgePlatform judges the row 读不到平台 of design-reconcile "停滞的清单"
// for each project whose last round of observation failed, except for an
// invalid token, which is the cause platform-token. Only the first fact of a
// project counts. It produces Found only: the keys are shared markers, but a
// project is never a candidate under them.
func timedJudgePlatform(s Snapshot, el Elapsed) (TimedResult, error) {
	var res TimedResult
	var errs []error

	done := make(map[ids.ProjectID]bool, len(s.External.Projects))
	for _, f := range s.External.Projects {
		if done[f.Project] {
			continue
		}
		done[f.Project] = true
		if f.LastRoundOK || f.Failure == PlatformTokenInvalid {
			continue
		}
		if !f.Failure.Valid() {
			errs = append(errs, invalidKey("external project %q has an unknown failure %d", f.Project, int(f.Failure)))
			continue
		}
		if f.LastSuccessAt != nil && f.LastSuccessAt.IsZero() {
			errs = append(errs, invalidKey("external project %q has a zero LastSuccessAt", f.Project))
			continue
		}
		start, ok := timedPlatformStart(s.Periods, f)
		if !ok {
			continue
		}
		limit, err := timedLimit(s.Limits, f.Project, timedLimitPlatformUnreadable)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		key := CausePlatformUnreadable
		if f.Failure == PlatformRateLimit {
			key = CausePlatformRateLimit
		}
		ex := timedExclusion(f.Project, "", "", PeriodPlatformTokenInvalid)
		if el.Waited(start, ex) > limit {
			res.Found = append(res.Found, timedAnomaly(key, Affected{Object: projectScope(f.Project), Since: start}))
		}
	}

	if len(errs) > 0 {
		return TimedResult{}, errors.Join(errs...)
	}
	return res, nil
}

// timedPlatformStart returns when the platform of the project of f became
// unreadable: its last successful observation, or, for a project never
// observed successfully, the earliest start of its open platform-unreadable
// periods. ok is false when there is neither; the project is then not judged
// in this check.
func timedPlatformStart(periods []Period, f ExternalProjectFact) (start time.Time, ok bool) {
	if f.LastSuccessAt != nil {
		return *f.LastSuccessAt, true
	}
	scope := projectScope(f.Project)
	for _, p := range periods {
		if p.Kind != PeriodPlatformUnreadable || p.End != nil || p.Scope != scope {
			continue
		}
		if !ok || p.Start.Before(start) {
			start, ok = p.Start, true
		}
	}
	return start, ok
}
