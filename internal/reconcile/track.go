package reconcile

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

type trackKey struct {
	kind    PeriodKind
	project ids.ProjectID
}

// TrackPeriods compares the open periods of the kinds that only the present
// state tells about (sandbox backend unreachable, platform unreadable,
// platform token invalid) with that state. It returns the periods to open
// (End nil) and the periods to close (End set; Kind, Scope and Start are
// those of the open period). An unchanged state returns nothing.
func TrackPeriods(s Snapshot) (opened, closed []Period) {
	now := s.Now
	open := map[trackKey]bool{}
	projects := map[ids.ProjectID]ExternalProjectFact{}
	for _, f := range s.External.Projects {
		if _, dup := projects[f.Project]; !dup {
			projects[f.Project] = f
		}
	}

	closeAt := func(p Period, end time.Time) {
		closed = append(closed, Period{Kind: p.Kind, Scope: p.Scope, Start: p.Start, End: &end})
	}
	for _, p := range s.Periods {
		if p.End != nil {
			continue
		}
		switch p.Kind {
		case PeriodSandboxBackendUnreachable:
			if p.Scope != (Object{}) {
				continue
			}
			if s.Sandboxes.BackendReachable {
				closeAt(p, now)
			} else {
				open[trackKey{kind: p.Kind}] = true
			}
		case PeriodPlatformUnreadable, PeriodPlatformTokenInvalid:
			if p.Scope.Kind != ObjectProject || p.Scope.ID != "" {
				continue
			}
			f, ok := projects[p.Scope.Project]
			switch {
			case !ok:
				closeAt(p, now)
			case f.LastRoundOK:
				end := now
				if f.LastSuccessAt != nil && f.LastSuccessAt.After(p.Start) {
					end = *f.LastSuccessAt
				}
				closeAt(p, end)
			case platformPeriodKind(f) != p.Kind:
				closeAt(p, now)
			default:
				open[trackKey{p.Kind, p.Scope.Project}] = true
			}
		}
	}

	if !s.Sandboxes.BackendReachable && !open[trackKey{kind: PeriodSandboxBackendUnreachable}] {
		opened = append(opened, Period{Kind: PeriodSandboxBackendUnreachable, Start: now})
	}
	done := map[ids.ProjectID]bool{}
	for _, f := range s.External.Projects {
		if done[f.Project] {
			continue
		}
		done[f.Project] = true
		if f.LastRoundOK {
			continue
		}
		kind := platformPeriodKind(f)
		if open[trackKey{kind, f.Project}] {
			continue
		}
		start := now
		if kind == PeriodPlatformUnreadable && f.LastSuccessAt != nil {
			start = *f.LastSuccessAt
		}
		opened = append(opened, Period{
			Kind:  kind,
			Scope: Object{Project: f.Project, Kind: ObjectProject},
			Start: start,
		})
	}
	return opened, closed
}

// platformPeriodKind is the kind of period a failed round belongs to.
func platformPeriodKind(f ExternalProjectFact) PeriodKind {
	if f.Failure == PlatformTokenInvalid {
		return PeriodPlatformTokenInvalid
	}
	return PeriodPlatformUnreadable
}
