package reconcile

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

type trackKey struct {
	kind  PeriodKind
	scope Object
}

// TrackPeriods compares the open periods of the kinds that only the present
// state tells about (sandbox backend unreachable, platform unreadable,
// platform token invalid) with that state. It returns the periods to open
// (End nil) and the periods to close (End set; Kind, Scope and Start are
// those of the open period). An unchanged state returns nothing. A period
// opens no earlier than the latest End of the closed periods of its kind and
// scope in s.Periods, so that it does not take the start of one of them.
func TrackPeriods(s Snapshot) (opened, closed []Period) {
	now := s.Now
	open := map[trackKey]bool{}
	lastEnd := map[trackKey]time.Time{}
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
		k := trackKey{p.Kind, p.Scope}
		if p.End != nil {
			if e, ok := lastEnd[k]; !ok || p.End.After(e) {
				lastEnd[k] = *p.End
			}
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
				open[k] = true
			}
		case PeriodPlatformUnreadable, PeriodPlatformTokenInvalid:
			if p.Scope != projectScope(p.Scope.Project) {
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
				open[k] = true
			}
		}
	}

	openAt := func(k trackKey, start time.Time) {
		if e, ok := lastEnd[k]; ok && e.After(start) {
			start = e
		}
		opened = append(opened, Period{Kind: k.kind, Scope: k.scope, Start: start})
	}
	if k := (trackKey{kind: PeriodSandboxBackendUnreachable}); !s.Sandboxes.BackendReachable && !open[k] {
		openAt(k, now)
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
		k := trackKey{platformPeriodKind(f), projectScope(f.Project)}
		if open[k] {
			continue
		}
		start := now
		if k.kind == PeriodPlatformUnreadable && f.LastSuccessAt != nil {
			start = *f.LastSuccessAt
		}
		openAt(k, start)
	}
	return opened, closed
}

func projectScope(p ids.ProjectID) Object { return Object{Project: p, Kind: ObjectProject} }

// platformPeriodKind is the kind of period a failed round belongs to.
func platformPeriodKind(f ExternalProjectFact) PeriodKind {
	if f.Failure == PlatformTokenInvalid {
		return PeriodPlatformTokenInvalid
	}
	return PeriodPlatformUnreadable
}
