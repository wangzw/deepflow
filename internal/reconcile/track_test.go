package reconcile_test

import (
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
)

var scopeQ = reconcile.Object{Project: "q", Kind: reconcile.ObjectProject}

func trackSnap(now int, backendOK bool, periods []reconcile.Period, projects ...reconcile.ExternalProjectFact) reconcile.Snapshot {
	s := reconcile.Snapshot{Now: atMin(now), Periods: periods}
	s.Sandboxes.BackendReachable = backendOK
	s.External.Projects = projects
	return s
}

func okRound(project string, successAt int) reconcile.ExternalProjectFact {
	return reconcile.ExternalProjectFact{Project: ids.ProjectID(project), LastSuccessAt: endAt(atMin(successAt)), LastRoundOK: true}
}

func failedRound(project string, successAt *time.Time, why reconcile.PlatformFailure) reconcile.ExternalProjectFact {
	return reconcile.ExternalProjectFact{Project: ids.ProjectID(project), LastSuccessAt: successAt, Failure: why}
}

func TestTrackCurrentOnlySources(t *testing.T) {
	// Sandbox backend: opens at now, stays while unreachable, closes at now.
	opened, closed := reconcile.TrackPeriods(trackSnap(50, false, nil))
	checkPeriods(t, opened, []reconcile.Period{{Kind: reconcile.PeriodSandboxBackendUnreachable, Start: atMin(50)}})
	checkPeriods(t, closed, nil)

	open := reconcile.Period{Kind: reconcile.PeriodSandboxBackendUnreachable, Start: atMin(50)}
	opened, closed = reconcile.TrackPeriods(trackSnap(60, false, []reconcile.Period{open}))
	checkPeriods(t, opened, nil)
	checkPeriods(t, closed, nil)
	opened, closed = reconcile.TrackPeriods(trackSnap(70, true, []reconcile.Period{open}))
	checkPeriods(t, opened, nil)
	checkPeriods(t, closed, []reconcile.Period{{Kind: reconcile.PeriodSandboxBackendUnreachable, Start: atMin(50), End: endAt(atMin(70))}})

	// Platform unreadable (also a rate limit) and token invalid.
	opened, closed = reconcile.TrackPeriods(trackSnap(80, true, nil,
		failedRound("p", endAt(atMin(40)), reconcile.PlatformRateLimit),
		failedRound("q", endAt(atMin(41)), reconcile.PlatformTokenInvalid),
		okRound("r", 79)))
	checkPeriods(t, opened, []reconcile.Period{
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeProject, Start: atMin(40)},
		{Kind: reconcile.PeriodPlatformTokenInvalid, Scope: scopeQ, Start: atMin(80)},
	})
	checkPeriods(t, closed, nil)

	// The failure reason changes: the period of the old reason closes at now.
	stored := []reconcile.Period{
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeProject, Start: atMin(40)},
		{Kind: reconcile.PeriodPlatformTokenInvalid, Scope: scopeQ, Start: atMin(80)},
	}
	opened, closed = reconcile.TrackPeriods(trackSnap(90, true, stored,
		failedRound("p", endAt(atMin(40)), reconcile.PlatformTokenInvalid),
		failedRound("q", endAt(atMin(41)), reconcile.PlatformUnreadable)))
	checkPeriods(t, opened, []reconcile.Period{
		{Kind: reconcile.PeriodPlatformTokenInvalid, Scope: scopeProject, Start: atMin(90)},
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeQ, Start: atMin(41)},
	})
	checkPeriods(t, closed, []reconcile.Period{
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeProject, Start: atMin(40), End: endAt(atMin(90))},
		{Kind: reconcile.PeriodPlatformTokenInvalid, Scope: scopeQ, Start: atMin(80), End: endAt(atMin(90))},
	})
}

func TestTrackPlatformStartsAtLastSuccess(t *testing.T) {
	opened, _ := reconcile.TrackPeriods(trackSnap(100, true, nil, failedRound("p", endAt(atMin(30)), reconcile.PlatformUnreadable)))
	checkPeriods(t, opened, []reconcile.Period{{Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeProject, Start: atMin(30)}})

	opened, _ = reconcile.TrackPeriods(trackSnap(100, true, nil, failedRound("p", nil, reconcile.PlatformUnreadable)))
	checkPeriods(t, opened, []reconcile.Period{{Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeProject, Start: atMin(100)}})

	open := []reconcile.Period{{Kind: reconcile.PeriodPlatformTokenInvalid, Scope: scopeProject, Start: atMin(30)}, {Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeQ, Start: atMin(30)}}
	// Closes at the success that ended it.
	opened, closed := reconcile.TrackPeriods(trackSnap(100, true, open, okRound("p", 95), okRound("q", 95)))
	checkPeriods(t, opened, nil)
	checkPeriods(t, closed, []reconcile.Period{
		{Kind: reconcile.PeriodPlatformTokenInvalid, Scope: scopeProject, Start: atMin(30), End: endAt(atMin(95))},
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeQ, Start: atMin(30), End: endAt(atMin(95))},
	})
	// A success not after the start, or missing, closes at now.
	bad := reconcile.ExternalProjectFact{Project: "q", LastRoundOK: true}
	_, closed = reconcile.TrackPeriods(trackSnap(100, true, open, okRound("p", 30), bad))
	checkPeriods(t, closed, []reconcile.Period{
		{Kind: reconcile.PeriodPlatformTokenInvalid, Scope: scopeProject, Start: atMin(30), End: endAt(atMin(100))},
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeQ, Start: atMin(30), End: endAt(atMin(100))},
	})
}

func TestTrackClosesVanishedProject(t *testing.T) {
	stored := []reconcile.Period{
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeQ, Start: atMin(10)},
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeProject, Start: atMin(10), End: endAt(atMin(20))},
	}
	opened, closed := reconcile.TrackPeriods(trackSnap(60, true, stored, okRound("p", 59)))
	checkPeriods(t, opened, nil)
	checkPeriods(t, closed, []reconcile.Period{{Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeQ, Start: atMin(10), End: endAt(atMin(60))}})
}

func TestTrackIsIdempotent(t *testing.T) {
	s := trackSnap(100, false, []reconcile.Period{
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeQ, Start: atMin(10)},
	}, failedRound("p", endAt(atMin(5)), reconcile.PlatformUnreadable), failedRound("q", endAt(atMin(5)), reconcile.PlatformRateLimit))
	o1, c1 := reconcile.TrackPeriods(s)
	o2, c2 := reconcile.TrackPeriods(s)
	checkPeriods(t, o2, o1)
	checkPeriods(t, c2, c1)

	// Applying the result gives a state that yields nothing further.
	next := s
	next.Periods = append([]reconcile.Period(nil), s.Periods...)
	next.Periods = append(next.Periods, o1...)
	o3, c3 := reconcile.TrackPeriods(next)
	checkPeriods(t, o3, nil)
	checkPeriods(t, c3, nil)
}
