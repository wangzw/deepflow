package reconcile_test

import (
	"slices"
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

// periodStore keeps tracked periods as reconcile's store does: a period is
// keyed by kind, scope and start; an opened period is inserted under a new
// key and a closed one sets the end of the open period under its key.
type periodStore struct {
	t       *testing.T
	periods []reconcile.Period
}

func (st *periodStore) find(p reconcile.Period) int {
	return slices.IndexFunc(st.periods, func(q reconcile.Period) bool {
		return q.Kind == p.Kind && q.Scope == p.Scope && q.Start.Equal(p.Start)
	})
}

func (st *periodStore) apply(opened, closed []reconcile.Period) {
	st.t.Helper()
	for _, c := range closed {
		i := st.find(c)
		if i < 0 || st.periods[i].End != nil {
			st.t.Fatalf("closed %s matches no open stored period in %v", periodText(c), st.texts())
		}
		st.periods[i].End = c.End
	}
	for _, o := range opened {
		if i := st.find(o); i >= 0 {
			st.t.Fatalf("opened %s has the kind, scope and start of stored %s", periodText(o), periodText(st.periods[i]))
		}
		st.periods = append(st.periods, o)
	}
}

func (st *periodStore) texts() []string {
	out := make([]string, len(st.periods))
	for i, p := range st.periods {
		out[i] = periodText(p)
	}
	return out
}

type trackStep struct {
	now       int
	backendOK bool
	projects  []reconcile.ExternalProjectFact
}

// runTrack feeds the steps to TrackPeriods in order, each with the periods
// stored so far, and returns the stored periods.
func runTrack(t *testing.T, steps ...trackStep) []reconcile.Period {
	t.Helper()
	st := &periodStore{t: t}
	for _, step := range steps {
		opened, closed := reconcile.TrackPeriods(trackSnap(step.now, step.backendOK, slices.Clone(st.periods), step.projects...))
		st.apply(opened, closed)
	}
	return st.periods
}

// TestTrackReopensAfterClosed checks that a tracked period opened again for
// the same kind and scope starts at the end of the latest closed one when its
// own start would be earlier, so that no two stored periods share kind, scope
// and start.
func TestTrackReopensAfterClosed(t *testing.T) {
	unreadable := func(p string) reconcile.ExternalProjectFact {
		return failedRound(p, endAt(atMin(5)), reconcile.PlatformUnreadable)
	}
	tokenInvalid := func(p string) reconcile.ExternalProjectFact {
		return failedRound(p, endAt(atMin(5)), reconcile.PlatformTokenInvalid)
	}
	u := func(start int, end *time.Time) reconcile.Period {
		return reconcile.Period{Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeProject, Start: atMin(start), End: end}
	}
	tok := func(start int, end *time.Time) reconcile.Period {
		return reconcile.Period{Kind: reconcile.PeriodPlatformTokenInvalid, Scope: scopeProject, Start: atMin(start), End: end}
	}

	t.Run("failure reason switches back and forth", func(t *testing.T) {
		got := runTrack(t,
			trackStep{now: 10, backendOK: true, projects: []reconcile.ExternalProjectFact{unreadable("p")}},
			trackStep{now: 20, backendOK: true, projects: []reconcile.ExternalProjectFact{tokenInvalid("p")}},
			trackStep{now: 30, backendOK: true, projects: []reconcile.ExternalProjectFact{unreadable("p")}},
			trackStep{now: 40, backendOK: true, projects: []reconcile.ExternalProjectFact{tokenInvalid("p")}},
			trackStep{now: 50, backendOK: true, projects: []reconcile.ExternalProjectFact{unreadable("p")}},
			trackStep{now: 60, backendOK: true, projects: []reconcile.ExternalProjectFact{okRound("p", 55)}},
		)
		checkPeriods(t, got, []reconcile.Period{
			u(5, endAt(atMin(20))), tok(20, endAt(atMin(30))), u(20, endAt(atMin(40))),
			tok(40, endAt(atMin(50))), u(40, endAt(atMin(55))),
		})
	})
	t.Run("project disappears and reappears", func(t *testing.T) {
		got := runTrack(t,
			trackStep{now: 10, backendOK: true, projects: []reconcile.ExternalProjectFact{unreadable("p")}},
			trackStep{now: 20, backendOK: true},
			trackStep{now: 30, backendOK: true, projects: []reconcile.ExternalProjectFact{unreadable("p")}},
			trackStep{now: 40, backendOK: true},
			trackStep{now: 50, backendOK: true, projects: []reconcile.ExternalProjectFact{unreadable("p")}},
		)
		checkPeriods(t, got, []reconcile.Period{u(5, endAt(atMin(20))), u(20, endAt(atMin(40))), u(40, nil)})
	})
	t.Run("token invalid after the wall clock went back", func(t *testing.T) {
		got := runTrack(t,
			trackStep{now: 10, backendOK: true, projects: []reconcile.ExternalProjectFact{tokenInvalid("p")}},
			trackStep{now: 20, backendOK: true},
			trackStep{now: 10, backendOK: true, projects: []reconcile.ExternalProjectFact{tokenInvalid("p")}},
		)
		checkPeriods(t, got, []reconcile.Period{tok(10, endAt(atMin(20))), tok(20, nil)})
	})
	t.Run("sandbox backend after the wall clock went back", func(t *testing.T) {
		got := runTrack(t,
			trackStep{now: 10, backendOK: false},
			trackStep{now: 20, backendOK: true},
			trackStep{now: 10, backendOK: false},
		)
		checkPeriods(t, got, []reconcile.Period{
			{Kind: reconcile.PeriodSandboxBackendUnreachable, Start: atMin(10), End: endAt(atMin(20))},
			{Kind: reconcile.PeriodSandboxBackendUnreachable, Start: atMin(20)},
		})
	})
	t.Run("own start after the latest end", func(t *testing.T) {
		got := runTrack(t,
			trackStep{now: 10, backendOK: true, projects: []reconcile.ExternalProjectFact{unreadable("p")}},
			trackStep{now: 20, backendOK: true, projects: []reconcile.ExternalProjectFact{okRound("p", 15)}},
			trackStep{now: 30, backendOK: true, projects: []reconcile.ExternalProjectFact{failedRound("p", endAt(atMin(25)), reconcile.PlatformUnreadable)}},
		)
		checkPeriods(t, got, []reconcile.Period{u(5, endAt(atMin(15))), u(25, nil)})
	})
}

// TestTrackIsIdempotent checks that the same snapshot gives the same result,
// and that a snapshot holding that result as the store keeps it, opened and
// closed periods alike, gives nothing further.
func TestTrackIsIdempotent(t *testing.T) {
	scope := func(p string) reconcile.Object {
		return reconcile.Object{Project: ids.ProjectID(p), Kind: reconcile.ObjectProject}
	}
	s := trackSnap(100, false, []reconcile.Period{
		{Kind: reconcile.PeriodSandboxBackendUnreachable, Start: atMin(30), End: endAt(atMin(40))},
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeQ, Start: atMin(10)},
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeProject, Start: atMin(5), End: endAt(atMin(60))},
		{Kind: reconcile.PeriodPlatformTokenInvalid, Scope: scope("r"), Start: atMin(50)},
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: scope("v"), Start: atMin(20)},
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: scope("w"), Start: atMin(20)},
	},
		failedRound("p", endAt(atMin(5)), reconcile.PlatformUnreadable),
		failedRound("q", endAt(atMin(5)), reconcile.PlatformRateLimit),
		failedRound("r", nil, reconcile.PlatformUnreadable),
		okRound("w", 90))
	o1, c1 := reconcile.TrackPeriods(s)
	checkPeriods(t, o1, []reconcile.Period{
		{Kind: reconcile.PeriodSandboxBackendUnreachable, Start: atMin(100)},
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeProject, Start: atMin(60)},
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: scope("r"), Start: atMin(100)},
	})
	checkPeriods(t, c1, []reconcile.Period{
		{Kind: reconcile.PeriodPlatformTokenInvalid, Scope: scope("r"), Start: atMin(50), End: endAt(atMin(100))},
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: scope("v"), Start: atMin(20), End: endAt(atMin(100))},
		{Kind: reconcile.PeriodPlatformUnreadable, Scope: scope("w"), Start: atMin(20), End: endAt(atMin(90))},
	})
	o2, c2 := reconcile.TrackPeriods(s)
	checkPeriods(t, o2, o1)
	checkPeriods(t, c2, c1)

	st := &periodStore{t: t, periods: slices.Clone(s.Periods)}
	st.apply(o1, c1)
	next := s
	next.Periods = slices.Clone(st.periods)
	o3, c3 := reconcile.TrackPeriods(next)
	checkPeriods(t, o3, nil)
	checkPeriods(t, c3, nil)
}
