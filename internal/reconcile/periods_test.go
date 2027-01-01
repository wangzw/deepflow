package reconcile_test

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/reconciletest"
)

var periodsT0 = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

func atMin(n int) time.Time { return periodsT0.Add(time.Duration(n) * time.Minute) }

func minutes(n int) time.Duration { return time.Duration(n) * time.Minute }

func endAt(v time.Time) *time.Time { return &v }

var (
	scopeService = reconcile.Object{}
	scopeProject = reconcile.Object{Project: "p", Kind: reconcile.ObjectProject}
	scopeBranch  = reconcile.Object{Project: "p", Kind: reconcile.ObjectProject, ID: "main"}
	scopeItem    = reconcile.Object{Project: "p", Kind: reconcile.ObjectItem, ID: "i1"}
)

// TestElapsedSubtractsOverlaps checks that overlapping periods, and a period
// inside another, are subtracted once.
func TestElapsedSubtractsOverlaps(t *testing.T) {
	e := reconcile.NewElapsed(atMin(100), []reconcile.Period{
		{Kind: reconcile.PeriodServiceNotRunning, Scope: scopeService, Start: atMin(10), End: endAt(atMin(30))},
		{Kind: reconcile.PeriodProjectPaused, Scope: scopeProject, Start: atMin(20), End: endAt(atMin(40))},
		{Kind: reconcile.PeriodHold, Scope: scopeItem, Start: atMin(50), End: endAt(atMin(80))},
		{Kind: reconcile.PeriodDispatchStopped, Scope: scopeProject, Start: atMin(60), End: endAt(atMin(70))},
	})
	ex := reconcile.Exclusion{
		Kinds: []reconcile.PeriodKind{
			reconcile.PeriodServiceNotRunning, reconcile.PeriodProjectPaused,
			reconcile.PeriodHold, reconcile.PeriodDispatchStopped,
		},
		Project: "p",
		Item:    "i1",
	}
	if got, want := e.Waited(atMin(0), ex), minutes(100-30-30); got != want {
		t.Errorf("Waited = %v, want %v", got, want)
	}
	if got, want := e.Waited(atMin(25), ex), minutes(75-15-30); got != want {
		t.Errorf("Waited from inside a period = %v, want %v", got, want)
	}
}

// TestElapsedOpenPeriodLastsUntilNow checks that a period without an end is
// subtracted up to now and that the result is never negative.
func TestElapsedOpenPeriodLastsUntilNow(t *testing.T) {
	e := reconcile.NewElapsed(atMin(100), []reconcile.Period{
		{Kind: reconcile.PeriodTargetBranchFault, Scope: scopeBranch, Start: atMin(80)},
	})
	ex := reconcile.Exclusion{Kinds: []reconcile.PeriodKind{reconcile.PeriodTargetBranchFault}, Project: "p", Branch: "main"}
	if got, want := e.Waited(atMin(50), ex), minutes(30); got != want {
		t.Errorf("Waited = %v, want %v", got, want)
	}
	if got := e.Waited(atMin(90), ex); got != 0 {
		t.Errorf("Waited from inside the open period = %v, want 0", got)
	}
}

// TestElapsedStartAfterNow checks that a wait starting at or after now has
// waited nothing.
func TestElapsedStartAfterNow(t *testing.T) {
	e := reconcile.NewElapsed(atMin(100), []reconcile.Period{
		{Kind: reconcile.PeriodServiceNotRunning, Scope: scopeService, Start: atMin(90), End: endAt(atMin(120))},
	})
	ex := reconcile.Exclusion{Kinds: []reconcile.PeriodKind{reconcile.PeriodServiceNotRunning}}
	for _, start := range []time.Time{atMin(100), atMin(101), atMin(200)} {
		if got := e.Waited(start, ex); got != 0 {
			t.Errorf("Waited(%v) = %v, want 0", start, got)
		}
	}
}

// TestElapsedScopeMatching checks which exclusions a period of each scope
// matches.
func TestElapsedScopeMatching(t *testing.T) {
	kind := reconcile.PeriodHold
	withKind := func(project ids.ProjectID, branch string, item ids.ItemID) reconcile.Exclusion {
		return reconcile.Exclusion{Kinds: []reconcile.PeriodKind{kind}, Project: project, Branch: branch, Item: item}
	}
	cases := []struct {
		name  string
		scope reconcile.Object
		ex    reconcile.Exclusion
		match bool
	}{
		{"service, no scope set", scopeService, withKind("", "", ""), true},
		{"service, project", scopeService, withKind("q", "", ""), true},
		{"service, branch", scopeService, withKind("q", "dev", ""), true},
		{"service, item", scopeService, withKind("q", "", "i9"), true},
		{"service, other kind", scopeService, reconcile.Exclusion{Kinds: []reconcile.PeriodKind{reconcile.PeriodProjectPaused}}, false},
		{"project, its project", scopeProject, withKind("p", "", ""), true},
		{"project, its project with branch and item", scopeProject, withKind("p", "main", "i1"), true},
		{"project, other project", scopeProject, withKind("q", "", ""), false},
		{"project, no project", scopeProject, withKind("", "", ""), false},
		{"branch, that branch", scopeBranch, withKind("p", "main", ""), true},
		{"branch, other branch", scopeBranch, withKind("p", "dev", ""), false},
		{"branch, same name in other project", scopeBranch, withKind("q", "main", ""), false},
		{"branch, project without branch", scopeBranch, withKind("p", "", ""), false},
		{"item, that item", scopeItem, withKind("p", "", "i1"), true},
		{"item, other item", scopeItem, withKind("p", "", "i2"), false},
		{"item, same id in other project", scopeItem, withKind("q", "", "i1"), false},
		{"item, project without item", scopeItem, withKind("p", "main", ""), false},
		{"no kinds", scopeService, reconcile.Exclusion{Project: "p", Branch: "main", Item: "i1"}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := reconcile.NewElapsed(atMin(100), []reconcile.Period{
				{Kind: kind, Scope: c.scope, Start: atMin(20), End: endAt(atMin(50))},
			})
			want, wantSince := minutes(100), atMin(10)
			if c.match {
				want, wantSince = minutes(70), atMin(50)
			}
			if got := e.Waited(atMin(0), c.ex); got != want {
				t.Errorf("Waited = %v, want %v", got, want)
			}
			if got := e.SilentSince(atMin(10), c.ex); !got.Equal(wantSince) {
				t.Errorf("SilentSince = %v, want %v", got, wantSince)
			}
		})
	}
	t.Run("no kinds with every scope", func(t *testing.T) {
		var periods []reconcile.Period
		for _, s := range []reconcile.Object{scopeService, scopeProject, scopeBranch, scopeItem} {
			periods = append(periods, reconcile.Period{Kind: kind, Scope: s, Start: atMin(20), End: endAt(atMin(50))})
		}
		e := reconcile.NewElapsed(atMin(100), periods)
		if got := e.Waited(atMin(0), reconcile.Exclusion{Project: "p", Branch: "main", Item: "i1"}); got != minutes(100) {
			t.Errorf("Waited = %v, want %v", got, minutes(100))
		}
	})
}

// TestSilentRestartsAfterPeriod checks that a run's silence counts from the
// end of a matching period after its last output, as in the walkthrough of
// the host going to sleep.
func TestSilentRestartsAfterPeriod(t *testing.T) {
	clock := func(h, m int) time.Time { return time.Date(2027, 1, 1, h, m, 0, 0, time.UTC) }
	run := reconcile.Exclusion{
		Kinds:   []reconcile.PeriodKind{reconcile.PeriodServiceNotRunning, reconcile.PeriodSandboxBackendUnreachable},
		Project: "p",
		Item:    "i1",
	}

	t.Run("host sleep", func(t *testing.T) {
		e := reconcile.NewElapsed(clock(12, 31), []reconcile.Period{
			{Kind: reconcile.PeriodServiceNotRunning, Start: clock(10, 20), End: endAt(clock(12, 0))},
		})
		if got := e.SilentSince(clock(10, 0), run); !got.Equal(clock(12, 0)) {
			t.Errorf("SilentSince = %v, want 12:00", got)
		}
	})
	t.Run("open sandbox backend period", func(t *testing.T) {
		e := reconcile.NewElapsed(clock(12, 31), []reconcile.Period{
			{Kind: reconcile.PeriodServiceNotRunning, Start: clock(10, 20), End: endAt(clock(12, 0))},
			{Kind: reconcile.PeriodSandboxBackendUnreachable, Start: clock(12, 10)},
		})
		if got := e.SilentSince(clock(10, 0), run); !got.Equal(clock(12, 31)) {
			t.Errorf("SilentSince = %v, want now", got)
		}
	})
	t.Run("period ended before last output", func(t *testing.T) {
		e := reconcile.NewElapsed(clock(12, 31), []reconcile.Period{
			{Kind: reconcile.PeriodServiceNotRunning, Start: clock(9, 0), End: endAt(clock(9, 30))},
		})
		if got := e.SilentSince(clock(10, 0), run); !got.Equal(clock(10, 0)) {
			t.Errorf("SilentSince = %v, want 10:00", got)
		}
	})
}

// TestElapsedAgreesWithFake checks that NewElapsed gives the results of
// reconciletest.FakeElapsed on random periods, exclusions, starts and last
// instants.
func TestElapsedAgreesWithFake(t *testing.T) {
	r := rand.New(rand.NewPCG(110, 2059))
	kinds := []reconcile.PeriodKind{
		reconcile.PeriodKindUnknown,
		reconcile.PeriodServiceNotRunning, reconcile.PeriodSandboxBackendUnreachable,
		reconcile.PeriodPlatformUnreadable, reconcile.PeriodTargetBranchFault,
		reconcile.PeriodDispatchStopped, reconcile.PeriodProjectPaused, reconcile.PeriodHold,
		reconcile.PeriodPlatformTokenInvalid,
	}
	scopes := []reconcile.Object{
		{},
		{Project: "p", Kind: reconcile.ObjectProject},
		{Project: "q", Kind: reconcile.ObjectProject},
		{Kind: reconcile.ObjectProject},
		{Project: "p", Kind: reconcile.ObjectProject, ID: "main"},
		{Project: "p", Kind: reconcile.ObjectProject, ID: "dev"},
		{Project: "q", Kind: reconcile.ObjectProject, ID: "main"},
		{Project: "p", Kind: reconcile.ObjectItem, ID: "i1"},
		{Project: "p", Kind: reconcile.ObjectItem, ID: "i2"},
		{Project: "q", Kind: reconcile.ObjectItem, ID: "i1"},
		{Project: "p", Kind: reconcile.ObjectItem},
		{Project: "p", ID: "main"},
	}
	projects := []ids.ProjectID{"", "p", "q"}
	branches := []string{"", "main", "dev"}
	items := []ids.ItemID{"", "i1", "i2"}
	pick := func(n int) int { return r.IntN(n) }
	instant := func() time.Time { return atMin(pick(160) - 20) }

	for round := range 5000 {
		now := atMin(100)
		periods := make([]reconcile.Period, pick(9))
		for i := range periods {
			p := reconcile.Period{Kind: kinds[pick(len(kinds))], Scope: scopes[pick(len(scopes))], Start: instant()}
			if pick(4) > 0 {
				p.End = endAt(p.Start.Add(minutes(pick(80) - 10)))
			}
			periods[i] = p
		}
		got := reconcile.NewElapsed(now, periods)
		want := reconciletest.NewFakeElapsed(now, periods...)
		for range 4 {
			ex := reconcile.Exclusion{
				Project: projects[pick(len(projects))],
				Branch:  branches[pick(len(branches))],
				Item:    items[pick(len(items))],
			}
			for range pick(4) {
				ex.Kinds = append(ex.Kinds, kinds[pick(len(kinds))])
			}
			start := instant()
			if g, w := got.Waited(start, ex), want.Waited(start, ex); g != w {
				t.Fatalf("round %d: Waited(%v, %+v) = %v, fake %v; periods %+v", round, start, ex, g, w, periods)
			}
			if g, w := got.SilentSince(start, ex), want.SilentSince(start, ex); !g.Equal(w) {
				t.Fatalf("round %d: SilentSince(%v, %+v) = %v, fake %v; periods %+v", round, start, ex, g, w, periods)
			}
		}
	}
}
