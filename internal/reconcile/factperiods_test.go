package reconcile_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/reconciletest"
)

func samePeriod(a, b reconcile.Period) bool {
	if a.Kind != b.Kind || a.Scope != b.Scope || !a.Start.Equal(b.Start) {
		return false
	}
	if a.End == nil || b.End == nil {
		return a.End == nil && b.End == nil
	}
	return a.End.Equal(*b.End)
}

func periodText(p reconcile.Period) string {
	end := "open"
	if p.End != nil {
		end = p.End.Format(time.TimeOnly)
	}
	return fmt.Sprintf("%v %+v %s-%s", p.Kind, p.Scope, p.Start.Format(time.TimeOnly), end)
}

func checkPeriods(t *testing.T, got, want []reconcile.Period) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d periods, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if !samePeriod(got[i], want[i]) {
			t.Errorf("period %d = %s, want %s", i, periodText(got[i]), periodText(want[i]))
		}
	}
}

// TestSnapshotPeriodsFromFacts checks that each kind of fact gives its period
// with its scope and times, that the stored periods come first and unchanged,
// and that a fact ending before it starts gives none.
func TestSnapshotPeriodsFromFacts(t *testing.T) {
	stored := make([]reconcile.Period, 0, 4)
	stored = append(stored,
		reconcile.Period{Kind: reconcile.PeriodServiceNotRunning, Start: atMin(0), End: endAt(atMin(5))},
		reconcile.Period{Kind: reconcile.PeriodPlatformUnreadable, Scope: scopeProject, Start: atMin(50)},
	)
	before := slices.Clone(stored)
	counterpart := ids.ItemID("i2")
	s := reconcile.Snapshot{Now: atMin(100), Periods: stored}
	s.Flow.DispatchStops = []reconcile.DispatchStopFact{
		{Project: "p", Since: atMin(10), End: endAt(atMin(20))},
		{Project: "p", Since: atMin(30), End: endAt(atMin(29))},
	}
	s.Flow.Pauses = []reconcile.PauseFact{
		{Project: "p", Since: atMin(40)},
		{Project: "p", Since: atMin(45), End: endAt(atMin(44))},
		{Project: "q", Since: atMin(46), End: endAt(atMin(46))},
	}
	s.Ledger.Holds = []reconcile.HoldFact{
		{Project: "p", Item: "i1", Counterpart: &counterpart, At: atMin(60), ReleasedAt: endAt(atMin(70))},
		{Project: "p", Item: "i1", At: atMin(75), ReleasedAt: endAt(atMin(74))},
	}
	s.Train.BranchFaults = []reconcile.BranchFaultFact{
		{Project: "p", Branch: "main", Start: atMin(80)},
		{Project: "p", Branch: "main", Start: atMin(85), End: endAt(atMin(84))},
	}

	want := append(slices.Clone(before),
		reconcile.Period{Kind: reconcile.PeriodDispatchStopped, Scope: scopeProject, Start: atMin(10), End: endAt(atMin(20))},
		reconcile.Period{Kind: reconcile.PeriodProjectPaused, Scope: scopeProject, Start: atMin(40)},
		reconcile.Period{
			Kind: reconcile.PeriodProjectPaused, Scope: reconcile.Object{Project: "q", Kind: reconcile.ObjectProject},
			Start: atMin(46), End: endAt(atMin(46)),
		},
		reconcile.Period{Kind: reconcile.PeriodHold, Scope: scopeItem, Start: atMin(60), End: endAt(atMin(70))},
		reconcile.Period{Kind: reconcile.PeriodTargetBranchFault, Scope: scopeBranch, Start: atMin(80)},
	)
	checkPeriods(t, reconcile.SnapshotPeriods(s), want)

	if !slices.Equal(s.Periods, before) {
		t.Errorf("stored periods changed: %+v", s.Periods)
	}
	for i, p := range s.Periods[len(s.Periods):cap(s.Periods)] {
		if p != (reconcile.Period{}) {
			t.Errorf("spare capacity of the stored periods written at %d: %s", i, periodText(p))
		}
	}
}

// TestServiceWideDispatchStop checks that a dispatch stop without a project
// gives a service-wide period, which the exclusion of any project subtracts.
func TestServiceWideDispatchStop(t *testing.T) {
	s := reconciletest.NewSnapshot(atMin(100))
	s.Flow.DispatchStops = []reconcile.DispatchStopFact{
		{Reason: reconcile.CauseUsageLimit, Since: atMin(20), End: endAt(atMin(50))},
	}
	checkPeriods(t, reconcile.SnapshotPeriods(s), []reconcile.Period{
		{Kind: reconcile.PeriodDispatchStopped, Scope: scopeService, Start: atMin(20), End: endAt(atMin(50))},
	})

	e := reconcile.ElapsedOf(s)
	for _, project := range []ids.ProjectID{"p", "q"} {
		ex := reconcile.Exclusion{Kinds: []reconcile.PeriodKind{reconcile.PeriodDispatchStopped}, Project: project}
		if got, want := e.Waited(atMin(0), ex), minutes(70); got != want {
			t.Errorf("Waited for project %s = %v, want %v", project, got, want)
		}
	}
}

// TestElapsedOfSnapshot checks that ElapsedOf subtracts both the stored
// periods and those of the facts: the wait of a held item loses the
// service-down period and the hold, the wait of another item only the
// service-down period.
func TestElapsedOfSnapshot(t *testing.T) {
	s := reconciletest.NewSnapshot(atMin(100),
		reconciletest.WithPeriod(reconcile.Period{
			Kind: reconcile.PeriodServiceNotRunning, Start: atMin(10), End: endAt(atMin(30)),
		}),
		reconciletest.WithHold(reconcile.HoldFact{Project: "p", Item: "i1", At: atMin(60)}),
	)
	e := reconcile.ElapsedOf(s)
	kinds := []reconcile.PeriodKind{reconcile.PeriodServiceNotRunning, reconcile.PeriodHold}
	cases := []struct {
		item ids.ItemID
		want time.Duration
	}{
		{"i1", minutes(100 - 20 - 40)},
		{"i2", minutes(100 - 20)},
	}
	for _, c := range cases {
		ex := reconcile.Exclusion{Kinds: kinds, Project: "p", Item: c.item}
		if got := e.Waited(atMin(0), ex); got != c.want {
			t.Errorf("Waited for item %s = %v, want %v", c.item, got, c.want)
		}
	}
}
