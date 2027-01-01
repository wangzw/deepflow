package reconcile_test

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
)

func mins(ns ...int) []time.Duration {
	out := make([]time.Duration, len(ns))
	for i, n := range ns {
		out[i] = minutes(n)
	}
	return out
}

func buildSnapshot(l reconcile.LimitSet, hist ...reconcile.ProjectHistory) reconcile.Snapshot {
	return reconcile.Snapshot{Limits: l, Train: reconcile.TrainFacts{History: hist}}
}

func histOf(project ids.ProjectID, build, check []time.Duration) reconcile.ProjectHistory {
	return reconcile.ProjectHistory{Project: project, Build: build, Check: check}
}

func multiple(m float64, floor time.Duration) reconcile.LimitSpec {
	return reconcile.LimitSpec{Multiple: m, Floor: floor}
}

func fixed(d time.Duration) reconcile.LimitSpec { return reconcile.LimitSpec{Fixed: d} }

func allFixed(d time.Duration) reconcile.Limits {
	f := fixed(d)
	return reconcile.Limits{
		SilentFor: f, StopGrace: f, SegmentBuild: f, SegmentCheck: f,
		ActionBlocked: f, Retrying: f, Mismatch: f, PlatformUnreadable: f,
	}
}

func resolveBuild(spec reconcile.LimitSpec, build []time.Duration) time.Duration {
	def := allFixed(minutes(1))
	def.SegmentBuild = spec
	s := buildSnapshot(reconcile.LimitSet{Default: def}, histOf("p", build, nil))
	return reconcile.ResolveLimits(s).For("p").Resolved.SegmentBuild
}

func TestResolveLimit(t *testing.T) {
	cases := []struct {
		name  string
		spec  reconcile.LimitSpec
		build []time.Duration
		want  time.Duration
	}{
		{"fixed", fixed(minutes(7)), mins(1, 2, 3, 4, 5, 6), minutes(7)},
		{"four durations give the floor", multiple(3, minutes(10)), mins(100, 100, 100, 100), minutes(10)},
		{"five durations above the floor", multiple(3, minutes(10)), mins(20, 20, 20, 20, 20), minutes(60)},
		{"five durations below the floor", multiple(3, minutes(10)), mins(1, 1, 1, 1, 1), minutes(10)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := resolveBuild(c.spec, c.build); got != c.want {
				t.Fatalf("got %v, want %v", got, c.want)
			}
		})
	}
}

func TestResolveLimitMedian(t *testing.T) {
	spec := multiple(1, time.Second)
	cases := []struct {
		name  string
		build []time.Duration
		want  time.Duration
	}{
		{"odd", mins(50, 1, 3, 2, 9), minutes(3)},
		{"even", mins(1, 2, 3, 4, 100, 5), time.Duration(3.5 * float64(time.Minute))},
		{"non-positive ignored", append(mins(2, 4, 6, 8, 10), 0, -minutes(500), -1), minutes(6)},
		{"non-positive do not count towards five", append(mins(2, 4, 6, 8), 0, -1), time.Second},
		{"even mean without overflow", []time.Duration{1, 5e18, 5e18, 5e18, 5e18, 5e18}, 5e18},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := resolveBuild(spec, c.build); got != c.want {
				t.Fatalf("got %v, want %v", got, c.want)
			}
		})
	}
	t.Run("overflow capped", func(t *testing.T) {
		got := resolveBuild(multiple(1e9, time.Second), mins(60, 60, 60, 60, 60))
		if got != time.Duration(math.MaxInt64) {
			t.Fatalf("got %v, want the largest duration", got)
		}
	})
}

func TestResolveLimitsPerProject(t *testing.T) {
	def := allFixed(minutes(5))
	def.SegmentBuild = multiple(2, minutes(1))
	def.SegmentCheck = multiple(2, minutes(1))
	own := allFixed(minutes(9))
	own.SegmentBuild = multiple(10, minutes(1))
	set := reconcile.LimitSet{Default: def, Projects: map[ids.ProjectID]reconcile.Limits{"own": own, "idle": own}}
	s := buildSnapshot(set,
		histOf("own", mins(1, 1, 1, 1, 1), nil),
		histOf("hist", mins(10, 10, 10, 10, 10), mins(3, 3, 3, 3, 3)),
	)
	got := reconcile.ResolveLimits(s)

	if r := got.Default.Resolved; r.SilentFor != minutes(5) || r.SegmentBuild != minutes(1) || r.SegmentCheck != minutes(1) {
		t.Fatalf("default resolved %+v", r)
	}
	if r := got.For("own").Resolved; r.SilentFor != minutes(9) || r.SegmentBuild != minutes(10) {
		t.Fatalf("own resolved %+v", r)
	}
	if r := got.For("idle").Resolved; r.SegmentBuild != minutes(1) {
		t.Fatalf("idle has no history and resolves to the floor, got %+v", r)
	}
	if _, ok := got.Projects["hist"]; !ok {
		t.Fatal("a project with history has an entry of its own")
	}
	if r := got.For("hist").Resolved; r.SegmentBuild != minutes(20) || r.SegmentCheck != minutes(6) || r.SilentFor != minutes(5) {
		t.Fatalf("hist resolved %+v", r)
	}
	if r := got.For("other").Resolved; r != got.Default.Resolved {
		t.Fatalf("unknown project gets the default, got %+v", r)
	}
	if len(set.Projects) != 2 || set.Projects["own"].Resolved != (reconcile.ResolvedLimits{}) {
		t.Fatal("the snapshot's limits were modified")
	}
}

// TestResolveLimitsHistoryOfEmptyTrain checks that a building entry on a
// train with no segment gets the usual multiple of its project's history,
// not the floor.
func TestResolveLimitsHistoryOfEmptyTrain(t *testing.T) {
	def := allFixed(minutes(1))
	def.SegmentBuild = multiple(3, minutes(10))
	def.SegmentCheck = multiple(2, minutes(1))
	s := reconcile.Snapshot{
		Limits: reconcile.LimitSet{Default: def},
		Train: reconcile.TrainFacts{
			Entries: []reconcile.TrainEntryFact{{
				Object: reconcile.Object{Project: "p", Kind: reconcile.ObjectTrainEntry, ID: "e"},
				State:  reconcile.EntryBuilding, Since: time.Unix(0, 0),
			}},
			History: []reconcile.ProjectHistory{{Project: "p", Build: mins(20, 20, 20, 20, 20), Check: mins(4, 4, 4, 4, 4)}},
		},
	}
	r := reconcile.ResolveLimits(s).For("p").Resolved
	if r.SegmentBuild != minutes(60) || r.SegmentCheck != minutes(8) {
		t.Fatalf("SegmentBuild %v, SegmentCheck %v: want 60m and 8m from five past builds and checks",
			r.SegmentBuild, r.SegmentCheck)
	}
}

func TestResolveInvalidFallsBackToDefault(t *testing.T) {
	def := allFixed(minutes(5))
	def.SegmentBuild = multiple(2, minutes(1))
	bad := allFixed(minutes(9))
	bad.SegmentBuild = reconcile.LimitSpec{Fixed: minutes(1), Multiple: 2}
	bad.Mismatch = reconcile.LimitSpec{}
	bad.Retrying = multiple(math.Inf(1), minutes(1))
	bad.SilentFor = multiple(2, minutes(1))
	s := buildSnapshot(reconcile.LimitSet{Default: def, Projects: map[ids.ProjectID]reconcile.Limits{"p": bad}},
		histOf("p", mins(10, 10, 10, 10, 10), nil))
	r := reconcile.ResolveLimits(s).For("p").Resolved
	if r.SegmentBuild != minutes(20) {
		t.Fatalf("SegmentBuild: the default's multiple with the project's history, got %v", r.SegmentBuild)
	}
	if r.Mismatch != minutes(5) || r.Retrying != minutes(5) {
		t.Fatalf("Mismatch %v, Retrying %v: want the default's 5m", r.Mismatch, r.Retrying)
	}
	if r.SilentFor != minutes(5) {
		t.Fatalf("SilentFor as a multiple: want the default's 5m, got %v", r.SilentFor)
	}
	if r.StopGrace != minutes(9) {
		t.Fatalf("a valid spec is kept, got %v", r.StopGrace)
	}
}

func TestValidateLimits(t *testing.T) {
	if err := reconcile.ValidateLimits(allFixed(minutes(1))); err != nil {
		t.Fatalf("valid limits: %v", err)
	}
	l := allFixed(minutes(1))
	l.SegmentBuild = multiple(2, minutes(1))
	l.SegmentCheck = multiple(2, minutes(1))
	if err := reconcile.ValidateLimits(l); err != nil {
		t.Fatalf("multiple form: %v", err)
	}
	l.StopGrace = reconcile.LimitSpec{}
	l.Retrying = reconcile.LimitSpec{Fixed: minutes(1), Floor: minutes(1)}
	l.Mismatch = multiple(math.NaN(), minutes(1))
	l.PlatformUnreadable = multiple(2, 0)
	l.ActionBlocked = fixed(-1)
	err := reconcile.ValidateLimits(l)
	if err == nil {
		t.Fatal("want an error")
	}
	for _, name := range []string{"StopGrace", "Retrying", "Mismatch", "PlatformUnreadable", "ActionBlocked"} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("error does not name %s: %v", name, err)
		}
	}
	for _, name := range []string{"SilentFor", "SegmentBuild", "SegmentCheck"} {
		if strings.Contains(err.Error(), name) {
			t.Errorf("error names the valid limit %s: %v", name, err)
		}
	}
}

// TestValidateLimitsMultipleOnlyWithHistory checks that only the build and
// check limits may be written as a multiple of the usual duration, and that
// any other limit written so is refused by name.
func TestValidateLimitsMultipleOnlyWithHistory(t *testing.T) {
	setters := []struct {
		name string
		set  func(*reconcile.Limits, reconcile.LimitSpec)
	}{
		{"SilentFor", func(l *reconcile.Limits, s reconcile.LimitSpec) { l.SilentFor = s }},
		{"StopGrace", func(l *reconcile.Limits, s reconcile.LimitSpec) { l.StopGrace = s }},
		{"ActionBlocked", func(l *reconcile.Limits, s reconcile.LimitSpec) { l.ActionBlocked = s }},
		{"Retrying", func(l *reconcile.Limits, s reconcile.LimitSpec) { l.Retrying = s }},
		{"Mismatch", func(l *reconcile.Limits, s reconcile.LimitSpec) { l.Mismatch = s }},
		{"PlatformUnreadable", func(l *reconcile.Limits, s reconcile.LimitSpec) { l.PlatformUnreadable = s }},
	}
	for _, c := range setters {
		t.Run(c.name, func(t *testing.T) {
			l := allFixed(minutes(1))
			l.SegmentBuild = multiple(2, minutes(1))
			l.SegmentCheck = multiple(2, minutes(1))
			c.set(&l, multiple(2, minutes(1)))
			err := reconcile.ValidateLimits(l)
			if err == nil {
				t.Fatalf("%s as a multiple: want an error", c.name)
			}
			if !strings.Contains(err.Error(), c.name) {
				t.Errorf("error does not name %s: %v", c.name, err)
			}
			for _, other := range setters {
				if other.name != c.name && strings.Contains(err.Error(), other.name) {
					t.Errorf("error names the valid limit %s: %v", other.name, err)
				}
			}
			for _, name := range []string{"SegmentBuild", "SegmentCheck"} {
				if strings.Contains(err.Error(), name) {
					t.Errorf("error names the valid limit %s: %v", name, err)
				}
			}
		})
	}
}
