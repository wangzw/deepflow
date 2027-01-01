package tally

import (
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/stats"
)

// TestClassifyRun checks a run's state, category, part, end date and usage for
// every session kind and outcome, at local midnight and at the edges of a date
// range, and whether a range includes today.
func TestClassifyRun(t *testing.T) {
	loc := time.FixedZone("UTC+8", 8*60*60)
	day := func(m time.Month, d int) stats.Date { return stats.Date{Year: 2026, Month: m, Day: d} }
	local := func(m time.Month, d, h, minute, s, ns int) time.Time {
		return time.Date(2026, m, d, h, minute, s, ns, loc)
	}
	const project = ids.ProjectID("P")
	amount := &Amount{Tokens: stats.TokenCounts{Input: 1, Output: 2, CacheRead: 3, CacheWrite: 4}, Cost: 50}
	full := stats.Usage{Tokens: amount.Tokens, Cost: amount.Cost, Runs: 1, Duration: time.Hour}
	bare := stats.Usage{Runs: 1, Duration: time.Hour}
	ended := func(kind SessionKind, end time.Time) RunFact {
		return RunFact{
			ID: "R", Kind: kind, Project: project,
			StartedAt: end.Add(-time.Hour), EndedAt: end, Usage: amount,
		}
	}
	base := local(time.March, 2, 10, 0, 0, 0)
	engineer := func(edit func(*RunFact)) RunFact {
		r := ended(KindEngineer, base)
		edit(&r)
		return r
	}
	counted := func(c stats.Category, p stats.Part, u stats.Usage) classified {
		return classified{state: stateCounted, category: c, part: p, date: day(time.March, 2), usage: u}
	}
	impl := func(s runState, d stats.Date, u stats.Usage) classified {
		return classified{state: s, category: stats.CategoryImplementation, part: stats.PartTasks, date: d, usage: u}
	}
	march2to4 := &stats.DateRange{From: day(time.March, 2), To: day(time.March, 4)}

	runs := []struct {
		name  string
		dates *stats.DateRange
		run   RunFact
		want  classified
	}{
		{"kind/engineer", nil, ended(KindEngineer, base), counted(stats.CategoryImplementation, stats.PartTasks, full)},
		{"kind/reviewer", nil, ended(KindReviewer, base), counted(stats.CategoryReview, stats.PartTasks, full)},
		{"kind/architect", nil, ended(KindArchitect, base), counted(stats.CategoryArchitect, stats.PartTasks, full)},
		{"kind/triager", nil, ended(KindTriager, base), counted(stats.CategoryCoordination, stats.PartJudgement, full)},
		{"kind/dispatcher", nil, ended(KindDispatcher, base), counted(stats.CategoryCoordination, stats.PartJudgement, full)},
		{"kind/project_assistant", nil, ended(KindAssistant, base), counted(stats.CategoryCoordination, stats.PartAssistant, full)},
		{
			"kind/global_assistant", nil,
			func() RunFact { r := ended(KindAssistant, base); r.Project = ""; return r }(),
			counted(stats.CategoryCoordination, "", full),
		},
		{
			"outcome/running", nil,
			engineer(func(r *RunFact) { r.EndedAt = time.Time{}; r.Usage = nil; r.Provisional = amount }),
			impl(stateRunning, stats.Date{}, stats.Usage{}),
		},
		{
			"outcome/not_started", nil,
			engineer(func(r *RunFact) { r.NotStarted = true; r.Usage = nil }),
			impl(stateNone, stats.Date{}, stats.Usage{}),
		},
		{
			"outcome/not_started_without_end", nil,
			engineer(func(r *RunFact) { r.NotStarted = true; r.EndedAt = time.Time{}; r.Usage = nil }),
			impl(stateNone, stats.Date{}, stats.Usage{}),
		},
		{"outcome/valid_result_with_usage", nil, engineer(func(*RunFact) {}), impl(stateCounted, day(time.March, 2), full)},
		{
			"outcome/valid_result_without_usage", nil,
			engineer(func(r *RunFact) { r.Usage = nil }),
			impl(stateCounted, day(time.March, 2), bare),
		},
		{
			"outcome/without_valid_result_with_usage", nil,
			engineer(func(r *RunFact) { r.WithoutValidResult = true }),
			impl(stateCounted, day(time.March, 2), full),
		},
		{
			"outcome/without_valid_result_without_usage", nil,
			engineer(func(r *RunFact) { r.WithoutValidResult = true; r.Usage = nil }),
			impl(stateCounted, day(time.March, 2), bare),
		},
		{
			"outcome/backfilled", nil,
			engineer(func(r *RunFact) { r.WithoutValidResult = true; r.Backfilled = true }),
			impl(stateCounted, day(time.March, 2), full),
		},
		{
			"outcome/no_cost", nil,
			engineer(func(r *RunFact) { r.NoCost = true; r.Usage = &Amount{Tokens: amount.Tokens} }),
			impl(stateCounted, day(time.March, 2), stats.Usage{Tokens: amount.Tokens, Runs: 1, Duration: time.Hour}),
		},
		{
			"midnight/one_nanosecond_before", nil,
			ended(KindEngineer, time.Date(2026, time.March, 2, 15, 59, 59, 999999999, time.UTC)),
			impl(stateCounted, day(time.March, 2), full),
		},
		{
			"midnight/at", nil,
			ended(KindEngineer, time.Date(2026, time.March, 2, 16, 0, 0, 0, time.UTC)),
			impl(stateCounted, day(time.March, 3), full),
		},
		{
			"range/day_before_first", march2to4,
			ended(KindEngineer, local(time.March, 1, 23, 59, 59, 999999999)),
			impl(stateNone, day(time.March, 1), stats.Usage{}),
		},
		{
			"range/first_day", march2to4,
			ended(KindEngineer, local(time.March, 2, 0, 0, 0, 0)),
			impl(stateCounted, day(time.March, 2), full),
		},
		{
			"range/last_day", march2to4,
			ended(KindEngineer, local(time.March, 4, 23, 59, 59, 999999999)),
			impl(stateCounted, day(time.March, 4), full),
		},
		{
			"range/day_after_last", march2to4,
			ended(KindEngineer, local(time.March, 5, 0, 0, 0, 0)),
			impl(stateNone, day(time.March, 5), stats.Usage{}),
		},
		{
			"range/running", march2to4,
			engineer(func(r *RunFact) { r.EndedAt = time.Time{}; r.Usage = nil }),
			impl(stateRunning, stats.Date{}, stats.Usage{}),
		},
		{
			"negative_duration", nil,
			engineer(func(r *RunFact) { r.StartedAt = r.EndedAt.Add(time.Minute) }),
			impl(stateCounted, day(time.March, 2), stats.Usage{Tokens: amount.Tokens, Cost: amount.Cost, Runs: 1}),
		},
	}
	for _, c := range runs {
		t.Run(c.name, func(t *testing.T) {
			in := Input{Dates: c.dates, Now: base, Location: loc}
			got, ok := classify(&in, &c.run)
			if !ok {
				t.Fatalf("classify(%+v) = _, false, want true", c.run)
			}
			if got != c.want {
				t.Fatalf("classify(%+v)\n got %+v\nwant %+v", c.run, got, c.want)
			}
		})
	}

	t.Run("unknown_kind", func(t *testing.T) {
		in := Input{Now: base, Location: loc}
		r := ended("coordinator", base)
		if got, ok := classify(&in, &r); ok {
			t.Fatalf("classify(kind %q) = %+v, true, want false", r.Kind, got)
		}
	})

	now := local(time.March, 3, 12, 0, 0, 0)
	today := []struct {
		name  string
		now   time.Time
		dates *stats.DateRange
		want  bool
	}{
		{"today/nil_range", now, nil, true},
		{"today/inside", now, march2to4, true},
		{"today/on_last_day", now, &stats.DateRange{From: day(time.March, 1), To: day(time.March, 3)}, true},
		{"today/after_range", now, &stats.DateRange{From: day(time.March, 1), To: day(time.March, 2)}, false},
		{"today/before_range", now, &stats.DateRange{From: day(time.March, 4), To: day(time.March, 5)}, false},
		{
			"today/local_midnight_after_range",
			time.Date(2026, time.March, 3, 16, 0, 0, 0, time.UTC),
			&stats.DateRange{From: day(time.March, 1), To: day(time.March, 3)},
			false,
		},
	}
	for _, c := range today {
		t.Run(c.name, func(t *testing.T) {
			in := Input{Dates: c.dates, Now: c.now, Location: loc}
			if got := includesToday(&in); got != c.want {
				t.Fatalf("includesToday(now %v, range %+v) = %v, want %v", c.now, c.dates, got, c.want)
			}
		})
	}
}
