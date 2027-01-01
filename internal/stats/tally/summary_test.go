package tally

import (
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/stats"
)

var testLoc = time.FixedZone("UTC+8", 8*60*60)

func localTime(m time.Month, d, h int) time.Time {
	return time.Date(2026, m, d, h, 0, 0, 0, testLoc)
}

func amt(n int64) *Amount {
	return &Amount{Tokens: stats.TokenCounts{Input: n, Output: n}, Cost: money.MicroUSD(n * 10)}
}

func finished(kind SessionKind, day, hour int, a *Amount) *RunFact {
	return &RunFact{
		ID: "R", Kind: kind, Project: "P",
		StartedAt: localTime(time.March, day, hour-1), EndedAt: localTime(time.March, day, hour), Usage: a,
	}
}

func running(kind SessionKind, prov *Amount) *RunFact {
	return &RunFact{ID: "R", Kind: kind, Project: "P", StartedAt: localTime(time.March, 2, 8), Provisional: prov}
}

func walkthroughInput(dates *stats.DateRange) (*Input, []*RunFact) {
	in := &Input{Dates: dates, Now: localTime(time.March, 2, 12), Location: testLoc}
	e1 := finished(KindEngineer, 1, 11, amt(5))
	e1.Backfilled = true
	e1.WithoutValidResult = true
	runs := []*RunFact{
		finished(KindArchitect, 1, 9, amt(1)),
		finished(KindDispatcher, 1, 10, amt(2)),
		e1,
		finished(KindEngineer, 2, 9, amt(6)),
		finished(KindReviewer, 2, 10, amt(7)),
		finished(KindAssistant, 2, 11, amt(8)),
		func() *RunFact { r := finished(KindAssistant, 2, 11, amt(9)); r.Project = ""; return r }(),
		running(KindEngineer, amt(3)),
	}
	return in, runs
}

func usageOf(n int64, runs int64) stats.Usage {
	return stats.Usage{
		Tokens: stats.TokenCounts{Input: n, Output: n}, Cost: money.MicroUSD(n * 10),
		Runs: runs, Duration: time.Duration(runs) * time.Hour,
	}
}

func catUsage(u [4]stats.Usage, denom stats.Usage) []stats.CategoryUsage {
	a := u
	return categoryList(&a, denom)
}

func TestSummarize(t *testing.T) {
	t.Run("walkthrough", func(t *testing.T) {
		in, runs := walkthroughInput(nil)
		got, err := summarize(in, runs)
		if err != nil {
			t.Fatal(err)
		}
		total := usageOf(1+2+5+6+7+8+9, 7)
		d1 := [4]stats.Usage{usageOf(5, 1), {}, usageOf(1, 1), usageOf(2, 1)}
		d2 := [4]stats.Usage{usageOf(6, 1), usageOf(7, 1), {}, usageOf(17, 2)}
		want := stats.Summary{
			Total:      total,
			Categories: catUsage([4]stats.Usage{usageOf(11, 2), usageOf(7, 1), usageOf(1, 1), usageOf(19, 3)}, total),
			Days: []stats.DayUsage{
				{Date: stats.Date{Year: 2026, Month: time.March, Day: 1}, Categories: catUsage(d1, total)},
				{Date: stats.Date{Year: 2026, Month: time.March, Day: 2}, Categories: catUsage(d2, total)},
			},
			Excluded: stats.Excluded{
				InProgress: &stats.InProgress{Runs: 1, Provisional: stats.Usage{Tokens: amt(3).Tokens, Cost: amt(3).Cost}},
				BackFilled: 1,
			},
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("summary:\n got %+v\nwant %+v", got, want)
		}
	})
	t.Run("empty", func(t *testing.T) {
		in, _ := walkthroughInput(nil)
		got, err := summarize(in, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !got.Total.IsZero() || len(got.Days) != 0 || len(got.Categories) != 4 {
			t.Fatalf("got %+v", got)
		}
		for i, c := range got.Categories {
			if c.Category != stats.Categories()[i] || !c.Usage.IsZero() || c.Share != (stats.Share{}) {
				t.Errorf("category %d: %+v", i, c)
			}
		}
	})
	t.Run("shares", func(t *testing.T) {
		in, runs := walkthroughInput(nil)
		got, err := summarize(in, runs)
		if err != nil {
			t.Fatal(err)
		}
		var tok, cost float64
		for _, c := range got.Categories {
			tok += c.Share.Tokens
			cost += c.Share.Cost
		}
		if math.Abs(tok-1) > 1e-9 || math.Abs(cost-1) > 1e-9 {
			t.Errorf("category shares sum to %v and %v", tok, cost)
		}
		tok, cost = 0, 0
		for _, d := range got.Days {
			for _, c := range d.Categories {
				tok += c.Share.Tokens
				cost += c.Share.Cost
			}
		}
		if math.Abs(tok-1) > 1e-9 || math.Abs(cost-1) > 1e-9 {
			t.Errorf("day shares sum to %v and %v", tok, cost)
		}
	})
	t.Run("zero_denominator", func(t *testing.T) {
		in, _ := walkthroughInput(nil)
		got, err := summarize(in, []*RunFact{finished(KindEngineer, 1, 9, nil)})
		if err != nil {
			t.Fatal(err)
		}
		if got.Total.Runs != 1 || got.Categories[0].Share != (stats.Share{}) {
			t.Errorf("got %+v", got)
		}
	})
	t.Run("running_only_day_absent", func(t *testing.T) {
		in, _ := walkthroughInput(nil)
		got, err := summarize(in, []*RunFact{running(KindEngineer, amt(3))})
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Days) != 0 || !got.Total.IsZero() {
			t.Errorf("got %+v", got)
		}
	})
	t.Run("unknown_kind", func(t *testing.T) {
		in, _ := walkthroughInput(nil)
		if _, err := summarize(in, []*RunFact{finished("x", 1, 9, nil)}); !errors.Is(err, ErrInconsistent) {
			t.Errorf("err = %v", err)
		}
	})
}

func TestExcludedRuns(t *testing.T) {
	day := func(d int) stats.Date { return stats.Date{Year: 2026, Month: time.March, Day: d} }
	excluded := func(t *testing.T, dates *stats.DateRange, runs ...*RunFact) stats.Excluded {
		t.Helper()
		in, _ := walkthroughInput(dates)
		got, err := summarize(in, runs)
		if err != nil {
			t.Fatal(err)
		}
		return got.Excluded
	}
	t.Run("nil_range_lists_running", func(t *testing.T) {
		got := excluded(t, nil, running(KindEngineer, amt(3)), running(KindReviewer, amt(4)))
		want := &stats.InProgress{Runs: 2, Provisional: stats.Usage{Tokens: amt(7).Tokens, Cost: amt(7).Cost}}
		if !reflect.DeepEqual(got.InProgress, want) {
			t.Errorf("got %+v want %+v", got.InProgress, want)
		}
	})
	t.Run("range_with_today", func(t *testing.T) {
		if got := excluded(t, &stats.DateRange{From: day(1), To: day(2)}, running(KindEngineer, amt(3))); got.InProgress == nil || got.InProgress.Runs != 1 {
			t.Errorf("got %+v", got.InProgress)
		}
	})
	t.Run("range_without_today", func(t *testing.T) {
		if got := excluded(t, &stats.DateRange{From: day(1), To: day(1)}, running(KindEngineer, amt(3))); got.InProgress != nil {
			t.Errorf("got %+v", got.InProgress)
		}
	})
	t.Run("running_without_provisional", func(t *testing.T) {
		got := excluded(t, nil, running(KindEngineer, nil))
		if got.InProgress == nil || got.InProgress.Runs != 1 || !got.InProgress.Provisional.IsZero() {
			t.Errorf("got %+v", got.InProgress)
		}
	})
	t.Run("finished_kinds", func(t *testing.T) {
		backfilled := finished(KindEngineer, 1, 9, amt(1))
		backfilled.Backfilled = true
		noCost := finished(KindEngineer, 1, 9, amt(1))
		noCost.NoCost = true
		noUsage := finished(KindEngineer, 1, 9, nil)
		noUsageNoCost := finished(KindEngineer, 1, 9, nil)
		noUsageNoCost.NoCost = true
		ordinary := finished(KindEngineer, 1, 9, amt(1))
		got := excluded(t, nil, backfilled, noCost, noUsage, noUsageNoCost, ordinary)
		want := stats.Excluded{InProgress: &stats.InProgress{}, WithoutUsage: 2, BackFilled: 1, NoCost: 1}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("got %+v want %+v", got, want)
		}
	})
	t.Run("not_started_nowhere", func(t *testing.T) {
		a := running(KindEngineer, amt(3))
		a.NotStarted = true
		b := finished(KindEngineer, 1, 9, nil)
		b.NotStarted = true
		b.Backfilled = true
		c := finished(KindEngineer, 1, 9, nil)
		c.NotStarted = true
		in, _ := walkthroughInput(nil)
		s, err := summarize(in, []*RunFact{a, b, c})
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(s.Excluded, stats.Excluded{InProgress: &stats.InProgress{}}) || !s.Total.IsZero() {
			t.Errorf("got %+v", s)
		}
	})
}

func TestSummarizeOverflow(t *testing.T) {
	in, _ := walkthroughInput(nil)
	big := &Amount{Cost: math.MaxInt64 - 1}
	_, err := summarize(in, []*RunFact{finished(KindEngineer, 1, 9, big), finished(KindReviewer, 1, 10, big)})
	if !errors.Is(err, money.ErrOverflow) {
		t.Fatalf("err = %v", err)
	}
	p := &Amount{Cost: math.MaxInt64 - 1}
	_, err = summarize(in, []*RunFact{running(KindEngineer, p), running(KindEngineer, p)})
	if !errors.Is(err, money.ErrOverflow) {
		t.Fatalf("provisional err = %v", err)
	}
}
