package tally

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/stats"
)

var propertySeeds = []uint64{1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144, 233}

// world is a set of randomly generated facts without a scope or a range.
type world struct {
	seed  uint64
	in    Input
	units map[ids.ItemID][]ids.ItemID
}

func localMidnight(day int) time.Time {
	return time.Date(2026, time.March, day, 0, 0, 0, 0, testLoc)
}

func randomAmount(rg *rand.Rand) *Amount {
	return &Amount{
		Tokens: stats.TokenCounts{
			Input:      rg.Int64N(1000),
			Output:     rg.Int64N(1000),
			CacheRead:  rg.Int64N(1000),
			CacheWrite: rg.Int64N(1000),
		},
		Cost: money.MicroUSD(rg.Int64N(100000)),
	}
}

// randomRun makes a run of the given kind, ending on a random local day of
// March 1 to 5, often at or just before a local midnight.
func randomRun(rg *rand.Rand, n *int, kind SessionKind, project ids.ProjectID, item ids.ItemID) RunFact {
	*n++
	r := RunFact{ID: ids.RunID(fmt.Sprintf("R%04d", *n)), Kind: kind, Project: project, Item: item}
	r.StartedAt = localMidnight(1).Add(time.Duration(rg.IntN(5*24*60)) * time.Minute)
	length := time.Duration(rg.IntN(6*60)) * time.Minute
	if rg.IntN(20) == 0 {
		length = -length
	}
	end := r.StartedAt.Add(length)
	switch rg.IntN(6) {
	case 0:
		end = localMidnight(2 + rg.IntN(4))
	case 1:
		end = localMidnight(2 + rg.IntN(4)).Add(-time.Nanosecond)
	}
	switch x := rg.IntN(16); {
	case x < 2:
		r.NotStarted = true
		if x == 0 {
			r.EndedAt = end
		}
	case x < 4:
		if rg.IntN(2) == 0 {
			r.Provisional = randomAmount(rg)
		}
	default:
		r.EndedAt = end
		r.WithoutValidResult = rg.IntN(5) == 0
		if rg.IntN(6) != 0 {
			r.Usage = randomAmount(rg)
			r.Backfilled = rg.IntN(6) == 0
			r.NoCost = rg.IntN(8) == 0
		}
		if kind == KindEngineer && r.Usage != nil && rg.IntN(3) != 0 {
			r.Subagents = randomAmount(rg)
			if rg.IntN(2) == 0 {
				r.Subagents.Tokens = stats.TokenCounts{Input: rg.Int64N(r.Usage.Tokens.Input + 1)}
				r.Subagents.Cost = money.MicroUSD(rg.Int64N(int64(r.Usage.Cost) + 1))
			}
		}
	}
	return r
}

func newWorld(seed uint64) *world {
	rg := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	w := &world{seed: seed, units: map[ids.ItemID][]ids.ItemID{}}
	w.in = Input{Now: localMidnight(4).Add(12 * time.Hour), Location: testLoc}
	n := 0
	item := 0
	add := func(r RunFact) { w.in.Runs = append(w.in.Runs, r) }
	for p := 1; p <= 3; p++ {
		pid := ids.ProjectID(fmt.Sprintf("P%d", p))
		w.in.Projects = append(w.in.Projects, ProjectFact{ID: pid, Name: "project " + string(pid)})
		for range rg.IntN(4) {
			item++
			tid := ids.ItemID(fmt.Sprintf("I%03d", item))
			task := ItemFact{ID: tid, Kind: ItemTask, Project: pid, Title: "task " + string(tid), Status: "open"}
			if rg.IntN(3) == 0 {
				task.EndedAt = localMidnight(1).Add(time.Duration(rg.IntN(5*24*60)) * time.Minute)
			}
			w.in.Items = append(w.in.Items, task)
			for range rg.IntN(3) {
				add(randomRun(rg, &n, KindArchitect, pid, tid))
			}
			for range rg.IntN(4) {
				item++
				uid := ids.ItemID(fmt.Sprintf("I%03d", item))
				unit := ItemFact{ID: uid, Kind: ItemUnit, Project: pid, Task: tid, Title: "unit " + string(uid), Status: "open", Rejections: rg.IntN(3)}
				if rg.IntN(2) == 0 {
					unit.EndedAt = localMidnight(1).Add(time.Duration(rg.IntN(5*24*60)) * time.Minute)
				}
				w.in.Items = append(w.in.Items, unit)
				w.units[tid] = append(w.units[tid], uid)
				for range rg.IntN(5) {
					add(randomRun(rg, &n, KindEngineer, pid, uid))
				}
				for range rg.IntN(4) {
					add(randomRun(rg, &n, KindReviewer, pid, uid))
				}
			}
		}
		for range rg.IntN(4) {
			add(randomRun(rg, &n, []SessionKind{KindTriager, KindDispatcher, KindAssistant}[rg.IntN(3)], pid, ""))
		}
	}
	for range 1 + rg.IntN(3) {
		add(randomRun(rg, &n, KindAssistant, "", ""))
	}
	return w
}

// propertyRanges are the ranges every scope is computed with; today is March 4.
var propertyRanges = []*stats.DateRange{nil, rng(2, 3), rng(1, 1), rng(4, 5)}

func rangeName(d *stats.DateRange) string {
	if d == nil {
		return "no range"
	}
	return fmt.Sprintf("March %d to %d", d.From.Day, d.To.Day)
}

func (w *world) scopes() []stats.Scope {
	scopes := []stats.Scope{{Kind: stats.ScopeService}}
	for _, p := range w.in.Projects {
		scopes = append(scopes, stats.Scope{Kind: stats.ScopeProject, Project: p.ID})
	}
	for _, it := range w.in.Items {
		k := stats.ScopeTask
		if it.Kind == ItemUnit {
			k = stats.ScopeUnit
		}
		scopes = append(scopes, stats.Scope{Kind: k, Item: it.ID})
	}
	return scopes
}

func (w *world) compute(in Input, scope stats.Scope, dates *stats.DateRange) (stats.Result, error) {
	in.Scope, in.Dates = scope, dates
	return Compute(in)
}

func (w *world) label(scope stats.Scope, dates *stats.DateRange) string {
	return fmt.Sprintf("seed %d, scope %s %s%s, %s", w.seed, scope.Kind, scope.Project, scope.Item, rangeName(dates))
}

// expected sums, without going through classify, the runs that ended on a
// local day inside dates.
func (w *world) expected(scope stats.Scope, dates *stats.DateRange, keep func(*RunFact) bool) stats.Usage {
	var u stats.Usage
	for i := range w.in.Runs {
		r := &w.in.Runs[i]
		if !keep(r) || r.NotStarted || r.EndedAt.IsZero() {
			continue
		}
		e := r.EndedAt.In(testLoc)
		key := e.Year()*10000 + int(e.Month())*100 + e.Day()
		if dates != nil && (key < dateKey(dates.From) || key > dateKey(dates.To)) {
			continue
		}
		u.Runs++
		u.Duration += max(r.EndedAt.Sub(r.StartedAt), 0)
		if r.Usage != nil {
			u.Tokens.Input += r.Usage.Tokens.Input
			u.Tokens.Output += r.Usage.Tokens.Output
			u.Tokens.CacheRead += r.Usage.Tokens.CacheRead
			u.Tokens.CacheWrite += r.Usage.Tokens.CacheWrite
			u.Cost += r.Usage.Cost
		}
	}
	return u
}

func dateKey(d stats.Date) int { return d.Year*10000 + int(d.Month)*100 + d.Day }

// runsOfScope says which runs belong to scope.
func (w *world) runsOfScope(scope stats.Scope) func(*RunFact) bool {
	switch scope.Kind {
	case stats.ScopeProject:
		return func(r *RunFact) bool { return r.Project == scope.Project }
	case stats.ScopeTask:
		return func(r *RunFact) bool {
			return r.Item == scope.Item || slices.Contains(w.units[scope.Item], r.Item)
		}
	case stats.ScopeUnit:
		return func(r *RunFact) bool { return r.Item == scope.Item }
	}
	return func(*RunFact) bool { return true }
}

func sum(us ...stats.Usage) (stats.Usage, error) {
	var total stats.Usage
	for _, u := range us {
		var err error
		if total, err = total.Add(u); err != nil {
			return stats.Usage{}, err
		}
	}
	return total, nil
}

// addsTo fails unless the usages add up to want.
func addsTo(what string, want stats.Usage, us ...stats.Usage) error {
	total, err := sum(us...)
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	if total != want {
		return fmt.Errorf("%s add up to %+v, expected %+v", what, total, want)
	}
	return nil
}

func categoriesSum(cs []stats.CategoryUsage) (stats.Usage, error) {
	us := make([]stats.Usage, len(cs))
	for i, c := range cs {
		us[i] = c.Usage
	}
	return sum(us...)
}

// checkSummary reports how the categories and the days of s fail to add up to
// its total.
func checkSummary(s stats.Summary) error {
	if len(s.Categories) != numCategories {
		return fmt.Errorf("%d categories", len(s.Categories))
	}
	cats, err := categoriesSum(s.Categories)
	if err != nil {
		return err
	}
	if cats != s.Total {
		return fmt.Errorf("categories add up to %+v, total is %+v", cats, s.Total)
	}
	days := make([]stats.Usage, 0, len(s.Days))
	for _, d := range s.Days {
		if len(d.Categories) != numCategories {
			return fmt.Errorf("day %v has %d categories", d.Date, len(d.Categories))
		}
		u, cerr := categoriesSum(d.Categories)
		if cerr != nil {
			return cerr
		}
		days = append(days, u)
	}
	byDay, err := sum(days...)
	if err != nil {
		return err
	}
	if byDay != s.Total {
		return fmt.Errorf("days add up to %+v, total is %+v", byDay, s.Total)
	}
	return nil
}

func TestUsageProperties(t *testing.T) {
	t.Run("adds_up", func(t *testing.T) {
		for _, seed := range propertySeeds {
			w := newWorld(seed)
			for _, dates := range propertyRanges {
				for _, scope := range w.scopes() {
					res, err := w.compute(w.in, scope, dates)
					if err != nil {
						t.Fatalf("%s: Compute: %v", w.label(scope, dates), err)
					}
					if err := w.checkAdds(scope, dates, res); err != nil {
						t.Errorf("%s: %v", w.label(scope, dates), err)
					}
				}
			}
		}
	})

	t.Run("counted_once", func(t *testing.T) {
		var runs int64
		for _, seed := range propertySeeds {
			w := newWorld(seed)
			for _, dates := range propertyRanges {
				for _, scope := range w.scopes() {
					res, err := w.compute(w.in, scope, dates)
					if err != nil {
						t.Fatalf("%s: Compute: %v", w.label(scope, dates), err)
					}
					want := w.expected(scope, dates, w.runsOfScope(scope))
					if res.Summary.Total != want {
						t.Errorf("%s: total is %+v, the runs give %+v", w.label(scope, dates), res.Summary.Total, want)
					}
					runs += want.Runs
				}
			}
		}
		if runs == 0 {
			t.Error("the generated facts have no counted run")
		}
	})

	t.Run("order_independent", func(t *testing.T) {
		for _, seed := range propertySeeds {
			w := newWorld(seed)
			rg := rand.New(rand.NewPCG(seed, 7))
			shuffled := w.in
			shuffled.Projects = slices.Clone(w.in.Projects)
			shuffled.Items = slices.Clone(w.in.Items)
			shuffled.Runs = slices.Clone(w.in.Runs)
			rg.Shuffle(len(shuffled.Projects), func(i, j int) {
				shuffled.Projects[i], shuffled.Projects[j] = shuffled.Projects[j], shuffled.Projects[i]
			})
			rg.Shuffle(len(shuffled.Items), func(i, j int) { shuffled.Items[i], shuffled.Items[j] = shuffled.Items[j], shuffled.Items[i] })
			rg.Shuffle(len(shuffled.Runs), func(i, j int) { shuffled.Runs[i], shuffled.Runs[j] = shuffled.Runs[j], shuffled.Runs[i] })
			for _, dates := range propertyRanges {
				for _, scope := range w.scopes() {
					a, err := w.compute(w.in, scope, dates)
					if err != nil {
						t.Fatalf("%s: Compute: %v", w.label(scope, dates), err)
					}
					b, err := w.compute(shuffled, scope, dates)
					if err != nil {
						t.Fatalf("%s: Compute shuffled: %v", w.label(scope, dates), err)
					}
					if !reflect.DeepEqual(a, b) {
						t.Errorf("%s: shuffled facts give a different result", w.label(scope, dates))
					}
				}
			}
		}
	})
}

// checkAdds checks the levels of one result: categories and days against the
// total, and the scope's own split into lines, parts, units or runs.
func (w *world) checkAdds(scope stats.Scope, dates *stats.DateRange, res stats.Result) error {
	if err := checkSummary(res.Summary); err != nil {
		return fmt.Errorf("summary: %w", err)
	}
	total := res.Summary.Total
	switch scope.Kind {
	case stats.ScopeService:
		us := []stats.Usage{res.Service.GlobalAssistant}
		for _, p := range res.Service.Projects {
			us = append(us, p.Total)
		}
		return addsTo("project lines and the global assistant", total, us...)
	case stats.ScopeProject:
		d := res.Project
		us := make([]stats.Usage, len(d.Parts))
		for i, p := range d.Parts {
			us[i] = p.Usage
			cats, err := categoriesSum(p.Categories)
			if err != nil {
				return err
			}
			if err := addsTo("categories of part "+string(p.Part), p.Usage, cats); err != nil {
				return err
			}
		}
		if err := addsTo("parts", total, us...); err != nil {
			return err
		}
		tasks := make([]stats.Usage, len(d.Tasks))
		for i, td := range d.Tasks {
			tasks[i] = td.Summary.Total
			if err := checkSummary(td.Summary); err != nil {
				return fmt.Errorf("task %s: %w", td.ID, err)
			}
		}
		return addsTo("tasks", d.Parts[0].Usage, tasks...)
	case stats.ScopeTask:
		us := []stats.Usage{w.expected(scope, dates, func(r *RunFact) bool { return r.Item == scope.Item })}
		for _, u := range res.Task.Units {
			us = append(us, u.Total)
		}
		return addsTo("architect runs and units", total, us...)
	case stats.ScopeUnit:
		s := res.Unit.Split
		if s == nil {
			if total.Runs != 0 {
				return fmt.Errorf("no split with %d runs", total.Runs)
			}
			return nil
		}
		return addsTo("main and subagents", total, s.Main, s.Subagents)
	}
	return nil
}
