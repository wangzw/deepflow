package tally

import (
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/stats"
)

// summarize builds the summary of runs for in. Running runs add only to
// Excluded; finished runs outside the range and runs that ended as not
// started count nowhere.
func summarize(in *Input, runs []*RunFact) (stats.Summary, error) {
	var (
		total   stats.Usage
		byCat   [numCategories]stats.Usage
		byDay   = map[stats.Date]*[numCategories]stats.Usage{}
		ex      stats.Excluded
		running stats.InProgress
	)
	for _, r := range runs {
		c, ok := classify(in, r)
		if !ok {
			return stats.Summary{}, fmt.Errorf("%w: run %s has kind %q", ErrInconsistent, r.ID, r.Kind)
		}
		switch c.state {
		case stateRunning:
			running.Runs++
			if r.Provisional != nil {
				p, err := running.Provisional.Add(stats.Usage{Tokens: r.Provisional.Tokens, Cost: r.Provisional.Cost})
				if err != nil {
					return stats.Summary{}, err
				}
				running.Provisional = p
			}
		case stateCounted:
			i := categoryIndex(c.category)
			var err error
			if total, err = total.Add(c.usage); err != nil {
				return stats.Summary{}, err
			}
			if byCat[i], err = byCat[i].Add(c.usage); err != nil {
				return stats.Summary{}, err
			}
			day := byDay[c.date]
			if day == nil {
				day = new([numCategories]stats.Usage)
				byDay[c.date] = day
			}
			if day[i], err = day[i].Add(c.usage); err != nil {
				return stats.Summary{}, err
			}
			switch {
			case r.Usage == nil:
				ex.WithoutUsage++
			case r.Backfilled:
				ex.BackFilled++
			}
			if r.Usage != nil && r.NoCost {
				ex.NoCost++
			}
		}
	}
	if includesToday(in) {
		ex.InProgress = &running
	}
	dates := make([]stats.Date, 0, len(byDay))
	for d := range byDay {
		dates = append(dates, d)
	}
	slices.SortFunc(dates, func(a, b stats.Date) int {
		switch {
		case a.Before(b):
			return -1
		case b.Before(a):
			return 1
		}
		return 0
	})
	s := stats.Summary{Total: total, Categories: categoryList(&byCat, total), Excluded: ex}
	for _, d := range dates {
		s.Days = append(s.Days, stats.DayUsage{Date: d, Categories: categoryList(byDay[d], total)})
	}
	return s, nil
}

const numCategories = 4

// categoryIndex is the position of c in stats.Categories().
func categoryIndex(c stats.Category) int {
	return slices.Index(stats.Categories(), c)
}

// categoryList lists all four categories with their shares of denom.
func categoryList(u *[numCategories]stats.Usage, denom stats.Usage) []stats.CategoryUsage {
	cats := stats.Categories()
	out := make([]stats.CategoryUsage, len(cats))
	for i, c := range cats {
		out[i] = stats.CategoryUsage{Category: c, Usage: u[i], Share: share(u[i], denom)}
	}
	return out
}

func share(u, denom stats.Usage) stats.Share {
	var s stats.Share
	if t := denom.Tokens.Total(); t != 0 {
		s.Tokens = float64(u.Tokens.Total()) / float64(t)
	}
	if denom.Cost != 0 {
		s.Cost = float64(u.Cost) / float64(denom.Cost)
	}
	return s
}
