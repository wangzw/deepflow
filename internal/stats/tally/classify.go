package tally

import (
	"time"

	"github.com/wangzw/deepflow/internal/stats"
)

// runState is where a run stands for one input.
type runState int

const (
	// stateNone is a run that ended as not started, or finished outside the
	// date range.
	stateNone runState = iota
	stateCounted
	stateRunning
)

// classified is one run as an input sees it. part is empty for the global
// assistant, which belongs to no project. date is set for every finished run
// that started; usage is set for counted runs only.
type classified struct {
	state    runState
	category stats.Category
	part     stats.Part
	date     stats.Date
	usage    stats.Usage
}

// classify places r for in, whose Location must not be nil. It returns false
// when r.Kind is not one of the session kinds.
func classify(in *Input, r *RunFact) (classified, bool) {
	category, part, ok := place(r)
	if !ok {
		return classified{}, false
	}
	c := classified{category: category, part: part}
	switch {
	case r.NotStarted:
	case r.EndedAt.IsZero():
		c.state = stateRunning
	default:
		c.date = dateIn(r.EndedAt, in.Location)
		if inRange(c.date, in.Dates) {
			c.state = stateCounted
			c.usage = runUsage(r)
		}
	}
	return c, true
}

func place(r *RunFact) (stats.Category, stats.Part, bool) {
	switch r.Kind {
	case KindEngineer:
		return stats.CategoryImplementation, stats.PartTasks, true
	case KindReviewer:
		return stats.CategoryReview, stats.PartTasks, true
	case KindArchitect:
		return stats.CategoryArchitect, stats.PartTasks, true
	case KindTriager, KindDispatcher:
		return stats.CategoryCoordination, stats.PartJudgement, true
	case KindAssistant:
		if r.Project == "" {
			return stats.CategoryCoordination, "", true
		}
		return stats.CategoryCoordination, stats.PartAssistant, true
	}
	return "", "", false
}

func runUsage(r *RunFact) stats.Usage {
	u := stats.Usage{Runs: 1, Duration: max(r.EndedAt.Sub(r.StartedAt), 0)}
	if r.Usage != nil {
		u.Tokens = r.Usage.Tokens
		u.Cost = r.Usage.Cost
	}
	return u
}

func dateIn(t time.Time, loc *time.Location) stats.Date {
	t = t.In(loc)
	return stats.Date{Year: t.Year(), Month: t.Month(), Day: t.Day()}
}

func inRange(d stats.Date, r *stats.DateRange) bool {
	return r == nil || (!d.Before(r.From) && !r.To.Before(d))
}

func includesToday(in *Input) bool {
	return inRange(dateIn(in.Now, in.Location), in.Dates)
}
