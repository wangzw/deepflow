package tally

import (
	"cmp"
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/stats"
)

// Compute returns the result of in.Scope over in.Dates, with the detail of the
// scope's kind set. Project lines, task rows and unit rows are in identifier
// order. The Provisional usage of Excluded.InProgress carries tokens and cost
// only. Compute does not modify in.
//
// The error wraps stats.ErrInvalid when the scope or the range fails validation
// or Location is nil; stats.ErrNotFound when the scope's project, task or unit
// is not among the facts or the item has the other kind; ErrInconsistent when a
// run of the scope has an unknown kind or names a project that is missing, when
// a run of a project, task or unit scope does not name an item of its project
// with the kind its session names (a unit for engineer and reviewer, a task for
// architect, none for the others), or when a unit's task is missing from the
// unit's project; and money.ErrOverflow when a cost sum overflows. No result
// comes with an error.
func Compute(in Input) (stats.Result, error) {
	if err := validate(&in); err != nil {
		return stats.Result{}, err
	}
	x := newIndex(&in)
	res := stats.Result{Scope: in.Scope}
	if in.Dates != nil {
		d := *in.Dates
		res.Dates = &d
	}
	var err error
	switch in.Scope.Kind {
	case stats.ScopeService:
		err = x.service(&res)
	case stats.ScopeProject:
		err = x.project(&res)
	case stats.ScopeTask:
		err = x.task(&res)
	case stats.ScopeUnit:
		err = x.unit(&res)
	}
	if err != nil {
		return stats.Result{}, err
	}
	return res, nil
}

func validate(in *Input) error {
	if err := in.Scope.Validate(); err != nil {
		return err
	}
	if in.Dates != nil {
		if err := in.Dates.Validate(); err != nil {
			return err
		}
	}
	if in.Location == nil {
		return fmt.Errorf("%w: no location", stats.ErrInvalid)
	}
	return nil
}

// index looks up the facts of one input. Its pointers point into the input,
// which is never written through them.
type index struct {
	in     *Input
	items  map[ids.ItemID]*ItemFact
	units  map[ids.ItemID][]*ItemFact
	byItem map[ids.ItemID][]*RunFact
}

func newIndex(in *Input) *index {
	x := &index{
		in:     in,
		items:  make(map[ids.ItemID]*ItemFact, len(in.Items)),
		units:  map[ids.ItemID][]*ItemFact{},
		byItem: map[ids.ItemID][]*RunFact{},
	}
	for i := range in.Items {
		it := &in.Items[i]
		x.items[it.ID] = it
		if it.Kind == ItemUnit {
			x.units[it.Task] = append(x.units[it.Task], it)
		}
	}
	for _, us := range x.units {
		slices.SortFunc(us, byID)
	}
	for i := range in.Runs {
		if r := &in.Runs[i]; r.Item != "" {
			x.byItem[r.Item] = append(x.byItem[r.Item], r)
		}
	}
	return x
}

func (x *index) service(res *stats.Result) error {
	projects := slices.Clone(x.in.Projects)
	slices.SortFunc(projects, func(a, b ProjectFact) int { return cmp.Compare(a.ID, b.ID) })
	d := &stats.ServiceDetail{}
	line := make(map[ids.ProjectID]int, len(projects))
	for _, p := range projects {
		line[p.ID] = len(d.Projects)
		d.Projects = append(d.Projects, stats.ProjectLine{Project: p.ID, Name: p.Name})
	}
	runs := make([]*RunFact, len(x.in.Runs))
	for i := range x.in.Runs {
		r := &x.in.Runs[i]
		if _, ok := line[r.Project]; !ok && !isGlobal(r) {
			return fmt.Errorf("%w: run %s names project %q", ErrInconsistent, r.ID, r.Project)
		}
		runs[i] = r
	}
	sum, err := summarize(x.in, runs)
	if err != nil {
		return err
	}
	for _, r := range runs {
		c, ok := counted(x.in, r)
		if !ok {
			continue
		}
		dst := &d.GlobalAssistant
		if !isGlobal(r) {
			dst = &d.Projects[line[r.Project]].Total
		}
		if *dst, err = dst.Add(c.usage); err != nil {
			return err
		}
	}
	res.Summary, res.Service = sum, d
	return nil
}

var partOrder = []stats.Part{stats.PartTasks, stats.PartJudgement, stats.PartAssistant}

func (x *index) project(res *stats.Result) error {
	p := x.in.Scope.Project
	if !slices.ContainsFunc(x.in.Projects, func(f ProjectFact) bool { return f.ID == p }) {
		return fmt.Errorf("%w: project %s", stats.ErrNotFound, p)
	}
	d := &stats.ProjectDetail{}
	var tasks []*ItemFact
	for i := range x.in.Items {
		it := &x.in.Items[i]
		if it.Project != p {
			continue
		}
		switch it.Kind {
		case ItemTask:
			tasks = append(tasks, it)
			if x.endedIn(it.EndedAt) {
				d.TasksEnded++
			}
		case ItemUnit:
			if t := x.items[it.Task]; t == nil || t.Kind != ItemTask || t.Project != p {
				return fmt.Errorf("%w: unit %s names task %q", ErrInconsistent, it.ID, it.Task)
			}
			if x.endedIn(it.EndedAt) {
				d.UnitsEnded++
			}
		}
	}
	var runs []*RunFact
	for i := range x.in.Runs {
		if r := &x.in.Runs[i]; r.Project == p {
			if err := x.checkItem(r); err != nil {
				return err
			}
			runs = append(runs, r)
		}
	}
	sum, err := summarize(x.in, runs)
	if err != nil {
		return err
	}
	var parts [3]struct {
		total stats.Usage
		cats  [numCategories]stats.Usage
	}
	for _, r := range runs {
		c, ok := counted(x.in, r)
		if !ok {
			continue
		}
		pu := &parts[slices.Index(partOrder, c.part)]
		i := categoryIndex(c.category)
		if pu.total, err = pu.total.Add(c.usage); err != nil {
			return err
		}
		if pu.cats[i], err = pu.cats[i].Add(c.usage); err != nil {
			return err
		}
	}
	for i, part := range partOrder {
		d.Parts = append(d.Parts, stats.PartUsage{Part: part, Usage: parts[i].total, Categories: categoryList(&parts[i].cats, sum.Total)})
	}
	if d.UnitsEnded > 0 {
		n := float64(d.UnitsEnded)
		d.AveragePerEndedUnit = &stats.Average{Tokens: float64(sum.Total.Tokens.Total()) / n, Cost: float64(sum.Total.Cost) / n}
	}
	slices.SortFunc(tasks, byID)
	for _, t := range tasks {
		td, err := x.taskDetail(t)
		if err != nil {
			return err
		}
		live := td.Summary.Excluded.InProgress
		if x.in.Dates == nil || td.Summary.Total.Runs > 0 || (live != nil && live.Runs > 0) || x.endedIn(t.EndedAt) {
			d.Tasks = append(d.Tasks, td)
		}
	}
	res.Summary, res.Project = sum, d
	return nil
}

func (x *index) task(res *stats.Result) error {
	t := x.items[x.in.Scope.Item]
	if t == nil || t.Kind != ItemTask {
		return fmt.Errorf("%w: task %s", stats.ErrNotFound, x.in.Scope.Item)
	}
	d, err := x.taskDetail(t)
	if err != nil {
		return err
	}
	res.Summary, res.Task = d.Summary, &d
	return nil
}

func (x *index) taskDetail(t *ItemFact) (stats.TaskDetail, error) {
	d := stats.TaskDetail{ID: t.ID, Title: t.Title, Status: t.Status, Origin: t.Origin}
	runs, err := x.runsOf(t)
	if err != nil {
		return stats.TaskDetail{}, err
	}
	for _, u := range x.units[t.ID] {
		if u.Project != t.Project {
			return stats.TaskDetail{}, fmt.Errorf("%w: unit %s is not in the project of its task %s", ErrInconsistent, u.ID, t.ID)
		}
		var ur []*RunFact
		if ur, err = x.runsOf(u); err != nil {
			return stats.TaskDetail{}, err
		}
		var total stats.Usage
		for _, r := range ur {
			if c, ok := counted(x.in, r); ok {
				if total, err = total.Add(c.usage); err != nil {
					return stats.TaskDetail{}, err
				}
			}
		}
		runs = append(runs, ur...)
		d.Units = append(d.Units, stats.UnitLine{ID: u.ID, Title: u.Title, Status: u.Status, Total: total, Rejections: u.Rejections})
		if !u.EndedAt.IsZero() {
			d.UnitsEnded++
		}
	}
	d.UnitsTotal = len(d.Units)
	if d.Summary, err = summarize(x.in, runs); err != nil {
		return stats.TaskDetail{}, err
	}
	return d, nil
}

func (x *index) unit(res *stats.Result) error {
	u := x.items[x.in.Scope.Item]
	if u == nil || u.Kind != ItemUnit {
		return fmt.Errorf("%w: unit %s", stats.ErrNotFound, x.in.Scope.Item)
	}
	runs, err := x.runsOf(u)
	if err != nil {
		return err
	}
	sum, err := summarize(x.in, runs)
	if err != nil {
		return err
	}
	d := &stats.UnitDetail{ID: u.ID, Title: u.Title, Status: u.Status, Summary: sum, Rejections: u.Rejections}
	split := stats.Split{Complete: true}
	for _, r := range runs {
		c, ok := counted(x.in, r)
		if !ok {
			continue
		}
		if r.Kind == KindEngineer {
			d.EngineerRuns++
			if r.WithoutValidResult {
				d.EngineerRunsWithoutResult++
			}
		}
		main, sub := c.usage, stats.Usage{}
		switch {
		case r.Usage == nil:
		case r.Subagents == nil || exceeds(r.Subagents, r.Usage):
			split.Complete = false
		default:
			sub = stats.Usage{Tokens: r.Subagents.Tokens, Cost: r.Subagents.Cost}
			main.Tokens = minus(main.Tokens, sub.Tokens)
			main.Cost -= sub.Cost
		}
		if split.Main, err = split.Main.Add(main); err != nil {
			return err
		}
		if split.Subagents, err = split.Subagents.Add(sub); err != nil {
			return err
		}
	}
	if sum.Total.Runs > 0 {
		d.Split = &split
	}
	res.Summary, res.Unit = sum, d
	return nil
}

// runsOf returns the runs that name it, in a new slice, after checking their
// references.
func (x *index) runsOf(it *ItemFact) ([]*RunFact, error) {
	runs := slices.Clone(x.byItem[it.ID])
	for _, r := range runs {
		if err := x.checkItem(r); err != nil {
			return nil, err
		}
	}
	return runs, nil
}

// checkItem requires the item r names to exist in r's project with the kind
// r's session names, and r to name none when its session names none. A run
// that passes and names an item has a known kind.
func (x *index) checkItem(r *RunFact) error {
	want := itemKindOf(r.Kind)
	if want == "" && r.Item == "" {
		return nil
	}
	if it := x.items[r.Item]; want != "" && it != nil && it.Kind == want && it.Project == r.Project {
		return nil
	}
	return fmt.Errorf("%w: run %s of kind %q in project %q names item %q", ErrInconsistent, r.ID, r.Kind, r.Project, r.Item)
}

func itemKindOf(k SessionKind) ItemKind {
	switch k {
	case KindEngineer, KindReviewer:
		return ItemUnit
	case KindArchitect:
		return ItemTask
	}
	return ""
}

// counted classifies r and reports whether it is counted. r's kind must be
// known: summarize or checkItem has accepted r.
func counted(in *Input, r *RunFact) (classified, bool) {
	c, _ := classify(in, r)
	return c, c.state == stateCounted
}

func (x *index) endedIn(t time.Time) bool {
	return !t.IsZero() && inRange(dateIn(t, x.in.Location), x.in.Dates)
}

func isGlobal(r *RunFact) bool { return r.Kind == KindAssistant && r.Project == "" }

func byID(a, b *ItemFact) int { return cmp.Compare(a.ID, b.ID) }

func exceeds(a, b *Amount) bool {
	return a.Tokens.Input > b.Tokens.Input || a.Tokens.Output > b.Tokens.Output ||
		a.Tokens.CacheRead > b.Tokens.CacheRead || a.Tokens.CacheWrite > b.Tokens.CacheWrite ||
		a.Cost > b.Cost
}

func minus(a, b stats.TokenCounts) stats.TokenCounts {
	return stats.TokenCounts{
		Input:      a.Input - b.Input,
		Output:     a.Output - b.Output,
		CacheRead:  a.CacheRead - b.CacheRead,
		CacheWrite: a.CacheWrite - b.CacheWrite,
	}
}
