package dashboard

import (
	"cmp"
	"context"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// UsageQuery asks for the usage of the local days From to To, both included,
// of Project, or of all projects when Project is empty.
type UsageQuery struct {
	Project ids.ProjectID
	From    Date
	To      Date
}

// UsageUnitFact is the usage of one unit; Title is the ledger's title as stats
// knows it.
type UsageUnitFact struct {
	ID    ids.ItemID
	Title string
	Total Usage
}

// UsageTaskFact is the usage of one task and of its units.
type UsageTaskFact struct {
	ID         ids.ItemID
	Title      string
	Total      Usage
	UnitsTotal int
	UnitsEnded int
	Units      []UsageUnitFact
}

// UsageProjectFact is the usage of one project by part, with the tasks that
// ended in the range. Its members mean what the members of ProjectUsage mean.
type UsageProjectFact struct {
	Parts               []PartUsage
	TasksEnded          int
	UnitsEnded          int
	AveragePerEndedUnit *AverageUsage
	Tasks               []UsageTaskFact
}

// UsageFact is the usage of one range. Exactly one of Service and Project is
// set: Service for a query without a project, Project for one with a project.
// Summary, Service and the members of Project other than Tasks are shown as
// they are; the reader adds nothing up.
type UsageFact struct {
	Summary UsageSummary
	Service *ServiceUsage
	Project *UsageProjectFact
}

// UsageStats is the source of the usage totals. It takes the tenant from ctx,
// reads in tx or, when tx is nil, in a read-only transaction of its own, keeps
// no state per connection and is safe for concurrent use.
type UsageStats interface {
	// Usage returns the usage of q's range, whose totals, shares and
	// attribution to categories and parts are stats' own.
	Usage(ctx context.Context, tx *gorm.DB, q UsageQuery) (UsageFact, error)
}

// UsageFlow gives the status text flow has for tasks and units.
type UsageFlow interface {
	// Statuses returns the status of each of items that flow knows: a task's
	// text, a unit's UnitStatus value. Items flow does not know are left out.
	Statuses(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID]string, error)
}

// UsageOptions holds what NewUsageReader needs; every member but Location is
// required. DB is the handle a read opens its transaction on when it gets
// none. Location is the zone of the days in the block, time.Local when nil.
// Items labels the tasks and units.
type UsageOptions struct {
	DB       *gorm.DB
	Location *time.Location
	Stats    UsageStats
	Flow     UsageFlow
	Items    ItemLookup
}

type usageReader struct {
	opts UsageOptions
}

// NewUsageReader returns the reader of the usage block, or an error naming
// every missing member of opts.
func NewUsageReader(opts UsageOptions) (BlockReader, error) {
	var problems []string
	for _, m := range []struct {
		name    string
		missing bool
	}{
		{"DB", opts.DB == nil},
		{"Stats", opts.Stats == nil},
		{"Flow", opts.Flow == nil},
		{"Items", opts.Items == nil},
	} {
		if m.missing {
			problems = append(problems, "nil "+m.name)
		}
	}
	if err := joinProblems("dashboard: usage reader", problems); err != nil {
		return nil, err
	}
	if opts.Location == nil {
		opts.Location = time.Local
	}
	return &usageReader{opts: opts}, nil
}

func (*usageReader) Name() BlockName { return BlockUsage }

// Read builds the usage block of design-dashboard "块": the ranges of 1, 7 and
// 30 local days that end on the day of r.Now, from three stats calls in that
// order. The totals are stats' and are not recomputed. A fact with both or
// neither of service and project, or the one the request does not call for, a
// summary without the four categories or a project without the three parts in
// order, and a unit status outside the UnitStatus values fail the read.
func (r *usageReader) Read(ctx context.Context, tx *gorm.DB, req ReadRequest) (BlockValue, error) {
	o := r.opts
	out := UsageBlock{Ranges: []UsageRange{}}
	err := workRead(ctx, BlockUsage, o.DB, tx, func(tx *gorm.DB) error {
		today, err := time.Parse(time.DateOnly, string(workDay(req.Now, o.Location)))
		if err != nil {
			return err
		}
		var need workNeed
		for _, days := range usageRangeDays {
			q := UsageQuery{
				Project: req.Project,
				From:    Date(today.AddDate(0, 0, 1-days).Format(time.DateOnly)),
				To:      Date(today.Format(time.DateOnly)),
			}
			fact, serr := o.Stats.Usage(ctx, tx, q)
			if serr != nil {
				return serr
			}
			rg, rerr := usageRange(days, q, fact)
			if rerr != nil {
				return rerr
			}
			if rg.Project != nil {
				for _, t := range rg.Project.Tasks {
					need.item(t.Task.ID)
					for _, u := range t.Units {
						need.item(u.Unit.ID)
					}
				}
			}
			out.Ranges = append(out.Ranges, rg)
		}
		if len(need.items) == 0 {
			return nil
		}
		statuses, err := o.Flow.Statuses(ctx, tx, need.items.sorted())
		if err != nil {
			return err
		}
		labels, err := workLabeler{items: o.Items}.resolve(ctx, tx, &need)
		if err != nil {
			return err
		}
		for _, rg := range out.Ranges {
			if rg.Project == nil {
				continue
			}
			for i := range rg.Project.Tasks {
				t := &rg.Project.Tasks[i]
				t.Task, t.Status = labels.item(t.Task), statuses[t.Task.ID]
				for j := range t.Units {
					u := &t.Units[j]
					u.Unit = labels.item(u.Unit)
					u.Status = UnitStatus(statuses[u.Unit.ID])
					if _, ok := StageOf(u.Status); !ok {
						return faultf("unit %s has an unknown status", u.Unit.ID)
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// usageRange turns the fact of one range into its UsageRange, with the tasks
// and units labelled from what the fact carries and without statuses.
func usageRange(days int, q UsageQuery, f UsageFact) (UsageRange, error) {
	rg := UsageRange{Days: days, From: q.From, To: q.To, Summary: f.Summary}
	if (f.Service != nil) == (f.Project != nil) || (f.Project != nil) != (q.Project != "") {
		return rg, faultf("usage of %d days has service %v and project %v for project %q", days, f.Service != nil, f.Project != nil, q.Project)
	}
	if !usageCategoryOrderOK(f.Summary.Categories) {
		return rg, faultf("usage of %d days does not hold the four categories in order", days)
	}
	rg.Summary.PerDay = usageNonNil(slices.SortedStableFunc(slices.Values(f.Summary.PerDay), func(a, b DayUsage) int { return cmp.Compare(a.Date, b.Date) }))
	for i := range rg.Summary.PerDay {
		rg.Summary.PerDay[i].Categories = usageNonNil(rg.Summary.PerDay[i].Categories)
	}
	if f.Service != nil {
		s := *f.Service
		s.Projects = usageNonNil(slices.SortedStableFunc(slices.Values(f.Service.Projects), func(a, b ProjectUsageLine) int {
			return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Project, b.Project))
		}))
		rg.Service = &s
		return rg, nil
	}
	fp := f.Project
	if len(fp.Parts) != len(usagePartOrder) {
		return rg, faultf("usage of %d days does not hold the three parts in order", days)
	}
	for i, p := range fp.Parts {
		if p.Part != usagePartOrder[i] {
			return rg, faultf("usage of %d days does not hold the three parts in order", days)
		}
	}
	parts := slices.Clone(fp.Parts)
	for i := range parts {
		parts[i].Categories = usageNonNil(parts[i].Categories)
	}
	pu := &ProjectUsage{
		Parts: parts, TasksEnded: fp.TasksEnded, UnitsEnded: fp.UnitsEnded,
		AveragePerEndedUnit: fp.AveragePerEndedUnit, Tasks: []TaskUsage{},
	}
	for _, t := range slices.SortedStableFunc(slices.Values(fp.Tasks), func(a, b UsageTaskFact) int {
		return usageCompare(a.Total, a.ID, b.Total, b.ID)
	}) {
		tu := TaskUsage{
			Task:  ItemLabel{ID: t.ID, Kind: ItemTask, Project: q.Project, Title: t.Title},
			Total: t.Total, UnitsTotal: t.UnitsTotal, UnitsEnded: t.UnitsEnded, Units: []UnitUsage{},
		}
		for _, u := range slices.SortedStableFunc(slices.Values(t.Units), func(a, b UsageUnitFact) int {
			return usageCompare(a.Total, a.ID, b.Total, b.ID)
		}) {
			tu.Units = append(tu.Units, UnitUsage{Unit: ItemLabel{ID: u.ID, Kind: ItemUnit, Project: q.Project, Title: u.Title}, Total: u.Total})
		}
		pu.Tasks = append(pu.Tasks, tu)
	}
	rg.Project = pu
	return rg, nil
}

// usageNonNil returns s, or an empty list for nil, so that it encodes as [].
func usageNonNil[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}

func usageCategoryOrderOK(cs []CategoryUsage) bool {
	return slices.EqualFunc(cs, usageCategoryOrder, func(c CategoryUsage, k UsageCategory) bool { return c.Category == k })
}

// usageCompare orders by total tokens, then cost, largest first, then by id.
func usageCompare(a Usage, aID ids.ItemID, b Usage, bID ids.ItemID) int {
	return cmp.Or(
		cmp.Compare(usageTokens(b), usageTokens(a)),
		cmp.Compare(b.CostMicroUSD, a.CostMicroUSD),
		workItemCompare(aID, bID),
	)
}

func usageTokens(u Usage) int64 {
	t := u.Tokens
	return t.Input + t.Output + t.CacheRead + t.CacheWrite
}

var usageRangeDays = []int{1, 7, 30}

var usageCategoryOrder = []UsageCategory{CategoryImplementation, CategoryReview, CategoryArchitect, CategoryCoordination}

var usagePartOrder = []UsagePart{PartTasks, PartJudgement, PartAssistant}
