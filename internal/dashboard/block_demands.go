package dashboard

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// DemandUnitFact is a unit of a task with its status and, for an ended unit,
// the moment it ended.
type DemandUnitFact struct {
	ID      ids.ItemID
	Status  UnitStatus
	EndedAt *time.Time
}

// DemandTaskFact is a task of a demand with every unit it has, ended ones of
// any age included.
type DemandTaskFact struct {
	ID    ids.ItemID
	Ended bool
	Units []DemandUnitFact
}

// DemandFact is a requirement or report with its tasks. Label carries the
// project the demand belongs to (design-dashboard "块"). StateAt is the moment
// the demand became done or withdrawn, nil while it is open.
type DemandFact struct {
	Label   DemandLabel
	State   DemandState
	StateAt *time.Time
	Tasks   []DemandTaskFact
}

// DemandsFlow is the source of the demands. It takes the tenant from ctx,
// reads in tx or, when tx is nil, in a read-only transaction of its own, keeps
// no state per connection and is safe for concurrent use.
type DemandsFlow interface {
	// Demands returns the demands of project, of all projects when project is
	// empty: the open ones and the done or withdrawn ones of any age.
	Demands(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]DemandFact, error)
}

// DemandsOptions holds what NewDemandsReader needs; every member but Location
// is required. DB is the handle a read opens its transaction on when it gets
// none. Location is the zone of the days in the block, time.Local when nil.
// Items labels the tasks.
type DemandsOptions struct {
	DB       *gorm.DB
	Location *time.Location
	Flow     DemandsFlow
	Items    ItemLookup
}

type demandsReader struct {
	opts DemandsOptions
}

// NewDemandsReader returns the reader of the demands block, or an error naming
// every missing member of opts.
func NewDemandsReader(opts DemandsOptions) (BlockReader, error) {
	var problems []string
	for _, m := range []struct {
		name    string
		missing bool
	}{
		{"DB", opts.DB == nil},
		{"Flow", opts.Flow == nil},
		{"Items", opts.Items == nil},
	} {
		if m.missing {
			problems = append(problems, "nil "+m.name)
		}
	}
	if err := joinProblems("dashboard: demands reader", problems); err != nil {
		return nil, err
	}
	if opts.Location == nil {
		opts.Location = time.Local
	}
	return &demandsReader{opts: opts}, nil
}

func (*demandsReader) Name() BlockName { return BlockDemands }

// Read builds the demands block of design-dashboard "块": the open demands of
// the request's project and those done or withdrawn on one of the last 7 local
// days that end on the day of r.Now, in the order of demandsCompare. Counts
// cover every unit of a task; a task lists only the units the units block
// holds. An unknown demand state, an unknown unit status, or an ended unit
// without an end or an unfinished one with an end fails the read.
func (r *demandsReader) Read(ctx context.Context, tx *gorm.DB, req ReadRequest) (BlockValue, error) {
	o := r.opts
	out := DemandsBlock{Demands: []DemandProgress{}}
	err := workRead(ctx, BlockDemands, o.DB, tx, func(tx *gorm.DB) error {
		facts, err := o.Flow.Demands(ctx, tx, req.Project)
		if err != nil {
			return err
		}
		today := workDay(req.Now, o.Location)
		seen := map[DemandLabel]bool{}
		var need workNeed
		for _, f := range facts {
			if req.Project != "" && f.Label.Project != req.Project {
				continue
			}
			key := DemandLabel{Kind: f.Label.Kind, ID: f.Label.ID}
			if seen[key] {
				return fmt.Errorf("dashboard: two demand facts for %s %s", f.Label.Kind, f.Label.ID)
			}
			seen[key] = true
			p, keep, perr := demandProgress(f, today, o.Location)
			if perr != nil {
				return perr
			}
			if !keep {
				continue
			}
			for _, t := range p.Tasks {
				need.item(t.Task.ID)
			}
			out.Demands = append(out.Demands, p)
		}
		labels, err := workLabeler{items: o.Items}.resolve(ctx, tx, &need)
		if err != nil {
			return err
		}
		for i := range out.Demands {
			for j := range out.Demands[i].Tasks {
				t := &out.Demands[i].Tasks[j]
				t.Task = labels.item(t.Task)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(out.Demands, demandsCompare)
	return out, nil
}

// demandProgress builds the progress of f, with the tasks labelled from what
// the fact carries; keep is false for a done or withdrawn demand outside the
// window that ends on today.
func demandProgress(f DemandFact, today Date, loc *time.Location) (p DemandProgress, keep bool, err error) {
	p = DemandProgress{Demand: f.Label, State: f.State, Tasks: []TaskProgress{}}
	switch f.State {
	case DemandOpen:
	case DemandDone, DemandWithdrawn:
		if f.StateAt == nil {
			return p, false, fmt.Errorf("dashboard: demand %s is %s without a moment", f.Label.ID, f.State)
		}
		day := workDay(*f.StateAt, loc)
		if !workInWindow(day, today) {
			return p, false, nil
		}
		p.StateDay = &day
	default:
		return p, false, fmt.Errorf("dashboard: demand %s has unknown state %q", f.Label.ID, f.State)
	}
	for _, tf := range f.Tasks {
		t := TaskProgress{
			Task:  ItemLabel{ID: tf.ID, Kind: ItemTask, Project: f.Label.Project},
			Ended: tf.Ended,
			Units: []ids.ItemID{},
		}
		for _, u := range tf.Units {
			stage, ok := StageOf(u.Status)
			if !ok {
				return p, false, fmt.Errorf("dashboard: unit %s has unknown status %q", u.ID, u.Status)
			}
			ended := u.Status == StatusEnded
			if ended != (u.EndedAt != nil) {
				return p, false, fmt.Errorf("dashboard: unit %s has status %q and ended %v", u.ID, u.Status, u.EndedAt != nil)
			}
			*demandsStage(&t.Stages, stage)++
			t.UnitsTotal++
			if ended {
				t.UnitsEnded++
			}
			if !ended || workInWindow(workDay(*u.EndedAt, loc), today) {
				t.Units = append(t.Units, u.ID)
			}
		}
		slices.SortFunc(t.Units, workItemCompare)
		for _, s := range []Stage{StageQueued, StageInProgress, StageInReview, StageReady, StageDone} {
			*demandsStage(&p.Stages, s) += *demandsStage(&t.Stages, s)
		}
		p.UnitsTotal += t.UnitsTotal
		p.UnitsEnded += t.UnitsEnded
		p.Tasks = append(p.Tasks, t)
	}
	slices.SortFunc(p.Tasks, func(a, b TaskProgress) int { return workItemCompare(a.Task.ID, b.Task.ID) })
	return p, true, nil
}

// demandsStage returns the member of c that counts the units of stage s.
func demandsStage(c *StageCounts, s Stage) *int {
	switch s {
	case StageQueued:
		return &c.Queued
	case StageInProgress:
		return &c.InProgress
	case StageInReview:
		return &c.InReview
	case StageReady:
		return &c.Ready
	}
	return &c.Done
}

// demandsCompare orders open demands first, then the others newest state day
// first; inside each, requirements before reports, then by id and state.
func demandsCompare(a, b DemandProgress) int {
	return cmp.Or(
		unitsBool(a.State != DemandOpen, b.State != DemandOpen),
		-strings.Compare(demandsDay(a), demandsDay(b)),
		unitsBool(a.Demand.Kind != DemandRequirement, b.Demand.Kind != DemandRequirement),
		workItemCompare(ids.ItemID(a.Demand.ID), ids.ItemID(b.Demand.ID)),
		strings.Compare(string(a.State), string(b.State)),
	)
}

func demandsDay(p DemandProgress) string {
	if p.StateDay == nil {
		return ""
	}
	return string(*p.StateDay)
}
