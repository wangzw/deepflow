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

// TrainLandingFact is the last unit that landed on a target branch.
type TrainLandingFact struct {
	Unit ids.ItemID
	At   time.Time
}

// TrainItemFact is a segment on the train or an entry in the boarding queue.
// State is already train's state mapped to TrainItemState. Waiting is what the
// item waits for, nil when nothing. Behind is the unit it is queued behind,
// empty when none. CheckRequest is the link to its check request, nil when it
// has none.
type TrainItemFact struct {
	Unit         ids.ItemID
	State        TrainItemState
	Waiting      *WorkWaitFact
	Behind       ids.ItemID
	Since        time.Time
	CheckRequest *Ref
	Urgent       bool
}

// TrainBlockerFact is a unit that blocks a target branch, as train names it:
// since when, and how many segments and queue entries are behind it.
type TrainBlockerFact struct {
	Unit     ids.ItemID
	Since    time.Time
	Segments int
	Entries  int
}

// TrainBranchFact is one target branch of a project. Segments and Queue are in
// train's own order, which the block keeps. LastLanded is nil when train has
// none.
type TrainBranchFact struct {
	Target      string
	Broken      bool
	BrokenSince *time.Time
	LastLanded  *TrainLandingFact
	Segments    []TrainItemFact
	Queue       []TrainItemFact
	Blockers    []TrainBlockerFact
}

// TrainProjectFact is the merge train of one project.
type TrainProjectFact struct {
	Project     ids.ProjectID
	Paused      bool
	PausedSince *time.Time
	Branches    []TrainBranchFact
}

// TrainHoldsFact is the holds flow has on a unit.
type TrainHoldsFact struct {
	Unit  ids.ItemID
	Holds []WorkHoldFact
}

// TrainTrain is the source of the merge train. It takes the tenant from ctx,
// reads in tx or, when tx is nil, in a read-only transaction of its own, keeps
// no state per connection and is safe for concurrent use.
type TrainTrain interface {
	// Views returns the trains of project, of all projects when project is
	// empty.
	Views(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]TrainProjectFact, error)
}

// TrainFlow is the source of the holds of the units that block a train, with
// the same rules as TrainTrain.
type TrainFlow interface {
	// Blockers returns the holds of every unit of project, of all projects
	// when project is empty, that holds at least one.
	Blockers(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]TrainHoldsFact, error)
}

// TrainOptions holds what NewTrainReader needs; every member is required. DB
// is the handle a read opens its transaction on when it gets none. Items and
// Sessions label the units and the objects of waits.
type TrainOptions struct {
	DB       *gorm.DB
	Markdown Markdown
	Train    TrainTrain
	Flow     TrainFlow
	Items    ItemLookup
	Sessions SessionLabels
}

type trainReader struct {
	opts TrainOptions
}

// NewTrainReader returns the reader of the train block, or an error naming
// every missing member of opts.
func NewTrainReader(opts TrainOptions) (BlockReader, error) {
	var problems []string
	for _, m := range []struct {
		name    string
		missing bool
	}{
		{"DB", opts.DB == nil},
		{"Markdown", opts.Markdown == nil},
		{"Train", opts.Train == nil},
		{"Flow", opts.Flow == nil},
		{"Items", opts.Items == nil},
		{"Sessions", opts.Sessions == nil},
	} {
		if m.missing {
			problems = append(problems, "nil "+m.name)
		}
	}
	if err := joinProblems("dashboard: train reader", problems); err != nil {
		return nil, err
	}
	return &trainReader{opts: opts}, nil
}

func (*trainReader) Name() BlockName { return BlockTrain }

// Read builds the train block of design-dashboard "块": the projects by id and
// their branches by target, the segments and queue entries in the order train
// gives them, and the blockers by time. A branch is broken before it is
// paused. A blocker's segments_waiting is the segments and entries behind it;
// a blocker flow has no holds for keeps an empty list. Two facts for one
// project, target or unit fail the read; a label that is unknown falls back to
// what the facts carry.
func (r *trainReader) Read(ctx context.Context, tx *gorm.DB, req ReadRequest) (BlockValue, error) {
	o := r.opts
	out := TrainBlock{Projects: []TrainProject{}}
	err := workRead(ctx, BlockTrain, o.DB, tx, func(tx *gorm.DB) error {
		views, err := o.Train.Views(ctx, tx, req.Project)
		if err != nil {
			return err
		}
		holdFacts, err := o.Flow.Blockers(ctx, tx, req.Project)
		if err != nil {
			return err
		}
		holds, err := unitsIndex(holdFacts, func(h TrainHoldsFact) ids.ItemID { return h.Unit }, "flow")
		if err != nil {
			return err
		}
		views = slices.DeleteFunc(slices.Clone(views), func(v TrainProjectFact) bool {
			return req.Project != "" && v.Project != req.Project
		})
		var need workNeed
		projects := map[ids.ProjectID]bool{}
		for _, v := range views {
			if projects[v.Project] {
				return fmt.Errorf("dashboard: two train facts for project %s", v.Project)
			}
			projects[v.Project] = true
			targets := map[string]bool{}
			for _, b := range v.Branches {
				if targets[b.Target] {
					return fmt.Errorf("dashboard: two train facts for branch %s of project %s", b.Target, v.Project)
				}
				targets[b.Target] = true
				trainNeed(&need, b)
			}
		}
		labels, err := workLabeler{items: o.Items, sessions: o.Sessions}.resolve(ctx, tx, &need)
		if err != nil {
			return err
		}
		for _, v := range views {
			out.Projects = append(out.Projects, r.project(v, holds, labels))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(out.Projects, func(a, b TrainProject) int { return strings.Compare(string(a.Project), string(b.Project)) })
	return out, nil
}

// trainNeed adds to need every unit and object the facts of b name.
func trainNeed(need *workNeed, b TrainBranchFact) {
	if b.LastLanded != nil {
		need.item(b.LastLanded.Unit)
	}
	for _, list := range [][]TrainItemFact{b.Segments, b.Queue} {
		for _, it := range list {
			need.item(it.Unit)
			need.item(it.Behind)
			if it.Waiting != nil {
				need.wait(*it.Waiting)
			}
		}
	}
	for _, bl := range b.Blockers {
		need.item(bl.Unit)
	}
}

func (r *trainReader) project(v TrainProjectFact, holds map[ids.ItemID]TrainHoldsFact, labels *workLabels) TrainProject {
	p := TrainProject{Project: v.Project, Paused: v.Paused, PausedSince: utcPtr(v.PausedSince), Branches: []TrainBranch{}}
	for _, b := range v.Branches {
		p.Branches = append(p.Branches, r.branch(v, b, holds, labels))
	}
	slices.SortFunc(p.Branches, func(a, b TrainBranch) int { return strings.Compare(a.Target, b.Target) })
	return p
}

func (r *trainReader) branch(v TrainProjectFact, b TrainBranchFact, holds map[ids.ItemID]TrainHoldsFact, labels *workLabels) TrainBranch {
	unit := func(id ids.ItemID) ItemLabel {
		return labels.item(ItemLabel{ID: id, Kind: ItemUnit, Project: v.Project})
	}
	out := TrainBranch{
		Target: b.Target, State: BranchNormal,
		Segments: r.items(b.Segments, unit, labels), Queue: r.items(b.Queue, unit, labels), Blockers: []TrainBlocker{},
	}
	switch {
	case b.Broken:
		out.State, out.BrokenSince = BranchBroken, utcPtr(b.BrokenSince)
	case v.Paused:
		out.State = BranchPaused
	}
	if b.LastLanded != nil {
		out.LastLanded = &Landing{Unit: unit(b.LastLanded.Unit), At: utc(b.LastLanded.At)}
	}
	for _, bl := range b.Blockers {
		out.Blockers = append(out.Blockers, TrainBlocker{
			Unit: unit(bl.Unit), Holds: r.holds(holds[bl.Unit].Holds), Since: utc(bl.Since), SegmentsWaiting: bl.Segments + bl.Entries,
		})
	}
	slices.SortFunc(out.Blockers, func(a, b TrainBlocker) int {
		return cmp.Or(a.Since.Compare(b.Since), workItemCompare(a.Unit.ID, b.Unit.ID))
	})
	return out
}

func (r *trainReader) items(facts []TrainItemFact, unit func(ids.ItemID) ItemLabel, labels *workLabels) []TrainItem {
	out := make([]TrainItem, 0, len(facts))
	for _, f := range facts {
		it := TrainItem{Unit: unit(f.Unit), State: f.State, Since: utc(f.Since), Urgent: f.Urgent}
		if f.CheckRequest != nil {
			ref := *f.CheckRequest
			it.CheckRequest = &ref
		}
		if f.Waiting != nil {
			w := labels.wait(*f.Waiting)
			it.Waiting = &w
		}
		if f.Behind != "" {
			b := unit(f.Behind)
			it.Behind = &b
		}
		out = append(out, it)
	}
	return out
}

// holds renders the holds of a blocker, ordered by time.
func (r *trainReader) holds(facts []WorkHoldFact) []Hold {
	sorted := slices.Clone(facts)
	slices.SortFunc(sorted, func(a, b WorkHoldFact) int {
		return cmp.Or(a.Since.Compare(b.Since), strings.Compare(string(a.Kind), string(b.Kind)),
			strings.Compare(a.Reason, b.Reason), unitsBool(a.ByUser, b.ByUser))
	})
	out := make([]Hold, 0, len(sorted))
	for _, h := range sorted {
		out = append(out, workHold(r.opts.Markdown, h))
	}
	return out
}
