package query

import (
	"cmp"
	"context"
	"math"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// view converts one snapshot's records with what the core's explanation of
// the same snapshot says of them.
type view struct {
	records
	x *explained
}

// view reads in tx the reports of entries and, when an entry or a segment
// has not ended, the explanation of project's target branches. segments
// must hold the segments of entries on the train.
func (q *Queries) view(ctx context.Context, tx *gorm.DB, project ids.ProjectID, entries []store.EntryRecord, segments []store.SegmentRecord) (view, error) {
	reports, err := q.store.Reports(ctx, tx, store.ReportFilter{Projects: []ids.ProjectID{project}, Entries: seqs(entries)})
	if err != nil {
		return view{}, err
	}
	v := view{records: newRecords(entries, segments, reports), x: &explained{}}
	unfinished := slices.ContainsFunc(entries, func(e store.EntryRecord) bool { return e.EndedAt.IsZero() }) ||
		slices.ContainsFunc(segments, func(g store.SegmentRecord) bool { return !ended(g.State) })
	if unfinished {
		v.x, err = q.explain(ctx, tx, project)
	}
	return v, err
}

// seqs returns the sequence numbers of entries, in a slice that is not nil,
// so that a filter on it matches nothing when entries is empty.
func seqs(entries []store.EntryRecord) []int64 {
	out := make([]int64, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.Seq)
	}
	return out
}

// entry converts e with its queue position, waits, display reason, unmet
// dependencies and the held units of its base.
func (v view) entry(e store.EntryRecord) train.EntryView {
	ev := v.records.entry(e)
	seq := core.SequenceNumber(e.Seq)
	x, ok := v.x.entries[seq]
	if !ok {
		return ev
	}
	ev.QueuePosition = v.x.queue[seq]
	ev.Waits = v.x.waits(e.Target, x.Waits)
	if e.State == train.EntryBuilding {
		ev.Waits = v.x.withFailing(e.Seq, ev.Waits)
	}
	if w, ok := waitings[x.Reason]; ok {
		ev.Waiting = &train.Waiting{Kind: w.kind, Behind: ids.ItemID(x.Behind)}
		if i := slices.IndexFunc(ev.Waits, func(o train.Wait) bool { return slices.Contains(w.on, o.On) }); i >= 0 {
			ev.Waiting.Since = ev.Waits[i].Since
		}
	}
	for _, d := range x.Unmet {
		ev.UnmetDependencies = append(ev.UnmetDependencies, train.Dependency{Unit: ids.ItemID(d.Unit), Until: steps[d.Step]})
	}
	if ev.BaseWait != nil {
		ev.BaseWait.HeldUnits = units(x.HeldInBase)
	}
	return ev
}

// segment converts g with, while it has not ended, its waits and its place
// in the capacity order.
func (v view) segment(g store.SegmentRecord) train.SegmentView {
	sv := v.records.segment(g)
	if ended(g.State) {
		return sv
	}
	sv.Waits = v.x.waits(g.Target, v.x.segments[core.SegmentID(g.Number)])
	if w, n := v.x.capacity(g); n > 0 {
		sv.Waits, sv.CheckQueuePosition = append(sv.Waits, w), n
	}
	return sv
}

func (v view) entryViews(es []store.EntryRecord) []train.EntryView {
	var out []train.EntryView
	for _, e := range es {
		out = append(out, v.entry(e))
	}
	return out
}

func (v view) segmentViews(gs []store.SegmentRecord) []train.SegmentView {
	var out []train.SegmentView
	for _, g := range gs {
		out = append(out, v.segment(g))
	}
	return out
}

// TrainView returns the state of every target branch of project as
// train.Reader.TrainView does; a project never seen gives a view without
// branches.
func (q *Queries) TrainView(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (train.TrainView, error) {
	tv := train.TrainView{Project: project}
	projects := []ids.ProjectID{project}
	err := q.inSnapshot(ctx, tx, func(tx *gorm.DB) error {
		p, err := q.store.Project(ctx, tx, project)
		if err != nil || !p.Known {
			return err
		}
		targets, err := q.store.Targets(ctx, tx, store.TargetFilter{Projects: projects})
		if err != nil {
			return err
		}
		entries, err := q.store.Entries(ctx, tx, store.EntryFilter{Projects: projects, Unfinished: true})
		if err != nil {
			return err
		}
		segments, err := q.store.Segments(ctx, tx, store.SegmentFilter{Projects: projects, OnTrain: true})
		if err != nil {
			return err
		}
		v, err := q.view(ctx, tx, project, entries, segments)
		if err != nil {
			return err
		}
		landed, err := q.lastLanded(ctx, tx, project, targets)
		if err != nil {
			return err
		}
		tv.Paused, tv.PausedSince, tv.Sandbox = !p.PausedSince.IsZero(), p.PausedSince, sandboxCondition(p.Sandbox)
		for _, t := range targets {
			tv.Branches = append(tv.Branches, v.branch(t, entries, segments, landed[t.Target]))
		}
		return nil
	})
	if err != nil {
		return train.TrainView{}, err
	}
	return tv, nil
}

// branch is the view of target t: its segments on the train by position and
// its unfinished entries in the order train.BranchView documents, the
// alighted ones whose step still runs last, with the blockers and urgent
// waits among them in that order.
func (v view) branch(t store.TargetRecord, entries []store.EntryRecord, segments []store.SegmentRecord, last *train.Landing) train.BranchView {
	x := v.x.branches[t.Target]
	b := train.BranchView{
		Target: t.Target, Tip: t.Tip, Exists: t.TargetExists, Broken: t.Broken,
		FailedCommit: t.FailingCommit, LastPassed: t.LastPassingCommit,
		BrokenSince: v.x.opened[periodKey{t.Target, train.UnavailableBroken}],
		NextBase:    train.Commit(x.NextBase), LastLanded: last,
	}
	position := map[int64]int{}
	var onTrain []store.SegmentRecord
	for _, g := range segments {
		if g.Target == t.Target {
			onTrain, position[g.Entry] = append(onTrain, g), g.Position
		}
	}
	slices.SortStableFunc(onTrain, func(a, b store.SegmentRecord) int { return cmp.Compare(a.Position, b.Position) })
	b.Train = v.segmentViews(onTrain)
	rank := func(e store.EntryRecord) (int, int64) {
		switch e.State {
		case train.EntryOnTrain:
			return 0, int64(position[e.Seq])
		case train.EntryBuilding:
			return 1, e.Seq
		case train.EntryQueued:
			return 2, int64(v.x.queue[core.SequenceNumber(e.Seq)])
		case train.EntryAwaitingAnswer:
			return 3, e.Seq
		}
		return 4, e.Seq
	}
	var mine []store.EntryRecord
	for _, e := range entries {
		if e.Target == t.Target {
			mine = append(mine, e)
		}
	}
	slices.SortStableFunc(mine, func(a, b store.EntryRecord) int {
		ra, pa := rank(a)
		rb, pb := rank(b)
		return cmp.Or(cmp.Compare(ra, rb), cmp.Compare(pa, pb), cmp.Compare(a.Seq, b.Seq))
	})
	for _, e := range mine {
		b.Entries = append(b.Entries, v.entry(e))
		seq := core.SequenceNumber(e.Seq)
		if k := x.Entries[seq].Blocking; k != nil {
			b.Blockers = append(b.Blockers, train.Blocker{
				Unit: e.Unit, Place: places[k.Place], Since: k.Since, SegmentsBehind: k.SegmentsBehind, EntriesBehind: k.EntriesBehind,
			})
		}
		if us := x.UrgentWaits[seq]; len(us) > 0 {
			b.UrgentWaits = append(b.UrgentWaits, train.UrgentWait{Unit: e.Unit, WaitsFor: units(us)})
		}
	}
	return b
}

// lastLanded returns for each of targets the entry recorded landed at the
// newest update of its tip, with its landed segment, or as landed when it
// has none.
func (q *Queries) lastLanded(ctx context.Context, tx *gorm.DB, project ids.ProjectID, targets []store.TargetRecord) (map[string]*train.Landing, error) {
	last := map[string]*train.Landing{}
	var entries []store.EntryRecord
	for _, t := range targets {
		page, err := q.store.LandedEntries(ctx, tx, store.LandedFilter{Project: project, Target: t.Target, BeforeUpdate: math.MaxInt64, Min: 1})
		if err != nil {
			return nil, err
		}
		if len(page) > 0 {
			e := page[0].EntryRecord
			last[t.Target] = &train.Landing{Unit: e.Unit, Approval: e.Approval, At: e.EndedAt, AsLanded: true}
			entries = append(entries, e)
		}
	}
	if len(entries) == 0 {
		return last, nil
	}
	landed, err := q.store.Segments(ctx, tx, store.SegmentFilter{
		Projects: []ids.ProjectID{project}, Entries: seqs(entries), States: []train.SegmentState{train.SegmentLanded},
	})
	for _, g := range landed {
		if l := last[g.Target]; l != nil {
			l.Segment, l.AsLanded = store.SegmentIDOf(g.Number), false
		}
	}
	return last, err
}
