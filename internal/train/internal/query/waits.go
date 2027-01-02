package query

import (
	"cmp"
	"context"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

var waitOns = map[core.WaitOn]train.WaitOn{
	core.WaitOnUnitAhead:      train.WaitOnUnitAhead,
	core.WaitOnDependency:     train.WaitOnDependency,
	core.WaitOnHeldInBase:     train.WaitOnHeldInBase,
	core.WaitOnOwnUnit:        train.WaitOnOwnUnit,
	core.WaitOnSegment:        train.WaitOnSegment,
	core.WaitOnAction:         train.WaitOnAction,
	core.WaitOnBuild:          train.WaitOnBuild,
	core.WaitOnCheck:          train.WaitOnCheck,
	core.WaitOnTargetBroken:   train.WaitOnTargetBroken,
	core.WaitOnTargetMissing:  train.WaitOnTargetMissing,
	core.WaitOnPaused:         train.WaitOnPaused,
	core.WaitOnProjectSandbox: train.WaitOnProjectSandbox,
}

var steps = map[core.DependencyStep]train.Step{
	core.DependencyBoarded: train.StepBoarded,
	core.DependencyLanded:  train.StepLanded,
}

var places = map[core.BlockPlace]train.BlockerPlace{
	core.BlockQueueHead: train.BlockerQueueHead,
	core.BlockBuildSlot: train.BlockerBuildSlot,
	core.BlockOnTrain:   train.BlockerOnTrain,
}

// waiting is a display reason of the core with the waits whose Since it
// takes, as train.Waiting documents.
type waiting struct {
	kind train.WaitingKind
	on   []train.WaitOn
}

var waitings = map[core.WaitReason]waiting{
	core.WaitingHead:           {train.WaitingHead, []train.WaitOn{train.WaitOnUnitAhead}},
	core.WaitingTrainFull:      {train.WaitingTrainFull, []train.WaitOn{train.WaitOnSegment}},
	core.WaitingFailedSegment:  {train.WaitingFailedSegment, []train.WaitOn{train.WaitOnSegment}},
	core.WaitingTargetBroken:   {train.WaitingTargetBroken, []train.WaitOn{train.WaitOnTargetBroken}},
	core.WaitingTargetMissing:  {train.WaitingTargetMissing, []train.WaitOn{train.WaitOnOwnUnit, train.WaitOnTargetMissing}},
	core.WaitingHeld:           {train.WaitingHeld, []train.WaitOn{train.WaitOnOwnUnit}},
	core.WaitingPaused:         {train.WaitingPaused, []train.WaitOn{train.WaitOnPaused}},
	core.WaitingDependency:     {train.WaitingDependency, []train.WaitOn{train.WaitOnDependency}},
	core.WaitingAnswer:         {train.WaitingAnswer, []train.WaitOn{train.WaitOnOwnUnit}},
	core.WaitingBaseLanding:    {train.WaitingBaseLanding, []train.WaitOn{train.WaitOnSegment, train.WaitOnHeldInBase}},
	core.WaitingProjectSandbox: {train.WaitingProjectSandbox, []train.WaitOn{train.WaitOnProjectSandbox}},
}

type periodKey struct {
	target string
	reason train.UnavailableReason
}

// explained is what core.Explain says of each target branch of a project,
// indexed across branches, with the records that complete the waits: the
// unfinished actions and the start of each open unavailable period.
type explained struct {
	branches map[string]core.Explanation
	entries  map[core.SequenceNumber]core.EntryExplanation
	queue    map[core.SequenceNumber]int
	segments map[core.SegmentID][]core.Wait
	// claims holds the capacity claims of every branch in the order
	// CompareClaims gives, and position the 1-based place of each.
	claims   []core.CapacityClaim
	position map[core.SegmentID]int
	// place holds the place from 1 of each segment on the train among its
	// target branch's segments on the train, in the core's order.
	place   map[core.SegmentID]int
	actions map[ids.IdempotencyKey]store.ActionRecord
	// failing holds the unfinished actions that fail, oldest first failure
	// first.
	failing []store.ActionRecord
	opened  map[periodKey]time.Time
}

// explain reads in tx the states of project's target branches, its
// unfinished actions and its open periods, and explains every branch.
func (q *Queries) explain(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (*explained, error) {
	states, err := q.snapshots.Branches(ctx, tx, project)
	if err != nil {
		return nil, err
	}
	projects := []ids.ProjectID{project}
	actions, err := q.store.Actions(ctx, tx, store.ActionFilter{Projects: projects, Unfinished: true})
	if err != nil {
		return nil, err
	}
	periods, err := q.store.Periods(ctx, tx, store.PeriodFilter{Projects: projects, Open: true})
	if err != nil {
		return nil, err
	}
	x := &explained{
		branches: map[string]core.Explanation{}, entries: map[core.SequenceNumber]core.EntryExplanation{},
		queue: map[core.SequenceNumber]int{}, segments: map[core.SegmentID][]core.Wait{},
		position: map[core.SegmentID]int{}, place: map[core.SegmentID]int{}, actions: map[ids.IdempotencyKey]store.ActionRecord{},
		opened: map[periodKey]time.Time{},
	}
	for _, s := range states {
		e := core.Explain(s)
		x.branches[string(s.Branch.Name)] = e
		for seq, ex := range e.Entries {
			x.entries[seq] = ex
		}
		for i, seq := range e.Queue {
			x.queue[seq] = i + 1
		}
		for id, ws := range e.Segments {
			x.segments[id] = ws
		}
		x.claims = append(x.claims, e.Claims...)
		onTrain := slices.DeleteFunc(slices.Clone(s.Segments), func(g core.Segment) bool {
			return g.Status == core.SegmentLanded || g.Status == core.SegmentVoided
		})
		slices.SortStableFunc(onTrain, func(a, b core.Segment) int { return cmp.Compare(a.Position, b.Position) })
		for i, g := range onTrain {
			x.place[g.ID] = i + 1
		}
	}
	slices.SortStableFunc(x.claims, core.CompareClaims)
	for i, c := range x.claims {
		x.position[c.Segment] = i + 1
	}
	for _, a := range actions {
		x.actions[a.Key] = a
		if !a.FirstFailedAt.IsZero() {
			x.failing = append(x.failing, a)
		}
	}
	slices.SortStableFunc(x.failing, func(a, b store.ActionRecord) int { return a.FirstFailedAt.Compare(b.FirstFailedAt) })
	for _, p := range periods {
		x.opened[periodKey{p.Target, p.Reason}] = p.StartedAt
	}
	return x, nil
}

// waits converts ws, waits of the core on target: an action's kind and since
// come from its record, a breakage's or a missing branch's since from the
// open period.
func (x *explained) waits(target string, ws []core.Wait) []train.Wait {
	var out []train.Wait
	for _, w := range ws {
		v := train.Wait{
			On: waitOns[w.On], Unit: ids.ItemID(w.Unit), Until: steps[w.Until],
			Segment: store.SegmentIDOf(int64(w.Segment)), Action: string(w.Action), Since: w.Since,
		}
		switch w.On {
		case core.WaitOnAction:
			if a, ok := x.actions[ids.IdempotencyKey(w.Action)]; ok {
				v.ActionKind, v.Since = a.Kind, a.CreatedAt
			}
		case core.WaitOnTargetBroken:
			v.Since = x.opened[periodKey{target, train.UnavailableBroken}]
		case core.WaitOnTargetMissing:
			v.Since = x.opened[periodKey{target, train.UnavailableMissing}]
		}
		out = append(out, v)
	}
	return out
}

// withFailing adds to ws, the waits of the building entry seq, a wait on each
// of its failing actions that ws does not name.
func (x *explained) withFailing(seq int64, ws []train.Wait) []train.Wait {
	for _, a := range x.failing {
		named := slices.ContainsFunc(ws, func(w train.Wait) bool { return w.On == train.WaitOnAction && w.Action == string(a.Key) })
		if a.Entry == seq && !named {
			ws = append(ws, train.Wait{On: train.WaitOnAction, Action: string(a.Key), ActionKind: a.Kind, Since: a.CreatedAt})
		}
	}
	return ws
}

// capacity is the wait of segment g on the check capacity when it comes
// first in the capacity order, or on the claim just ahead of it, with its
// place; a zero place when it makes no claim.
func (x *explained) capacity(g store.SegmentRecord) (train.Wait, int) {
	n := x.position[core.SegmentID(g.Number)]
	switch n {
	case 0:
		return train.Wait{}, 0
	case 1:
		return train.Wait{On: train.WaitOnCheckCapacity, Since: g.StateTimes[g.State]}, n
	}
	ahead := store.SegmentIDOf(int64(x.claims[n-2].Segment))
	return train.Wait{On: train.WaitOnSegment, Segment: ahead, Since: g.StateTimes[g.State]}, n
}

func units(us []core.UnitRef) []ids.ItemID {
	var out []ids.ItemID
	for _, u := range us {
		out = append(out, ids.ItemID(u))
	}
	return out
}
