// Package loops holds the readings every loop of design-flow "上限和策略参数"
// shares: where a loop's count starts over, whether an item reached a limit
// before, and the writes when it reaches one again. It is pure.
package loops

import (
	"errors"
	"maps"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var errNoResult = errors.New("flow loops: a bound write lacks the result of the hold it follows")

// Since returns the time from which a loop's records count for item: for a
// unit, when its latest released iteration-limit hold marked with loop was
// released; for a task, which keeps no mark per loop, when its latest
// released iteration-limit hold of any loop was released. It is zero when
// there is none.
func Since(s *core.Snapshot, item ids.ItemID, loop core.LoopKind) time.Time {
	var since time.Time
	unit := s.Units[item]
	for _, h := range holdsOf(s, item) {
		if h.ReleasedAt == nil || h.Reason != string(flow.HoldIterationLimit) {
			continue
		}
		if unit != nil && unit.Flow.Engine.Holds[h.ID].Loop != loop {
			continue
		}
		if h.ReleasedAt.After(since) {
			since = *h.ReleasedAt
		}
	}
	return since
}

// ReachedBefore reports whether item had an iteration-limit hold before, of
// any loop, released or not: from the second time on the limit goes to the
// user.
func ReachedBefore(s *core.Snapshot, item ids.ItemID) bool {
	for _, h := range holdsOf(s, item) {
		if h.Reason == string(flow.HoldIterationLimit) {
			return true
		}
	}
	return false
}

func holdsOf(s *core.Snapshot, item ids.ItemID) []port.Hold {
	if u := s.Units[item]; u != nil {
		return u.Ledger.Holds
	}
	if t := s.Tasks[item]; t != nil {
		return t.Ledger.Holds
	}
	return nil
}

// OnLimit returns the writes for item reaching the limit of loop at at. The
// first time it is an iteration-limit hold and an entry of origin
// iteration-limit in the queue of the architect of the item's task, whose
// number the records give when they add it. From the second time on it is a
// pending item about the item and the hold waiting for it, and no entry. A
// unit's hold carries mark with Loop set to loop, recorded in the unit's
// engine record once the hold is placed; a task's hold carries no mark. It
// is empty for an item the snapshot does not hold.
func OnLimit(s *core.Snapshot, item ids.ItemID, loop core.LoopKind, mark core.HoldMark, at time.Time, by port.By) core.Fragment {
	unit, task := s.Units[item], s.Tasks[item]
	if unit == nil && task == nil {
		return core.Fragment{}
	}
	hold := port.PlaceHold{
		Item:   item,
		Reason: string(flow.HoldIterationLimit),
		Detail: loop.String(),
		By:     by,
	}
	var f core.Fragment
	var placed int
	if ReachedBefore(s, item) {
		f.Ledger = []port.LedgerWrite{port.RaisePending{
			Subject:  port.PendingSubject{Project: s.Project, Item: item},
			Kind:     port.PendingKindDecision,
			Stops:    port.PendingStopsItem,
			Question: "The " + loop.String() + " loop reached its limit again. Continue?",
			Background: "The " + loop.String() + " loop of this item reached its iteration limit, " +
				"and the item had reached a limit before. From the second time on the engine " +
				"no longer hands the limit to the architect; the iteration-limit hold stays " +
				"until this is answered.",
			Options: []string{
				"Continue: the loop counts again from the decision on your answer.",
				"Do not continue: the architect decides how to go on, given your answer.",
			},
			By: by,
		}}
		f.Bound = []core.BoundWrite{{After: 0, Ledger: func(r []port.WriteResult) (port.LedgerWrite, error) {
			if len(r) < 1 {
				return nil, errNoResult
			}
			h := hold
			h.Awaiting = port.HoldAwaiting{Pending: r[0].Pending}
			return h, nil
		}}}
		placed = 1
	} else {
		f.Ledger = []port.LedgerWrite{hold}
		entry := core.QueueEntry{Origin: flow.OriginIterationLimit, Since: at}
		owner := item
		if unit != nil {
			owner, entry.Units = unit.Ledger.Task, []ids.ItemID{item}
		}
		f.Flow = []core.FlowWrite{core.QueueWrite{Task: owner, Entry: entry}}
	}
	if unit != nil {
		mark.Loop = loop
		rec := unit.Flow.Engine
		f.Bound = append(f.Bound, core.BoundWrite{After: 0, Flow: func(r []port.WriteResult) (core.FlowWrite, error) {
			if len(r) <= placed {
				return nil, errNoResult
			}
			out := rec
			out.Holds = maps.Clone(rec.Holds)
			if out.Holds == nil {
				out.Holds = map[port.HoldID]core.HoldMark{}
			}
			out.Holds[r[placed].Hold] = mark
			return core.EngineRecordWrite{Unit: item, Record: out}, nil
		}})
	}
	return f
}
