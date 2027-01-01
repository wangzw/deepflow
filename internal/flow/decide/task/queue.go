package task

import (
	"cmp"
	"reflect"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Ordered is one entry of an architect's queue with its place in the order
// the engine takes entries (design-flow "提问、答复、队列和信箱").
type Ordered struct {
	Entry core.QueueEntry
	// Class is the class the entry is taken in, 1 to 8.
	Class int
	// Priority says the entry concerns a priority unit.
	Priority bool
	// HeldBack is why the engine does not take the entry yet, nil when it
	// may.
	HeldBack *flow.HeldBack
}

// The classes that an entry of a later class moves out of.
const (
	classTrain    = 3
	classPriority = 4
	classFirstOwn = 5
	classLast     = 8
)

var originClass = map[flow.QueueOrigin]int{
	flow.OriginFaultFix:              1,
	flow.OriginFaultNoUrgentFix:      1,
	flow.OriginUrgentWaitsRegular:    1,
	flow.OriginLandedContentGone:     1,
	flow.OriginFaultRecovered:        1,
	flow.OriginUserMessage:           2,
	flow.OriginPendingAnswer:         2,
	flow.OriginGrantPendingAnswer:    2,
	flow.OriginExternalActionConsent: 2,
	flow.OriginTrainReport:           3,
	flow.OriginQuestion:              5,
	flow.OriginEngineerStuck:         5,
	flow.OriginWorkBranchGone:        5,
	flow.OriginReviewPlanIssues:      6,
	flow.OriginIterationLimit:        6,
	flow.OriginPlanCheckFailed:       7,
	flow.OriginDefinitionConflict:    7,
	flow.OriginNeverMet:              7,
}

// ownClass is the class of an origin by itself: the listed ones, and class 8
// for every other.
func ownClass(o flow.QueueOrigin) int {
	if c, ok := originClass[o]; ok {
		return c
	}
	return classLast
}

type ranked struct {
	Ordered
	own int
}

// Order returns the queue of task in the order the engine takes its entries:
// an entry already handed to a run first; then by class; within a class the
// entries concerning a priority unit first, then the earlier queued, then the
// lower number. An entry of classes 5 to 8 concerning a unit on the train or
// handling a train report is class 3, otherwise one concerning a priority
// unit is class 4, ordered there by the class it would have by itself. The
// held back entries are in the order too. It returns nil for a task the
// snapshot does not hold.
func Order(s *core.Snapshot, task ids.ItemID) []Ordered {
	t := s.Tasks[task]
	if t == nil {
		return nil
	}
	rs := make([]ranked, 0, len(t.Queue))
	for _, e := range t.Queue {
		rs = append(rs, rank(s, e))
	}
	slices.SortStableFunc(rs, func(a, b ranked) int {
		return cmp.Or(
			cmp.Compare(boolRank(a.Entry.Taken == ""), boolRank(b.Entry.Taken == "")),
			cmp.Compare(a.Class, b.Class),
			cmp.Compare(a.classKey(), b.classKey()),
			cmp.Compare(boolRank(!a.Priority), boolRank(!b.Priority)),
			a.Entry.Since.Compare(b.Entry.Since),
			cmp.Compare(a.Entry.No, b.Entry.No),
		)
	})
	out := make([]Ordered, len(rs))
	for i, r := range rs {
		out[i] = r.Ordered
	}
	return out
}

func (r ranked) classKey() int {
	if r.Class == classPriority {
		return r.own
	}
	return 0
}

func boolRank(b bool) int {
	if b {
		return 1
	}
	return 0
}

func rank(s *core.Snapshot, e core.QueueEntry) ranked {
	r := ranked{Ordered: Ordered{Entry: e, Class: ownClass(e.Origin)}, own: ownClass(e.Origin)}
	onTrain := false
	for _, id := range e.Units {
		u := s.Units[id]
		if u == nil {
			continue
		}
		r.Priority = r.Priority || u.Ledger.Priority == port.PriorityHigh
		if st, err := s.UnitState(id); err == nil && (st == flow.UnitOnTrain || st == flow.UnitHandlingTrainReport) {
			onTrain = true
		}
	}
	switch {
	case r.own < classFirstOwn:
	case onTrain:
		r.Class = classTrain
	case r.Priority:
		r.Class = classPriority
	}
	switch {
	case e.HeldBack != nil:
		h := *e.HeldBack
		r.HeldBack = &h
	case e.Taken == "" && e.Origin != flow.OriginUserMessage && allUserPaused(s, e.Units):
		r.HeldBack = &flow.HeldBack{Kind: flow.HeldBackUserPause}
	}
	return r
}

// allUserPaused reports whether units is not empty and every one of them is
// held by the user, the unit itself or its task (design-flow "停下来的办法").
func allUserPaused(s *core.Snapshot, units []ids.ItemID) bool {
	for _, id := range units {
		if !userPaused(s, id) {
			return false
		}
	}
	return len(units) > 0
}

func userPaused(s *core.Snapshot, unit ids.ItemID) bool {
	u := s.Units[unit]
	if u == nil {
		return false
	}
	if holdsUserPause(u.Ledger.Holds) {
		return true
	}
	t := s.Tasks[u.Ledger.Task]
	return t != nil && holdsUserPause(t.Ledger.Holds)
}

func holdsUserPause(holds []port.Hold) bool {
	return slices.ContainsFunc(holds, func(h port.Hold) bool {
		return h.ReleasedAt == nil && h.Reason == flow.HoldUserPause.String()
	})
}

// Enqueue returns the write that queues e for the architect of task, and
// false when an entry with the same origin, units, reference and dependency
// is already queued or being handled: what is queued or being handled is not
// queued again (design-flow "提问、答复、队列和信箱"). Every rule that queues
// an entry uses it, so an input that several rows queue for queues it once.
func Enqueue(s *core.Snapshot, task ids.ItemID, e core.QueueEntry) (core.QueueWrite, bool) {
	if t := s.Tasks[task]; t != nil && slices.ContainsFunc(t.Queue, func(q core.QueueEntry) bool { return sameMatter(q, e) }) {
		return core.QueueWrite{}, false
	}
	return core.QueueWrite{Task: task, Entry: e}, true
}

func sameMatter(a, b core.QueueEntry) bool {
	return a.Origin == b.Origin && a.Ref == b.Ref &&
		slices.Equal(sortedUnits(a.Units), sortedUnits(b.Units)) &&
		(a.Dependency == nil) == (b.Dependency == nil) &&
		(a.Dependency == nil || reflect.DeepEqual(*a.Dependency, *b.Dependency))
}

func sortedUnits(units []ids.ItemID) []ids.ItemID {
	u := slices.Clone(units)
	slices.Sort(u)
	return u
}

// Withdraw returns the write that takes e out of the queue of the architect
// of task without a conclusion.
func Withdraw(task ids.ItemID, e core.QueueEntry) core.QueueWrite {
	return core.QueueWrite{Task: task, Entry: e, Removed: true}
}
