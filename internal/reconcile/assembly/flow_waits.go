package assembly

import (
	"errors"
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// waitConv converts flow's wait records. known holds the ledger's items that
// item waits point to, owners the project of each session's owner.
type waitConv struct {
	known  map[ids.ItemID]ledger.Item
	owners map[ids.SessionID]ids.ProjectID
}

// objectEdges are the edges whose counterpart is an object of the waiter's
// project.
var objectEdges = map[flow.WaitEdge]struct {
	wait   reconcile.WaitTargetKind
	object reconcile.ObjectKind
}{
	flow.EdgeRun:     {reconcile.WaitRun, reconcile.ObjectRun},
	flow.EdgeAction:  {reconcile.WaitAction, reconcile.ObjectAction},
	flow.EdgeEntry:   {reconcile.WaitOwnEntry, reconcile.ObjectTrainEntry},
	flow.EdgeSegment: {reconcile.WaitTrainSegment, reconcile.ObjectMergeSegment},
}

// endCauses are, for each edge that points to no object, the target each
// cause of it gives.
var endCauses = map[flow.WaitEdge]map[flow.WaitCause]reconcile.WaitTargetKind{
	flow.EdgeQuota: {
		flow.CauseEngineerQuota: reconcile.WaitEngineerQuota,
		flow.CauseCheckCapacity: reconcile.WaitCheckCapacity,
	},
	flow.EdgeNone: {
		flow.CauseHoldWithoutCounterpart: reconcile.WaitHoldOpen,
		flow.CauseUserPause:              reconcile.WaitUserPause,
		flow.CauseStopDispatch:           reconcile.WaitDispatchStopped,
		flow.CauseTargetBranchFault:      reconcile.WaitTargetBranchFault,
		flow.CauseEngineStallRecord:      reconcile.WaitStallRecord,
	},
}

// waits converts the wait records of waiter; item is waiter's view when it is
// an item and nil when it is a session.
func (c waitConv) waits(waiter reconcile.Object, item *flow.ItemView, records []flow.WaitRecord) ([]reconcile.WaitFact, error) {
	var out []reconcile.WaitFact
	for _, w := range records {
		t, ok, err := c.target(waiter, item, w)
		if err != nil {
			return nil, refused("%s %s: wait on %s %q: %w", waiter.Kind, waiter.ID, w.Edge, w.Counterpart, err)
		}
		if ok {
			out = append(out, reconcile.WaitFact{Target: t, Since: w.Since, Detail: w.Detail})
		}
	}
	return out, nil
}

// target returns what w points to, or false when w is a wait with nothing
// left to wait for.
func (c waitConv) target(waiter reconcile.Object, item *flow.ItemView, w flow.WaitRecord) (reconcile.WaitTarget, bool, error) {
	if e, ok := objectEdges[w.Edge]; ok {
		return reconcile.WaitTarget{Kind: e.wait, Object: reconcile.Object{Project: waiter.Project, Kind: e.object, ID: w.Counterpart}}, true, nil
	}
	switch w.Edge {
	case flow.EdgeItem:
		t, err := c.itemTarget(item, w)
		return t, err == nil, err
	case flow.EdgeSession:
		project, ok := c.owners[ids.SessionID(w.Counterpart)]
		if !ok {
			project = waiter.Project
		}
		session := reconcile.Object{Project: project, Kind: reconcile.ObjectSession, ID: w.Counterpart}
		return reconcile.WaitTarget{Kind: reconcile.WaitSessionQueue, Object: session}, true, nil
	case flow.EdgeUserReply:
		return reconcile.WaitTarget{Kind: reconcile.WaitUserAnswer, Pending: ids.PendingID(w.Counterpart)}, true, nil
	case flow.EdgeInstant:
		if item == nil || item.NextLook == nil || item.NextLook.IsZero() {
			return reconcile.WaitTarget{}, false, errors.New("a timed resume without the time to look again")
		}
		return reconcile.WaitTarget{Kind: reconcile.WaitTimedResume, Until: *item.NextLook}, true, nil
	case flow.EdgeNone, flow.EdgeQuota:
		if w.Edge == flow.EdgeNone && w.Cause == "" {
			return reconcile.WaitTarget{}, false, nil
		}
		if kind, ok := endCauses[w.Edge][w.Cause]; ok {
			return reconcile.WaitTarget{Kind: kind}, true, nil
		}
		return reconcile.WaitTarget{}, false, fmt.Errorf("unknown cause %q", w.Cause)
	}
	return reconcile.WaitTarget{}, false, errors.New("unknown edge")
}

// itemTarget places a wait on another item: through its dependency, a hold of
// the item naming the counterpart, the counterpart being a unit of the task,
// or the counterpart being ahead of the item.
func (c waitConv) itemTarget(item *flow.ItemView, w flow.WaitRecord) (reconcile.WaitTarget, error) {
	id := ids.ItemID(w.Counterpart)
	counterpart, ok := c.known[id]
	if !ok {
		return reconcile.WaitTarget{}, errors.New("the ledger has no such item")
	}
	t := reconcile.WaitTarget{Object: itemObject(counterpart.Project, id)}
	switch {
	case w.Dependency != nil:
		t.Kind = reconcile.WaitDependency
	case item == nil:
		return reconcile.WaitTarget{}, errors.New("no dependency names it")
	case slices.ContainsFunc(item.Holds, func(h flow.HoldView) bool { return h.Counterpart != nil && *h.Counterpart == id }):
		t.Kind = reconcile.WaitHoldCounterpart
	case item.Kind == flow.ItemTask && counterpart.Kind == ledger.ItemUnit && counterpart.Parent == ids.ItemID(item.Object.ID):
		t.Kind = reconcile.WaitChildItem
	case slices.Contains(item.Behind, id):
		t.Kind = reconcile.WaitTrainOrder
	default:
		return reconcile.WaitTarget{}, errors.New("no dependency, hold, unit of the task or order of the train names it")
	}
	return t, nil
}

func itemObject(project ids.ProjectID, id ids.ItemID) reconcile.Object {
	return reconcile.Object{Project: project, Kind: reconcile.ObjectItem, ID: string(id)}
}
