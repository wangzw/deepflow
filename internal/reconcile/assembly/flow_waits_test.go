package assembly

import (
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// TestFlowWaitTargets checks which wait target each wait flow records for an
// item or a session becomes, and which records fail the read.
func TestFlowWaitTargets(t *testing.T) {
	unit := func(mod func(*flow.ItemView)) flow.ItemView {
		v := unitView(projA, unit1, flow.UnitImplementing, at(0))
		v.Task = task1
		if mod != nil {
			mod(&v)
		}
		return v
	}
	task := flow.ItemView{Object: ref(flow.ObjectTask, projA, string(task1)), Kind: flow.ItemTask, TaskState: flow.TaskAwaitingUnits, Since: at(0)}
	to := func(e flow.WaitEdge, counterpart string) flow.WaitRecord {
		return flow.WaitRecord{Edge: e, Counterpart: counterpart, Since: at(1)}
	}
	end := func(e flow.WaitEdge, c flow.WaitCause) flow.WaitRecord {
		return flow.WaitRecord{Edge: e, Cause: c, Since: at(1)}
	}
	target := func(k reconcile.WaitTargetKind, o reconcile.Object) []reconcile.WaitFact {
		return []reconcile.WaitFact{{Target: reconcile.WaitTarget{Kind: k, Object: o}, Since: at(1)}}
	}
	other := obj(reconcile.ObjectItem, projA, string(unit2))
	cases := []struct {
		name     string
		item     flow.ItemView
		sessions []flow.SessionWait
		wait     flow.WaitRecord
		want     []reconcile.WaitFact
		err      []string
	}{
		{name: "dependency", item: unit(nil), wait: dependsOn(projA, unit1, unit2), want: target(reconcile.WaitDependency, other)},
		{name: "hold counterpart", item: unit(func(v *flow.ItemView) {
			v.Holds = []flow.HoldView{{Reason: flow.HoldDefinitionConflict, At: at(0), Counterpart: ptr(unit2)}}
		}), wait: to(flow.EdgeItem, string(unit2)), want: target(reconcile.WaitHoldCounterpart, other)},
		{name: "unit of the task", item: task, wait: to(flow.EdgeItem, string(unit2)), want: target(reconcile.WaitChildItem, other)},
		{
			name: "train order", item: unit(func(v *flow.ItemView) { v.Behind = []ids.ItemID{unit2} }),
			wait: to(flow.EdgeItem, string(unit2)), want: target(reconcile.WaitTrainOrder, other),
		},
		{name: "item named by nothing", item: unit(nil), wait: to(flow.EdgeItem, string(unit2)), err: []string{string(unit1), string(unit2)}},
		{name: "unit of another task", item: task, wait: to(flow.EdgeItem, string(unitB)), err: []string{string(task1), string(unitB)}},
		{
			name: "session", item: unit(nil), wait: to(flow.EdgeSession, string(sess1)),
			sessions: []flow.SessionWait{{Session: sess1, Owner: ref(flow.ObjectTask, projB, "owner")}},
			want:     target(reconcile.WaitSessionQueue, obj(reconcile.ObjectSession, projB, string(sess1))),
		},
		{
			name: "session not listed", item: unit(nil), wait: to(flow.EdgeSession, string(sess2)),
			want: target(reconcile.WaitSessionQueue, obj(reconcile.ObjectSession, projA, string(sess2))),
		},
		{name: "run", item: unit(nil), wait: to(flow.EdgeRun, string(run1)), want: target(reconcile.WaitRun, obj(reconcile.ObjectRun, projA, string(run1)))},
		{name: "action", item: unit(nil), wait: to(flow.EdgeAction, "advance-1"), want: target(reconcile.WaitAction, obj(reconcile.ObjectAction, projA, "advance-1"))},
		{name: "entry", item: unit(nil), wait: to(flow.EdgeEntry, "entry-1"), want: target(reconcile.WaitOwnEntry, obj(reconcile.ObjectTrainEntry, projA, "entry-1"))},
		{
			name: "segment", item: unit(nil), wait: to(flow.EdgeSegment, "segment-1"),
			want: target(reconcile.WaitTrainSegment, obj(reconcile.ObjectMergeSegment, projA, "segment-1")),
		},
		{
			name: "user reply", item: unit(nil),
			wait: flow.WaitRecord{Edge: flow.EdgeUserReply, Counterpart: string(pend1), Cause: flow.CausePendingMatterReply, Since: at(1)},
			want: []reconcile.WaitFact{{Target: reconcile.WaitTarget{Kind: reconcile.WaitUserAnswer, Pending: pend1}, Since: at(1)}},
		},
		{
			name: "resume at", item: unit(func(v *flow.ItemView) { v.NextLook = ptr(at(30)) }), wait: end(flow.EdgeInstant, flow.CauseResumeAt),
			want: []reconcile.WaitFact{{Target: reconcile.WaitTarget{Kind: reconcile.WaitTimedResume, Until: at(30)}, Since: at(1)}},
		},
		{name: "resume at without a time", item: unit(nil), wait: end(flow.EdgeInstant, flow.CauseResumeAt), err: []string{string(unit1)}},
		{name: "engineer quota", item: unit(nil), wait: end(flow.EdgeQuota, flow.CauseEngineerQuota), want: target(reconcile.WaitEngineerQuota, reconcile.Object{})},
		{name: "check capacity", item: unit(nil), wait: end(flow.EdgeQuota, flow.CauseCheckCapacity), want: target(reconcile.WaitCheckCapacity, reconcile.Object{})},
		{
			name: "hold without counterpart", item: unit(nil), wait: end(flow.EdgeNone, flow.CauseHoldWithoutCounterpart),
			want: target(reconcile.WaitHoldOpen, reconcile.Object{}),
		},
		{name: "user pause", item: unit(nil), wait: end(flow.EdgeNone, flow.CauseUserPause), want: target(reconcile.WaitUserPause, reconcile.Object{})},
		{name: "stop dispatch", item: unit(nil), wait: end(flow.EdgeNone, flow.CauseStopDispatch), want: target(reconcile.WaitDispatchStopped, reconcile.Object{})},
		{
			name: "target branch fault", item: unit(nil), wait: end(flow.EdgeNone, flow.CauseTargetBranchFault),
			want: target(reconcile.WaitTargetBranchFault, reconcile.Object{}),
		},
		{
			name: "engine stall record", item: unit(nil), wait: end(flow.EdgeNone, flow.CauseEngineStallRecord),
			want: target(reconcile.WaitStallRecord, reconcile.Object{}),
		},
		{name: "nothing left", item: unit(nil), wait: end(flow.EdgeNone, "")},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t)
			v := c.item
			v.Waits = []flow.WaitRecord{c.wait}
			r.flow.SetItems([]flow.ItemView{v})
			r.flow.SetSessionWaits(c.sessions)
			if c.err != nil {
				r.refused(c.err...)
				return
			}
			items := r.facts().Items
			if len(items) != 1 || !reflect.DeepEqual(items[0].Waits, c.want) {
				t.Errorf("Items %+v, want one with waits %+v", items, c.want)
			}
		})
	}

	for _, c := range []struct {
		name  string
		wait  flow.WaitRecord
		names []string
	}{
		{"session resume at", end(flow.EdgeInstant, flow.CauseResumeAt), []string{string(sess1)}},
		{"session on an item without dependency", to(flow.EdgeItem, string(unit2)), []string{string(sess1), string(unit2)}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t)
			r.flow.SetSessionWaits([]flow.SessionWait{{Session: sess1, Owner: ref(flow.ObjectUnit, projA, string(unit1)), Waits: []flow.WaitRecord{c.wait}}})
			r.refused(c.names...)
		})
	}
}
