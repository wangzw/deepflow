package reconcile_test

import (
	"errors"
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/reconciletest"
)

// TestDeadEndAnomalies checks that only dead ends at sessions, at merge
// segments and in item-less cycles are reported, once per unit and on the
// unit, that the read-at-once exclusions apply and that someone handling the
// unit does not exempt it.
func TestDeadEndAnomalies(t *testing.T) {
	now := onReadAt(30)
	unit := func(id string) reconcile.Object { return onReadObj("p1", reconcile.ObjectItem, id) }
	u1, u2 := unit("u1"), unit("u2")
	session := onReadObj("p1", reconcile.ObjectSession, "s1")
	segment := onReadObj("p1", reconcile.ObjectMergeSegment, "g1")
	entry := onReadObj("p1", reconcile.ObjectTrainEntry, "e1")
	queue := onReadWait(reconcile.WaitSessionQueue, session, onReadAt(5))
	waiting := func(u reconcile.Object, since int) []reconciletest.SnapshotOption {
		return []reconciletest.SnapshotOption{
			reconciletest.WithOpenItem(reconcile.OpenItemFact{Object: u, Type: reconcile.ItemUnit, Since: onReadAt(since)}),
			reconciletest.WithItem(reconcile.FlowItem{Object: u, Kind: reconcile.ItemUnit, Waits: []reconcile.WaitFact{queue}}),
		}
	}
	dead := func(u, node reconcile.Object, r reconcile.DeadEndReason) reconcile.DeadEnd {
		return reconcile.DeadEnd{Unit: u, Node: node, Reason: r}
	}
	found := func(key reconcile.CauseKey, u reconcile.Object, since int, w ...reconcile.WaitFact) reconcile.Anomaly {
		return reconcile.Anomaly{
			Key: key, Source: reconcile.SourceReconcile, Since: now,
			Affected: []reconcile.Affected{{Object: u, Waiting: w, Since: onReadAt(since)}},
		}
	}
	onU1 := []reconcile.Anomaly{found("item-unexplained:u1", u1, 1, queue)}
	action := reconcile.FlowAction{ID: "a1", Item: u1, CreatedAt: onReadAt(2)}
	actionWait := onReadWait(reconcile.WaitAction, onReadObj("p1", reconcile.ObjectAction, "a1"), onReadAt(2))
	deferred := reconcile.StallFact{
		Key: "stall-deferred-input:x", DeferredInput: true,
		Affected: []reconcile.Affected{{Object: u1}},
	}

	cases := []struct {
		name  string
		extra []reconciletest.SnapshotOption
		dead  []reconcile.DeadEnd
		want  []reconcile.Anomaly
	}{
		{"session", nil, []reconcile.DeadEnd{dead(u1, session, reconcile.DeadEndNoWaits)}, onU1},
		{"missing session", nil, []reconcile.DeadEnd{dead(u1, session, reconcile.DeadEndMissingTarget)}, onU1},
		{"merge segment", nil, []reconcile.DeadEnd{dead(u1, segment, reconcile.DeadEndNoWaits)}, onU1},
		{"item-less cycle", nil, []reconcile.DeadEnd{dead(u1, entry, reconcile.DeadEndObjectCycle)}, onU1},
		{"item", nil, []reconcile.DeadEnd{dead(u1, unit("ghost"), reconcile.DeadEndMissingTarget)}, nil},
		{"unit reached back", nil, []reconcile.DeadEnd{dead(u1, u1, reconcile.DeadEndNoWaits)}, nil},
		{"train entry", nil, []reconcile.DeadEnd{dead(u1, entry, reconcile.DeadEndNoWaits)}, nil},
		{
			"unprocessed changes",
			[]reconciletest.SnapshotOption{reconciletest.WithUnprocessed(u1)},
			[]reconcile.DeadEnd{dead(u1, session, reconcile.DeadEndNoWaits)},
			nil,
		},
		{
			"deferred input",
			[]reconciletest.SnapshotOption{reconciletest.WithStall(deferred)},
			[]reconcile.DeadEnd{dead(u1, session, reconcile.DeadEndNoWaits)},
			nil,
		},
		{
			"managed",
			[]reconciletest.SnapshotOption{reconciletest.WithAction(action)},
			[]reconcile.DeadEnd{dead(u1, session, reconcile.DeadEndNoWaits)},
			[]reconcile.Anomaly{found("item-unexplained:u1", u1, 1, queue, actionWait)},
		},
		{"two dead ends of one unit", nil, []reconcile.DeadEnd{
			dead(u1, session, reconcile.DeadEndNoWaits), dead(u1, segment, reconcile.DeadEndMissingTarget),
		}, onU1},
		{"sorted by key", waiting(u2, 3), []reconcile.DeadEnd{
			dead(u2, segment, reconcile.DeadEndNoWaits), dead(u1, session, reconcile.DeadEndNoWaits),
		}, []reconcile.Anomaly{onU1[0], found("item-unexplained:u2", u2, 3, queue)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := reconciletest.NewSnapshot(now, append(waiting(u1, 1), tc.extra...)...)
			got, err := reconcile.DeadEndAnomalies(s, tc.dead)
			if err != nil {
				t.Fatalf("DeadEndAnomalies: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("anomalies:\n got %+v\nwant %+v", got, tc.want)
			}
		})
	}

	t.Run("unit that cannot be keyed", func(t *testing.T) {
		bad := unit("bad id")
		s := reconciletest.NewSnapshot(now, waiting(bad, 1)...)
		got, err := reconcile.DeadEndAnomalies(s, []reconcile.DeadEnd{dead(bad, session, reconcile.DeadEndNoWaits)})
		if !errors.Is(err, reconcile.ErrInvalidCauseKey) || got != nil {
			t.Errorf("got %+v, %v; want nil and ErrInvalidCauseKey", got, err)
		}
	})
}
