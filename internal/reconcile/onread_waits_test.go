package reconcile_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/reconciletest"
)

var onReadT0 = time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)

func onReadAt(minutes int) time.Time { return onReadT0.Add(time.Duration(minutes) * time.Minute) }

func onReadObj(project ids.ProjectID, kind reconcile.ObjectKind, id string) reconcile.Object {
	return reconcile.Object{Project: project, Kind: kind, ID: id}
}

func onReadWait(kind reconcile.WaitTargetKind, o reconcile.Object, since time.Time) reconcile.WaitFact {
	return reconcile.WaitFact{Target: reconcile.WaitTarget{Kind: kind, Object: o}, Since: since}
}

func onReadWithSession(f reconcile.SessionFact) reconciletest.SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Agent.Sessions = append(s.Agent.Sessions, f) }
}

func onReadWithExternal(f reconcile.ExternalProjectFact) reconciletest.SnapshotOption {
	return func(s *reconcile.Snapshot) { s.External.Projects = append(s.External.Projects, f) }
}

func onReadWithSessionWaits(f reconcile.SessionWaitFact) reconciletest.SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Flow.SessionWaits = append(s.Flow.SessionWaits, f) }
}

func onReadWithSegment(f reconcile.SegmentFact) reconciletest.SnapshotOption {
	return func(s *reconcile.Snapshot) { s.Train.Segments = append(s.Train.Segments, f) }
}

// TestDirectWaits checks that each source adds its wait to the object it
// names and nothing else: an item, a train entry, a session (its recorded
// waits and its runs) and a merge segment. It also checks that a wait for an
// answer is dated from its pending item, that a released hold, an answered
// pending item and a ledger dependency add nothing, that an action starting a
// session is a wait of the session only when flow records it for the session,
// and that a target appears once per object.
func TestDirectWaits(t *testing.T) {
	u1 := onReadObj("p1", reconcile.ObjectItem, "u1")
	u2 := onReadObj("p1", reconcile.ObjectItem, "u2")
	t1 := onReadObj("p1", reconcile.ObjectItem, "t1")
	e1 := onReadObj("p1", reconcile.ObjectTrainEntry, "e1")
	g1 := onReadObj("p1", reconcile.ObjectMergeSegment, "g1")
	s1 := onReadObj("p1", reconcile.ObjectSession, "s1")
	arch := onReadObj("p1", reconcile.ObjectSession, "arch")
	a1 := onReadObj("p1", reconcile.ObjectAction, "a1")
	r1 := onReadObj("p1", reconcile.ObjectRun, "r1")
	counterpart := ids.ItemID("u2")
	released := onReadAt(9)

	dep := onReadWait(reconcile.WaitDependency, u2, onReadAt(1))
	dep.Detail = "recorded"
	order := onReadWait(reconcile.WaitTrainOrder, u2, onReadAt(2))
	holdOpen := onReadWait(reconcile.WaitHoldOpen, reconcile.Object{}, onReadAt(3))
	recordedAction := onReadWait(reconcile.WaitAction, a1, onReadAt(1))
	recordedAction.Detail = "recorded"
	recordedRun := onReadWait(reconcile.WaitRun, r1, onReadAt(1))
	recordedRun.Detail = "recorded"
	otherSession := onReadWait(reconcile.WaitSessionQueue, s1, onReadAt(2))
	landing := onReadWait(reconcile.WaitAction, onReadObj("p1", reconcile.ObjectAction, "land"), onReadAt(2))
	answer := reconcile.WaitFact{Target: reconcile.WaitTarget{Kind: reconcile.WaitUserAnswer, Pending: "q1"}, Since: onReadAt(5)}
	queue := reconcile.QueueEntryFact{
		Object: onReadObj("p1", reconcile.ObjectQueueEntry, "qe1"), Session: "arch", Item: "u1", Since: onReadAt(7),
	}
	laterQueue := queue
	laterQueue.Since = onReadAt(8)

	for _, c := range []struct {
		name string
		opts []reconciletest.SnapshotOption
		of   reconcile.Object
		want []reconcile.WaitFact
	}{
		{"nothing", nil, u1, nil},
		{
			"recorded by flow",
			[]reconciletest.SnapshotOption{reconciletest.WithItem(reconcile.FlowItem{Object: u1, Waits: []reconcile.WaitFact{dep}})},
			u1,
			[]reconcile.WaitFact{dep},
		},
		{
			"recorded by train",
			[]reconciletest.SnapshotOption{reconciletest.WithTrainEntry(reconcile.TrainEntryFact{Object: e1, Waits: []reconcile.WaitFact{order}})},
			e1,
			[]reconcile.WaitFact{order},
		},
		{
			"hold naming a counterpart",
			[]reconciletest.SnapshotOption{reconciletest.WithHold(reconcile.HoldFact{
				Project: "p1", Item: "u1", Counterpart: &counterpart, At: onReadAt(3),
			})},
			u1,
			[]reconcile.WaitFact{onReadWait(reconcile.WaitHoldCounterpart, u2, onReadAt(3))},
		},
		{
			"hold naming none",
			[]reconciletest.SnapshotOption{reconciletest.WithHold(reconcile.HoldFact{Project: "p1", Item: "u1", At: onReadAt(3)})},
			u1,
			[]reconcile.WaitFact{holdOpen},
		},
		{
			"released hold",
			[]reconciletest.SnapshotOption{reconciletest.WithHold(reconcile.HoldFact{
				Project: "p1", Item: "u1", Counterpart: &counterpart, At: onReadAt(3), ReleasedAt: &released,
			})},
			u1, nil,
		},
		{
			"unanswered pending item",
			[]reconciletest.SnapshotOption{reconciletest.WithPending(reconcile.PendingFact{
				Project: "p1", ID: "q1", Items: []ids.ItemID{"u2", "u1"}, Unanswered: true, Since: onReadAt(5),
			})},
			u1,
			[]reconcile.WaitFact{answer},
		},
		{
			"answered pending item",
			[]reconciletest.SnapshotOption{reconciletest.WithPending(reconcile.PendingFact{
				Project: "p1", ID: "q1", Items: []ids.ItemID{"u1"},
			})},
			u1, nil,
		},
		{
			"run of a session the item owns",
			[]reconciletest.SnapshotOption{
				onReadWithSession(reconcile.SessionFact{Object: s1, Owner: u1}),
				reconciletest.WithRun(reconcile.RunFact{ID: "r1", Project: "p1", Session: "s1", StartedAt: onReadAt(4)}),
			},
			u1,
			[]reconcile.WaitFact{onReadWait(reconcile.WaitRun, r1, onReadAt(4))},
		},
		{
			"run of a session another item owns",
			[]reconciletest.SnapshotOption{
				onReadWithSession(reconcile.SessionFact{Object: s1, Owner: u2}),
				reconciletest.WithRun(reconcile.RunFact{ID: "r1", Project: "p1", Session: "s1", StartedAt: onReadAt(4)}),
			},
			u1, nil,
		},
		{
			"action not done",
			[]reconciletest.SnapshotOption{reconciletest.WithAction(reconcile.FlowAction{ID: "a1", Item: u1, CreatedAt: onReadAt(6)})},
			u1,
			[]reconcile.WaitFact{onReadWait(reconcile.WaitAction, a1, onReadAt(6))},
		},
		{
			"architect queue entry",
			[]reconciletest.SnapshotOption{reconciletest.WithQueueEntry(queue)},
			u1,
			[]reconcile.WaitFact{onReadWait(reconcile.WaitSessionQueue, arch, onReadAt(7))},
		},
		{
			"architect queue entry naming no unit",
			[]reconciletest.SnapshotOption{reconciletest.WithQueueEntry(reconcile.QueueEntryFact{
				Object: onReadObj("p1", reconcile.ObjectQueueEntry, "qe2"), Session: "arch", Since: onReadAt(7),
			})},
			onReadObj("p1", reconcile.ObjectItem, ""), nil,
		},
		{
			"recorded by flow for a session",
			[]reconciletest.SnapshotOption{onReadWithSessionWaits(reconcile.SessionWaitFact{
				Object: arch, Waits: []reconcile.WaitFact{otherSession},
			})},
			arch,
			[]reconcile.WaitFact{otherSession},
		},
		{
			"run of the session",
			[]reconciletest.SnapshotOption{
				onReadWithSession(reconcile.SessionFact{Object: arch, Owner: t1}),
				reconciletest.WithRun(reconcile.RunFact{ID: "r1", Project: "p1", Session: "arch", StartedAt: onReadAt(4)}),
			},
			arch,
			[]reconcile.WaitFact{onReadWait(reconcile.WaitRun, r1, onReadAt(4))},
		},
		{
			"action starting a session of the owner",
			[]reconciletest.SnapshotOption{
				onReadWithSession(reconcile.SessionFact{Object: arch, Owner: t1}),
				reconciletest.WithAction(reconcile.FlowAction{ID: "a1", Item: t1, CreatedAt: onReadAt(6), StartsSession: true}),
			},
			arch, nil,
		},
		{
			"action starting one of two sessions of the owner",
			[]reconciletest.SnapshotOption{
				onReadWithSession(reconcile.SessionFact{Object: s1, Owner: u1}),
				onReadWithSession(reconcile.SessionFact{Object: onReadObj("p1", reconcile.ObjectSession, "rv"), Owner: u1}),
				reconciletest.WithAction(reconcile.FlowAction{ID: "a1", Item: u1, CreatedAt: onReadAt(6), StartsSession: true}),
			},
			s1, nil,
		},
		{
			"action recorded by flow for the session it starts",
			[]reconciletest.SnapshotOption{
				onReadWithSession(reconcile.SessionFact{Object: arch, Owner: t1}),
				onReadWithSessionWaits(reconcile.SessionWaitFact{Object: arch, Waits: []reconcile.WaitFact{recordedAction}}),
				reconciletest.WithAction(reconcile.FlowAction{ID: "a1", Item: t1, CreatedAt: onReadAt(6), StartsSession: true}),
			},
			arch,
			[]reconcile.WaitFact{recordedAction},
		},
		{
			"run recorded for a session and shown by a fact",
			[]reconciletest.SnapshotOption{
				onReadWithSessionWaits(reconcile.SessionWaitFact{Object: arch, Waits: []reconcile.WaitFact{recordedRun}}),
				reconciletest.WithRun(reconcile.RunFact{ID: "r1", Project: "p1", Session: "arch", StartedAt: onReadAt(4)}),
			},
			arch,
			[]reconcile.WaitFact{recordedRun},
		},
		{
			"recorded by train for a merge segment",
			[]reconciletest.SnapshotOption{onReadWithSegment(reconcile.SegmentFact{Object: g1, Waits: []reconcile.WaitFact{landing}})},
			g1,
			[]reconcile.WaitFact{landing},
		},
		{
			"ledger dependency",
			[]reconciletest.SnapshotOption{reconciletest.WithDependency(reconcile.DependencyFact{
				Project: "p1", From: "u1", To: "u2", Value: reconcile.NotMet, Since: onReadAt(1),
			})},
			u1, nil,
		},
		{
			"fact of another project",
			[]reconciletest.SnapshotOption{reconciletest.WithHold(reconcile.HoldFact{Project: "p2", Item: "u1", At: onReadAt(3)})},
			u1, nil,
		},
		{
			"target recorded by flow and shown by a fact",
			[]reconciletest.SnapshotOption{
				reconciletest.WithItem(reconcile.FlowItem{Object: u1, Waits: []reconcile.WaitFact{recordedAction}}),
				reconciletest.WithHold(reconcile.HoldFact{Project: "p1", Item: "u1", At: onReadAt(3)}),
				reconciletest.WithAction(reconcile.FlowAction{ID: "a1", Item: u1, CreatedAt: onReadAt(6)}),
			},
			u1,
			[]reconcile.WaitFact{recordedAction, holdOpen},
		},
		{
			"target shown twice",
			[]reconciletest.SnapshotOption{reconciletest.WithQueueEntry(queue), reconciletest.WithQueueEntry(laterQueue)},
			u1,
			[]reconcile.WaitFact{onReadWait(reconcile.WaitSessionQueue, arch, onReadAt(7))},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := reconcile.DirectWaits(reconciletest.NewSnapshot(onReadT0, c.opts...)).Of(c.of)
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("Of(%v) = %+v, want %+v", c.of, got, c.want)
			}
		})
	}

	if got := (reconcile.WaitIndex{}).Of(u1); got != nil {
		t.Errorf("zero index Of(u1) = %+v, want nil", got)
	}
	index := reconcile.DirectWaits(reconciletest.NewSnapshot(onReadT0,
		reconciletest.WithItem(reconcile.FlowItem{Object: u1, Waits: []reconcile.WaitFact{dep}})))
	index.Of(u1)[0].Detail = "changed"
	if got := index.Of(u1); got[0].Detail != "recorded" {
		t.Errorf("Of(u1) after changing a returned slice = %+v", got)
	}
}

// TestManagedItems checks that an action not done, an architect queue entry
// or an unanswered pending item naming the item makes it handled, and that
// nothing else does.
func TestManagedItems(t *testing.T) {
	u1 := onReadObj("p1", reconcile.ObjectItem, "u1")
	u2 := onReadObj("p1", reconcile.ObjectItem, "u2")
	qe := onReadObj("p1", reconcile.ObjectQueueEntry, "qe1")
	counterpart := ids.ItemID("u2")

	for _, c := range []struct {
		name string
		opts []reconciletest.SnapshotOption
		want bool
	}{
		{"nothing", nil, false},
		{
			"action not done on it",
			[]reconciletest.SnapshotOption{reconciletest.WithAction(reconcile.FlowAction{ID: "a1", Item: u1})},
			true,
		},
		{
			"action on another item",
			[]reconciletest.SnapshotOption{reconciletest.WithAction(reconcile.FlowAction{ID: "a1", Item: u2})},
			false,
		},
		{
			"queue entry naming it",
			[]reconciletest.SnapshotOption{reconciletest.WithQueueEntry(reconcile.QueueEntryFact{Object: qe, Session: "arch", Item: "u1"})},
			true,
		},
		{
			"queue entry naming another item",
			[]reconciletest.SnapshotOption{reconciletest.WithQueueEntry(reconcile.QueueEntryFact{Object: qe, Session: "arch", Item: "u2"})},
			false,
		},
		{
			"unanswered pending item naming it",
			[]reconciletest.SnapshotOption{reconciletest.WithPending(reconcile.PendingFact{
				Project: "p1", ID: "q1", Items: []ids.ItemID{"u2", "u1"}, Unanswered: true,
			})},
			true,
		},
		{
			"answered pending item naming it",
			[]reconciletest.SnapshotOption{reconciletest.WithPending(reconcile.PendingFact{
				Project: "p1", ID: "q1", Items: []ids.ItemID{"u1"},
			})},
			false,
		},
		{
			"pending item of another project",
			[]reconciletest.SnapshotOption{reconciletest.WithPending(reconcile.PendingFact{
				Project: "p2", ID: "q1", Items: []ids.ItemID{"u1"}, Unanswered: true,
			})},
			false,
		},
		{
			"hold and run only",
			[]reconciletest.SnapshotOption{
				reconciletest.WithHold(reconcile.HoldFact{Project: "p1", Item: "u1", Counterpart: &counterpart, At: onReadT0}),
				onReadWithSession(reconcile.SessionFact{Object: onReadObj("p1", reconcile.ObjectSession, "s1"), Owner: u1}),
				reconciletest.WithRun(reconcile.RunFact{ID: "r1", Project: "p1", Session: "s1", StartedAt: onReadT0}),
			},
			false,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := reconcile.Managed(reconciletest.NewSnapshot(onReadT0, c.opts...), u1); got != c.want {
				t.Errorf("Managed(u1) = %v, want %v", got, c.want)
			}
		})
	}
}

// TestDeferUnprocessedChanges checks that changes after the processing
// position, external changes pending and a deferred input each leave out the
// read-at-once judgements of exactly their own objects.
func TestDeferUnprocessedChanges(t *testing.T) {
	u1 := onReadObj("p1", reconcile.ObjectItem, "u1")
	u2 := onReadObj("p1", reconcile.ObjectItem, "u2")
	e1 := onReadObj("p1", reconcile.ObjectTrainEntry, "e1")
	other := onReadObj("p2", reconcile.ObjectItem, "u1")

	type probe struct {
		o    reconcile.Object
		want bool
	}
	for _, c := range []struct {
		name   string
		opts   []reconciletest.SnapshotOption
		probes []probe
	}{
		{"nothing", nil, []probe{{u1, false}, {e1, false}, {other, false}}},
		{
			"unprocessed item",
			[]reconciletest.SnapshotOption{reconciletest.WithUnprocessed(u1)},
			[]probe{{u1, true}, {u2, false}, {e1, false}, {other, false}},
		},
		{
			"unprocessed entry",
			[]reconciletest.SnapshotOption{reconciletest.WithUnprocessed(e1)},
			[]probe{{e1, true}, {u1, false}},
		},
		{
			"external changes pending",
			[]reconciletest.SnapshotOption{onReadWithExternal(reconcile.ExternalProjectFact{Project: "p1", ChangesPending: true})},
			[]probe{{u1, true}, {e1, true}, {other, false}},
		},
		{
			"external changes processed",
			[]reconciletest.SnapshotOption{onReadWithExternal(reconcile.ExternalProjectFact{Project: "p1", LastRoundOK: true})},
			[]probe{{u1, false}},
		},
		{
			"deferred input",
			[]reconciletest.SnapshotOption{reconciletest.WithStall(reconcile.StallFact{
				Since: onReadT0, DeferredInput: true, Affected: []reconcile.Affected{{Object: u1}},
			})},
			[]probe{{u1, true}, {u2, false}, {other, false}},
		},
		{
			"stall record of something else",
			[]reconciletest.SnapshotOption{reconciletest.WithStall(reconcile.StallFact{
				Since: onReadT0, Affected: []reconcile.Affected{{Object: u1}},
			})},
			[]probe{{u1, false}},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := reconciletest.NewSnapshot(onReadT0, c.opts...)
			for _, p := range c.probes {
				if got := reconcile.OnReadExcluded(s, p.o); got != p.want {
					t.Errorf("OnReadExcluded(%v) = %v, want %v", p.o, got, p.want)
				}
			}
		})
	}
}
