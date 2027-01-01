package store

import (
	"errors"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func unitObject(id string) Object { return Object{Kind: "unit", ID: id} }

// TestActionAndTimerReads checks the filters and orders of the reads of actions
// and timers, the actions due by a time and the next timer.
func TestActionAndTimerReads(t *testing.T) {
	tn := openTenants(t)
	ctx, s := tn.first, newStore(t, tn.db)
	zone := time.FixedZone("UTC+8", 8*60*60)
	service := Object{Kind: "service"}
	seed(t, tn.db.WithContext(ctx),
		&actionRow{Action: Action{
			Key: "act-e", Seq: 5, Project: projectA, Kind: "start-engineer", Object: unitObject("unit-b"), Status: "done",
			NextTryAt: ptr(at(1)), FinishedAt: ptr(at(3)),
		}},
		&actionRow{Action: Action{
			Key: "act-b", Seq: 3, Project: projectB, Kind: "prepare-worktree", Object: unitObject("unit-c"), Status: "retrying",
			NextTryAt: ptr(at(10)),
		}},
		&actionRow{Action: Action{Key: "act-d", Seq: 4, Kind: "notify", Object: service, Status: "retrying", NextTryAt: ptr(at(5).In(zone))}},
		&actionRow{Action: Action{Key: "act-a", Seq: 2, Project: projectA, Kind: "notify", Object: unitObject("unit-b"), Status: "pending"}},
		&actionRow{Action: Action{
			Key: "act-c", Seq: 1, Project: projectA, Kind: "prepare-worktree", Object: unitObject("unit-a"), Status: "done",
			FinishedAt: ptr(at(2)),
		}},
		&timerRow{Timer: Timer{Project: projectA, Key: "timer-c", Kind: "look", Object: unitObject("unit-a"), DueAt: at(7)}},
		&timerRow{Timer: Timer{Project: projectA, Key: "timer-a", Kind: "retry", Object: unitObject("unit-b"), DueAt: at(3)}},
		&timerRow{Timer: Timer{Project: projectB, Key: "timer-b", Kind: "look", Object: unitObject("unit-c"), DueAt: at(5)}},
		&timerRow{Timer: Timer{Key: "timer-d", Kind: "retry", Object: service, DueAt: at(3)}},
	)

	checkFilters(t, ctx, s.Actions, func(a Action) string { return string(a.Key) }, []filterCase[ActionFilter]{
		{"every action", ActionFilter{}, []string{"act-c", "act-a", "act-b", "act-d", "act-e"}},
		{"after", ActionFilter{After: 2}, []string{"act-b", "act-d", "act-e"}},
		{"limit", ActionFilter{Limit: 2}, []string{"act-c", "act-a"}},
		{"after and limit", ActionFilter{After: 1, Limit: 2}, []string{"act-a", "act-b"}},
		{"project", ActionFilter{Projects: []ids.ProjectID{projectA}}, []string{"act-c", "act-a", "act-e"}},
		{"service level", ActionFilter{Projects: []ids.ProjectID{""}}, []string{"act-d"}},
		{"object", ActionFilter{Objects: []Object{unitObject("unit-b")}}, []string{"act-a", "act-e"}},
		{"objects", ActionFilter{Objects: []Object{unitObject("unit-a"), unitObject("unit-c")}}, []string{"act-c", "act-b"}},
		{"object of another kind", ActionFilter{Objects: []Object{{Kind: "task", ID: "unit-b"}}}, nil},
		{"empty object list", ActionFilter{Objects: []Object{}}, nil},
		{"kind", ActionFilter{Kinds: []string{"prepare-worktree"}}, []string{"act-c", "act-b"}},
		{"unfinished", ActionFilter{Unfinished: true}, []string{"act-a", "act-b", "act-d"}},
		{"due", ActionFilter{DueBy: ptr(at(5))}, []string{"act-a", "act-d"}},
		{"due, in another zone", ActionFilter{DueBy: ptr(at(5).In(zone))}, []string{"act-a", "act-d"}},
		{"just before due", ActionFilter{DueBy: ptr(at(5).Add(-time.Nanosecond))}, []string{"act-a"}},
		{"project, kinds and unfinished", ActionFilter{
			Projects: []ids.ProjectID{projectA}, Kinds: []string{"notify", "start-engineer"}, Unfinished: true,
		}, []string{"act-a"}},
	})
	if _, err := s.Actions(ctx, nil, ActionFilter{Limit: -1}); !errors.Is(err, ErrInvalid) {
		t.Errorf("Actions with limit -1: error %v, want ErrInvalid", err)
	}
	if a, err := s.Action(ctx, nil, "act-b"); err != nil || a.Project != projectB || a.Object != unitObject("unit-c") {
		t.Errorf("Action(act-b) = %+v, %v, want project-b's action on unit-c", a, err)
	}
	if _, err := s.Action(ctx, nil, "act-x"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Action(act-x): error %v, want ErrNotFound", err)
	}

	checkFilters(t, ctx, s.Timers, func(tm Timer) string { return string(tm.Project) + "/" + tm.Key }, []filterCase[TimerFilter]{
		{"every timer", TimerFilter{}, []string{"/timer-d", "project-a/timer-a", "project-b/timer-b", "project-a/timer-c"}},
		{"due", TimerFilter{DueBy: ptr(at(5))}, []string{"/timer-d", "project-a/timer-a", "project-b/timer-b"}},
		{"kind", TimerFilter{Kinds: []string{"look"}}, []string{"project-b/timer-b", "project-a/timer-c"}},
		{"objects", TimerFilter{Objects: []Object{unitObject("unit-a"), unitObject("unit-c")}}, []string{"project-b/timer-b", "project-a/timer-c"}},
		{"project", TimerFilter{Projects: []ids.ProjectID{projectA}}, []string{"project-a/timer-a", "project-a/timer-c"}},
		{"service level", TimerFilter{Projects: []ids.ProjectID{""}}, []string{"/timer-d"}},
	})
	if tm, ok, err := s.NextTimer(ctx, nil); err != nil || !ok || tm.Key != "timer-d" || !tm.DueAt.Equal(at(3)) {
		t.Errorf("NextTimer = %+v, %t, %v, want timer-d", tm, ok, err)
	}
	if tm, ok, err := s.NextTimer(tn.second, nil); err != nil || ok {
		t.Errorf("NextTimer in a tenant without timers = %+v, %t, %v, want none", tm, ok, err)
	}
}

// TestQueueAndDeliveryReads checks the filters and orders of the reads of queue
// items and deliveries, the items naming any of some units among them.
func TestQueueAndDeliveryReads(t *testing.T) {
	tn := openTenants(t)
	ctx, s := tn.first, newStore(t, tn.db)
	session := Object{Kind: "session", ID: "session-a"}
	seed(t, tn.db.WithContext(ctx),
		&queueItemRow{QueueItem: QueueItem{
			Project: projectA, No: 2, Owner: unitObject("unit-a"), Box: "queue", Kind: "review",
			Units: []ids.ItemID{"unit-a", "unit-b"}, SettledAt: ptr(at(4)),
		}},
		&queueItemRow{QueueItem: QueueItem{
			Project: projectA, No: 1, Owner: Object{Kind: "task", ID: "task-a"}, Box: "mailbox", Kind: "note",
			Units: []ids.ItemID{"unit-c"},
		}},
		&queueItemRow{QueueItem: QueueItem{Project: projectB, No: 1, Owner: unitObject("unit-c"), Box: "queue", Kind: "review"}},
		&queueItemRow{QueueItem: QueueItem{Project: projectA, No: 3, Owner: session, Box: "handover", Kind: "retake", Units: []ids.ItemID{"unit-b"}}},
		ptr(newDeliveryRow(Delivery{
			Project: projectA, Kind: "question", Ref: "q-b", Session: "session-a", Item: "unit-a", CreatedAt: at(1), DeliveredAt: ptr(at(2)),
		})),
		ptr(newDeliveryRow(Delivery{Project: projectA, Kind: "words", Ref: "w-a", Session: "session-b", Item: "unit-b", CreatedAt: at(3)})),
		ptr(newDeliveryRow(Delivery{Project: projectB, Kind: "question", Ref: "q-a", Session: "session-a", Item: "unit-c", CreatedAt: at(2)})),
	)

	checkFilters(t, ctx, s.QueueItems, func(q QueueItem) string { return projectNo(q.Project, q.No) }, []filterCase[QueueFilter]{
		{"every item", QueueFilter{}, []string{"project-a/1", "project-a/2", "project-a/3", "project-b/1"}},
		{"owners", QueueFilter{Owners: []Object{unitObject("unit-a"), session}}, []string{"project-a/2", "project-a/3"}},
		{"owner of another kind", QueueFilter{Owners: []Object{{Kind: "task", ID: "unit-a"}}}, nil},
		{"one unit", QueueFilter{Units: []ids.ItemID{"unit-b"}}, []string{"project-a/2", "project-a/3"}},
		{"units named or owning", QueueFilter{Units: []ids.ItemID{"unit-c", "unit-x"}}, []string{"project-a/1"}},
		{"empty unit list", QueueFilter{Units: []ids.ItemID{}}, nil},
		{"box", QueueFilter{Boxes: []string{"queue"}}, []string{"project-a/2", "project-b/1"}},
		{"open", QueueFilter{OpenOnly: true}, []string{"project-a/1", "project-a/3", "project-b/1"}},
		{
			"project, boxes and open",
			QueueFilter{Projects: []ids.ProjectID{projectA}, Boxes: []string{"queue", "handover"}, OpenOnly: true},
			[]string{"project-a/3"},
		},
	})
	checkFilters(t, ctx, s.Deliveries, func(d Delivery) string { return d.Ref }, []filterCase[DeliveryFilter]{
		{"every delivery", DeliveryFilter{}, []string{"q-b", "q-a", "w-a"}},
		{"kind", DeliveryFilter{Kinds: []string{"words"}}, []string{"w-a"}},
		{"refs", DeliveryFilter{Refs: []string{"q-a", "q-b"}}, []string{"q-b", "q-a"}},
		{"items", DeliveryFilter{Items: []ids.ItemID{"unit-a", "unit-b"}}, []string{"q-b", "w-a"}},
		{"session", DeliveryFilter{Sessions: []ids.SessionID{"session-a"}}, []string{"q-b", "q-a"}},
		{"undelivered", DeliveryFilter{UndeliveredOnly: true}, []string{"q-a", "w-a"}},
		{"project and session", DeliveryFilter{Projects: []ids.ProjectID{projectA}, Sessions: []ids.SessionID{"session-a"}}, []string{"q-b"}},
		{"service level", DeliveryFilter{Projects: []ids.ProjectID{""}}, nil},
	})
}
