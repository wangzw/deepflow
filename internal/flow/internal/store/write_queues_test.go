package store

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// TestQueueItemLifecycle checks that queue items are numbered in each project
// in the order they are added and that PutQueueItem replaces an item, taking
// and settling it, and refuses an unknown one.
func TestQueueItemLifecycle(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	item := func(project ids.ProjectID, owner Object, kind string) QueueItem {
		return QueueItem{
			Project: project, Owner: owner, Box: "architect", Category: "question", Kind: kind,
			Origin: &InputRef{Source: "agent", Project: project, Position: 4, Identity: "q-a"},
			Units:  []ids.ItemID{"unit-c", "unit-b"}, AwaitQuestions: []string{"q-b"}, AwaitPendings: []ids.PendingID{"pending-a"},
			HeldReason: "dependency", Dependency: &DependencyRef{Kind: "blocks", Waiting: "unit-c", Counterpart: "unit-b"},
			Payload: json.RawMessage(`{"text":"which base?"}`), CreatedAt: at(1),
		}
	}
	added := make([]QueueItem, 0, 4)
	for _, c := range []struct {
		q  QueueItem
		no int64
	}{
		{item(projectB, unitObject("unit-c"), "question"), 1},
		{item(projectA, unitObject("unit-c"), "question"), 1},
		{item(projectB, Object{Kind: "session", ID: "session-a"}, "handover"), 2},
		{item(projectB, unitObject("unit-b"), "question"), 3},
	} {
		want := c.q
		want.No = c.no
		got, err := inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (QueueItem, error) {
			return s.AddQueueItem(ctx, tx, c.q)
		})
		if err != nil || !sameRecord(got, want) {
			t.Fatalf("AddQueueItem %s %s: %+v, %v; want number %d", c.q.Project, c.q.Kind, got, err, c.no)
		}
		added = append(added, got)
	}
	handover := added[2]
	handover.TakenRun, handover.TakenAt = "run-a", ptr(at(2))
	if err := putIn(tn.first, s, s.PutQueueItem, handover); err != nil {
		t.Fatalf("PutQueueItem taking item 2: %v", err)
	}
	handover.SettledAt, handover.Settled, handover.Payload = ptr(at(3)), "delivered", nil
	if err := putIn(tn.first, s, s.PutQueueItem, handover); err != nil {
		t.Fatalf("PutQueueItem settling item 2: %v", err)
	}
	open, err := s.QueueItems(tn.first, nil, QueueFilter{Projects: []ids.ProjectID{projectB}, OpenOnly: true})
	if nos := numbers(open, func(q QueueItem) int64 { return q.No }); err != nil || !slices.Equal(nos, []int64{1, 3}) {
		t.Errorf("open items of %s: %v, %v; want [1 3]", projectB, nos, err)
	}
	got, err := s.QueueItems(tn.first, nil, QueueFilter{Owners: []Object{{Kind: "session", ID: "session-a"}}})
	if err != nil || len(got) != 1 || !sameRecord(got[0], handover) {
		t.Errorf("item 2 of %s: %+v, %v; want %+v", projectB, got, err, handover)
	}
	unknown := handover
	unknown.No = 9
	if err := putIn(tn.first, s, s.PutQueueItem, unknown); !errors.Is(err, ErrNotFound) {
		t.Errorf("PutQueueItem of an unknown item: %v, want ErrNotFound", err)
	}
	checkSeq(t, "after four additions, two changes and a refused one", s, 6)
}

// TestDeliveryReplyPosition checks that PutDelivery inserts and replaces a
// delivery, gives a reply the tenant's next reply position when it first
// appears, keeps that position, and refuses to change or drop a stored reply.
func TestDeliveryReplyPosition(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	delivery := func(project ids.ProjectID, ref, status string, reply *Reply) Delivery {
		return Delivery{
			Project: project, Kind: "words", Ref: ref, Session: "session-a", Item: "unit-a", Status: status,
			HeldFor: json.RawMessage(`{"plan":2}`), Reply: reply, CreatedAt: at(1), UpdatedAt: at(1),
		}
	}
	replyB := &Reply{Text: "done", By: "session", Run: "run-a", At: at(3), Position: 7}
	replyA := &Reply{Text: "later", By: "engine", At: at(2)}
	put := func(d Delivery) (Delivery, error) {
		return inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (Delivery, error) { return s.PutDelivery(ctx, tx, d) })
	}
	for _, c := range []struct {
		d        Delivery
		position int64
	}{
		{delivery(projectA, "tell-b", "waiting", nil), 0},
		{delivery(projectB, "tell-a", "delivered", replyA), 1},
		{delivery(projectA, "tell-b", "delivered", replyB), 2},
		{delivery(projectB, "tell-a", "answered", &Reply{Text: "later", By: "engine", At: at(2), Position: 0}), 1},
	} {
		want := c.d
		if c.position > 0 {
			want.Reply = ptr(*c.d.Reply)
			want.Reply.Position = c.position
		}
		if got, err := put(c.d); err != nil || !sameRecord(got, want) {
			t.Fatalf("PutDelivery %s %s: %+v, %v; want reply position %d", c.d.Ref, c.d.Status, got, err, c.position)
		}
	}
	for name, reply := range map[string]*Reply{
		"another text": {Text: "now", By: "engine", At: at(2)},
		"another time": {Text: "later", By: "engine", At: at(4)},
		"no reply":     nil,
	} {
		if _, err := put(delivery(projectB, "tell-a", "answered", reply)); !errors.Is(err, ErrConflict) {
			t.Errorf("PutDelivery with %s: %v, want ErrConflict", name, err)
		}
	}
	checkSeq(t, "after four puts and three refused ones", s, 4)
	got, last, err := s.RepliesAfter(tn.first, nil, 0, 10)
	wantA, wantB := delivery(projectB, "tell-a", "answered", ptr(*replyA)), delivery(projectA, "tell-b", "delivered", ptr(*replyB))
	wantA.Reply.Position, wantB.Reply.Position = 1, 2
	if err != nil || last != 2 || !sameRecord(got, []Delivery{wantA, wantB}) {
		t.Errorf("RepliesAfter 0: %+v, %d, %v; want tell-a and tell-b as put, up to 2", got, last, err)
	}
}

// TestActionQueueWritesValidate checks that every write of actions, timers,
// queue items and deliveries refuses a record without a required field or
// with a JSON field that is not JSON, naming the field and writing nothing.
func TestActionQueueWritesValidate(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	action := Action{Key: "act-a", Kind: "notify", Object: unitObject("unit-a"), Status: "pending", RecordedAt: at(1)}
	timer := Timer{Project: projectA, Key: "timer-a", Kind: "look", DueAt: at(1), CreatedAt: at(1)}
	item := QueueItem{Project: projectA, No: 1, Owner: unitObject("unit-a"), Box: "architect", Kind: "question", CreatedAt: at(1)}
	delivery := Delivery{Project: projectA, Kind: "words", Ref: "tell-a", CreatedAt: at(1), UpdatedAt: at(1)}
	cases := slices.Concat(
		missing(withoutAdded(s.AddAction), action, "Key", "Kind", "Status"),
		withoutKind(withoutAdded(s.AddAction), action, "Object"),
		notJSON(withoutAdded(s.AddAction), action, "Payload", "Result"),
		missing(withoutRecord(s.PutAction), action, "Key", "Status"),
		notJSON(withoutRecord(s.PutAction), action, "Result"),
		missing(s.PutTimer, timer, "Key"),
		notJSON(s.PutTimer, timer, "Payload"),
		withoutKind(withoutRecord(s.AddQueueItem), item, "Owner"),
		missing(withoutRecord(s.AddQueueItem), item, "Box", "Kind"),
		notJSON(withoutRecord(s.AddQueueItem), item, "Payload"),
		withoutKind(s.PutQueueItem, item, "Owner"),
		missing(s.PutQueueItem, item, "Box", "Kind"),
		notJSON(s.PutQueueItem, item, "Payload"),
		missing(withoutRecord(s.PutDelivery), delivery, "Kind", "Ref"),
		notJSON(withoutRecord(s.PutDelivery), delivery, "HeldFor"),
	)
	for _, c := range cases {
		err := s.Transact(tn.first, c.write)
		if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), c.field) {
			t.Errorf("%s: %v, want ErrInvalid naming it", c.field, err)
		}
	}
	checkSeq(t, "after the refused writes", s, 0)
}

// withoutKind returns a case for each of the named Object fields of base:
// write with base, that field's Kind empty and its ID kept.
func withoutKind[Rec any](write func(context.Context, *gorm.DB, Rec) error, base Rec, names ...string) []invalidCase {
	cases := changed(write, base, names, func(f reflect.Value) { f.FieldByName("Kind").SetZero() })
	for i := range cases {
		cases[i].field += ".Kind"
	}
	return cases
}
