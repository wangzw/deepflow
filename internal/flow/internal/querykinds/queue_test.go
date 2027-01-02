package querykinds_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// TestQueueItemKind checks flow.queue_item: the JSON columns decoded, the
// filters, the summary of open and settled items, the record and the tenant.
func TestQueueItemKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.queue_item")
	settled := t0.Add(time.Hour)
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, q := range []store.QueueItem{
			{
				Project: "p1", Owner: store.Object{Kind: "unit", ID: "u-1"}, Box: "queue", Category: "review", Kind: "review",
				Origin:         &store.InputRef{Source: "agent", Project: "p1", Position: 4, Identity: "q-1"},
				Units:          []ids.ItemID{"u-1"},
				AwaitQuestions: []string{"q-1"}, HeldReason: "waits", Payload: json.RawMessage(`{"a":1}`),
				CreatedAt: t0, TakenRun: "r-1", TakenAt: &settled, SettledAt: &settled, Settled: "concluded",
			},
			{Project: "p1", Owner: store.Object{Kind: "task", ID: "t-1"}, Box: "mailbox", Kind: "tell", CreatedAt: t0.Add(time.Minute)},
			{Project: "", Owner: store.Object{Kind: "session", ID: "s-1"}, Box: "queue", Category: "ask", Kind: "ask", CreatedAt: t0},
		} {
			if _, err := f.store.AddQueueItem(ctx, tx, q); err != nil {
				return err
			}
		}
		return nil
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		_, err := f.store.AddQueueItem(ctx, tx, store.QueueItem{
			Project: "p1", Owner: store.Object{Kind: "unit", ID: "u-9"}, Box: "queue", Kind: "review", CreatedAt: t0,
		})
		return err
	})

	wantIDs(t, f, f.ctxA, k, nil, ":1", "p1:1", "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "p1:1", "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"service_level": true}, ":1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"owner_kind": "task"}, "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"owner": "u-1"}, "p1:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"box": "mailbox"}, "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"category": []any{"ask", "review"}}, ":1", "p1:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"kind": "tell"}, "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"open": true}, ":1", "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"open": false}, "p1:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"settled": "concluded"}, "p1:1")
	wantIDs(t, f, f.ctxB, k, nil, "p1:1")
	wantSummary(t, f, f.ctxA, k, map[string]any{"open": false},
		querykind.Summary{ID: "p1:1", Title: "review in queue", Status: "concluded", Time: t0})
	wantSummary(t, f, f.ctxA, k, map[string]any{"box": "mailbox"},
		querykind.Summary{ID: "p1:2", Title: "tell in mailbox", Status: "open", Time: t0.Add(time.Minute)})
	wantRecord(t, f, f.ctxA, k, "p1:1", querykind.Record{
		"id": "p1:1", "project": "p1", "no": int64(1), "owner_kind": "unit", "owner_id": "u-1", "box": "queue",
		"category": "review", "kind": "review",
		"origin":          map[string]any{"source": "agent", "project": "p1", "position": 4.0, "identity": "q-1"},
		"units":           []any{"u-1"},
		"await_questions": []any{"q-1"}, "await_pendings": nil, "held_reason": "waits", "dependency": nil,
		"payload": map[string]any{"a": 1.0}, "created_at": "2027-01-01T00:00:00Z", "taken_run": "r-1",
		"taken_at": "2027-01-01T01:00:00Z", "settled_at": "2027-01-01T01:00:00Z", "settled": "concluded",
	})
	wantNotFound(t, f, f.ctxA, k, "p1:3", "p1:01", "p2:1", "1")
}

// TestDeliveryKind checks flow.delivery: the reply columns, the replied
// filter, the identifiers of three parts, the record and the tenant.
func TestDeliveryKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.delivery")
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		for _, d := range []store.Delivery{
			{
				Project: "p1", Kind: "words", Ref: "c:1", Session: "s-1", Item: "i-1", Status: "delivered",
				HeldFor: json.RawMessage(`{"plan":2}`), DeliveredRun: "r-1", DeliveredAt: &t0,
				Reply:     &store.Reply{Text: "done", By: "session", Run: "r-2", At: t0.Add(time.Minute)},
				CreatedAt: t0, UpdatedAt: t0.Add(2 * time.Minute),
			},
			{Project: "p1", Kind: "question", Ref: "q-1", Session: "s-2", Status: "pending", CreatedAt: t0, UpdatedAt: t0},
			{Project: "p2", Kind: "words", Ref: "c-2", Session: "s-1", Status: "held", CreatedAt: t0, UpdatedAt: t0},
			{Kind: "question", Ref: "q-3", Session: "s-3", Status: "waiting", CreatedAt: t0, UpdatedAt: t0},
		} {
			if _, err := f.store.PutDelivery(ctx, tx, d); err != nil {
				return err
			}
		}
		return nil
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		_, err := f.store.PutDelivery(ctx, tx, store.Delivery{
			Project: "p1", Kind: "words", Ref: "c-9", CreatedAt: t0, UpdatedAt: t0,
		})
		return err
	})

	wantIDs(t, f, f.ctxA, k, nil, ":question:q-3", "p1:question:q-1", "p1:words:c:1", "p2:words:c-2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "p1:question:q-1", "p1:words:c:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"service_level": true}, ":question:q-3")
	wantIDs(t, f, f.ctxA, k, map[string]any{"service_level": false}, "p1:question:q-1", "p1:words:c:1", "p2:words:c-2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"kind": "words"}, "p1:words:c:1", "p2:words:c-2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"session": "s-2"}, "p1:question:q-1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"item": "i-1"}, "p1:words:c:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"status": "held"}, "p2:words:c-2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"replied": true}, "p1:words:c:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"replied": false}, ":question:q-3", "p1:question:q-1", "p2:words:c-2")
	wantIDs(t, f, f.ctxB, k, nil, "p1:words:c-9")
	wantSummary(t, f, f.ctxA, k, map[string]any{"replied": true},
		querykind.Summary{ID: "p1:words:c:1", Title: "words c:1", Status: "delivered", Time: t0.Add(2 * time.Minute)})
	wantRecord(t, f, f.ctxA, k, "p1:words:c:1", querykind.Record{
		"id": "p1:words:c:1", "project": "p1", "kind": "words", "ref": "c:1", "session": "s-1", "item": "i-1",
		"status": "delivered", "held_for": map[string]any{"plan": 2.0}, "released_at": nil,
		"delivered_run": "r-1", "delivered_at": "2027-01-01T00:00:00Z", "reply_text": "done", "reply_by": "session",
		"reply_run": "r-2", "reply_at": "2027-01-01T00:01:00Z", "reply_position": int64(1),
		"created_at": "2027-01-01T00:00:00Z", "updated_at": "2027-01-01T00:02:00Z",
	})
	wantNotFound(t, f, f.ctxA, k, "p1:words", "p1:words:c-1", "p1:question:q-1:x")
}
