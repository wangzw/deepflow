package store

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Action returns the action with key. It returns ErrNotFound when there is
// none.
func (s *Store) Action(ctx context.Context, tx *gorm.DB, key ids.IdempotencyKey) (Action, error) {
	a, ok, err := one(ctx, s, tx, "action", func(r actionRow) Action { return r.Action },
		func(q *gorm.DB) *gorm.DB { return q.Where("key = ?", key) })
	if err == nil && !ok {
		err = fmt.Errorf("%w: action %q", ErrNotFound, key)
	}
	return a, err
}

// ActionFilter selects actions; its lists work as UnitFilter's do.
type ActionFilter struct {
	Projects []ids.ProjectID
	Objects  []Object
	Kinds    []string
	// Unfinished keeps only the actions not finished.
	Unfinished bool
	// DueBy keeps only the unfinished actions whose NextTryAt is nil or not
	// after it.
	DueBy *time.Time
	// After keeps the actions recorded after the one whose Seq it is.
	After int64
	// Limit is the most actions returned; 0 is no limit.
	Limit int
}

// Actions returns the actions f selects in recording order. It returns
// ErrInvalid when f.Limit is negative.
func (s *Store) Actions(ctx context.Context, tx *gorm.DB, f ActionFilter) ([]Action, error) {
	if f.Limit < 0 {
		return nil, fmt.Errorf("%w: ActionFilter.Limit %d is negative", ErrInvalid, f.Limit)
	}
	return list(ctx, s, tx, "actions", func(r actionRow) Action { return r.Action },
		func(q *gorm.DB) *gorm.DB {
			q = in(q, "project_id", f.Projects)
			q = inObjects(q, "object", f.Objects)
			q = in(q, "kind", f.Kinds)
			if f.Unfinished || f.DueBy != nil {
				q = q.Where("finished_at IS NULL")
			}
			if at := f.DueBy; at != nil {
				q = q.Where("(next_try_at IS NULL OR next_try_at <= ?)", *at)
			}
			q = q.Where("seq > ?", f.After).Order("seq")
			if f.Limit > 0 {
				q = q.Limit(f.Limit)
			}
			return q
		})
}

// TimerFilter selects timers; its lists work as UnitFilter's do.
type TimerFilter struct {
	Projects []ids.ProjectID
	Objects  []Object
	Kinds    []string
	// DueBy keeps only the timers due at or before it.
	DueBy *time.Time
}

// Timers returns the timers f selects, the one due first first.
func (s *Store) Timers(ctx context.Context, tx *gorm.DB, f TimerFilter) ([]Timer, error) {
	return list(ctx, s, tx, "timers", func(r timerRow) Timer { return r.Timer },
		func(q *gorm.DB) *gorm.DB {
			q = in(q, "project_id", f.Projects)
			q = inObjects(q, "object", f.Objects)
			q = in(q, "kind", f.Kinds)
			if at := f.DueBy; at != nil {
				q = q.Where("due_at <= ?", *at)
			}
			return q.Order(timerOrder)
		})
}

// NextTimer returns the tenant's timer due first, and false when there is
// none.
func (s *Store) NextTimer(ctx context.Context, tx *gorm.DB) (Timer, bool, error) {
	return one(ctx, s, tx, "the next timer", func(r timerRow) Timer { return r.Timer },
		func(q *gorm.DB) *gorm.DB { return q.Order(timerOrder) })
}

const timerOrder = "due_at, project_id, key"

// QueueFilter selects items of sessions' queues and mailboxes; its lists work
// as UnitFilter's do.
type QueueFilter struct {
	Projects []ids.ProjectID
	Owners   []Object
	// Units keeps the items that name any of them in QueueItem.Units.
	Units []ids.ItemID
	Boxes []string
	// OpenOnly keeps only the items not settled.
	OpenOnly bool
}

// QueueItems returns the items f selects by project and then number.
func (s *Store) QueueItems(ctx context.Context, tx *gorm.DB, f QueueFilter) ([]QueueItem, error) {
	return list(ctx, s, tx, "queue items", func(r queueItemRow) QueueItem { return r.QueueItem },
		func(q *gorm.DB) *gorm.DB {
			q = in(q, "project_id", f.Projects)
			q = inObjects(q, "owner", f.Owners)
			if f.Units != nil {
				q = q.Where("EXISTS (SELECT 1 FROM json_each(flow_queue_items.units) AS u WHERE u.value IN ?)", f.Units)
			}
			q = in(q, "box", f.Boxes)
			if f.OpenOnly {
				q = q.Where("settled_at IS NULL")
			}
			return q.Order("project_id, no")
		})
}

// DeliveryFilter selects deliveries; its lists work as UnitFilter's do.
type DeliveryFilter struct {
	Projects []ids.ProjectID
	Kinds    []string
	Refs     []string
	Items    []ids.ItemID
	Sessions []ids.SessionID
	// UndeliveredOnly keeps only the deliveries without DeliveredAt.
	UndeliveredOnly bool
}

// Deliveries returns the deliveries f selects in the order they were created.
func (s *Store) Deliveries(ctx context.Context, tx *gorm.DB, f DeliveryFilter) ([]Delivery, error) {
	return list(ctx, s, tx, "deliveries", deliveryRow.record,
		func(q *gorm.DB) *gorm.DB {
			q = in(q, "project_id", f.Projects)
			q = in(q, "kind", f.Kinds)
			q = in(q, "ref", f.Refs)
			q = in(q, "item_id", f.Items)
			q = in(q, "session_id", f.Sessions)
			if f.UndeliveredOnly {
				q = q.Where("delivered_at IS NULL")
			}
			return q.Order("created_at, project_id, kind, ref")
		})
}

// RepliesAfter returns at most limit deliveries whose reply has a position
// after after, in reply position order and each as it is now, and the last
// position returned, or after when it returns none; it reads replies as
// ControlResultsAfter reads control results. It returns ErrInvalid when limit
// is not positive.
func (s *Store) RepliesAfter(ctx context.Context, tx *gorm.DB, after int64, limit int) ([]Delivery, int64, error) {
	if limit <= 0 {
		return nil, 0, fmt.Errorf("%w: limit %d is not positive", ErrInvalid, limit)
	}
	out, err := list(ctx, s, tx, "replies", deliveryRow.record,
		func(q *gorm.DB) *gorm.DB {
			return q.Where("reply_at IS NOT NULL AND reply_position > ?", after).Order("reply_position").Limit(limit)
		})
	if err != nil {
		return nil, 0, err
	}
	if n := len(out); n > 0 {
		after = out[n-1].Reply.Position
	}
	return out, after, nil
}

// ReplyPosition returns the largest reply position, 0 when there is no reply.
func (s *Store) ReplyPosition(ctx context.Context, tx *gorm.DB) (int64, error) {
	return s.largest(ctx, tx, &deliveryRow{}, "reply_position")
}
