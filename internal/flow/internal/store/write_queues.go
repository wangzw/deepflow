package store

import (
	"context"
	"fmt"

	"gorm.io/gorm"
)

// AddQueueItem adds q with the next number of its project and returns it. It
// returns ErrInvalid when q has no Owner.Kind, Box or Kind, or Payload is not
// JSON.
func (s *Store) AddQueueItem(ctx context.Context, tx *gorm.DB, q QueueItem) (QueueItem, error) {
	row := queueItemRow{QueueItem: q}
	err := s.write(ctx, tx, "queue item", func(tx *gorm.DB) error {
		if err := validQueueItem(q); err != nil {
			return err
		}
		if err := numberIn[queueItemRow](tx, "no", &row.No, q.Project)(); err != nil {
			return err
		}
		return tx.Create(&row).Error
	})
	return putOutcome(row.QueueItem, err)
}

// PutQueueItem replaces item q.No of q's project with q. It returns
// ErrNotFound when there is no such item, and ErrInvalid as AddQueueItem does.
func (s *Store) PutQueueItem(ctx context.Context, tx *gorm.DB, q QueueItem) error {
	return s.write(ctx, tx, "queue item", func(tx *gorm.DB) error {
		if err := validQueueItem(q); err != nil {
			return err
		}
		var stored queueItemRow
		err := load(tx, &stored, fmt.Sprintf("queue item %d of project %q", q.No, q.Project),
			"project_id = ? AND no = ?", q.Project, q.No)
		if err != nil {
			return err
		}
		return put(tx, &queueItemRow{QueueItem: q})
	})
}

func validQueueItem(q QueueItem) error {
	return firstErr(needKind(q.Owner, "QueueItem.Owner"), need(q, "Box", "Kind"), needJSON(q, "Payload"))
}

// PutDelivery inserts d or replaces the delivery of d's project with d's Kind
// and Ref, and returns it as stored. A reply d brings that the delivery did
// not have gets the tenant's next reply position; a stored reply keeps its
// position whatever d.Reply.Position says. It returns ErrConflict when d
// changes or drops a stored reply, and ErrInvalid when d has no Kind or Ref or
// HeldFor is not JSON.
func (s *Store) PutDelivery(ctx context.Context, tx *gorm.DB, d Delivery) (Delivery, error) {
	row := newDeliveryRow(d)
	err := s.write(ctx, tx, "delivery", func(tx *gorm.DB) error {
		if err := firstErr(need(d, "Kind", "Ref"), needJSON(d, "HeldFor")); err != nil {
			return err
		}
		var stored deliveryRow
		_, err := first(tx, &stored, "project_id = ? AND kind = ? AND ref = ?", d.Project, d.Kind, d.Ref)
		old, reply := stored.record().Reply, d.Reply
		switch {
		case err != nil:
			return err
		case old != nil && (reply == nil || reply.Text != old.Text || reply.By != old.By || reply.Run != old.Run ||
			!reply.At.Equal(old.At)):
			return fmt.Errorf("%w: the reply of delivery %s %q of project %q cannot change", ErrConflict, d.Kind, d.Ref, d.Project)
		case old != nil:
			row.ReplyPosition = old.Position
		case reply != nil:
			if row.ReplyPosition, err = nextNumber(tx, &deliveryRow{}, "reply_position", ""); err != nil {
				return err
			}
		}
		return put(tx, &row)
	})
	return putOutcome(row.record(), err)
}
