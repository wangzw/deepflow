package store

import (
	"context"
	"fmt"
	"reflect"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// AppendEvents appends events to the project's event log and returns them
// with Project and Seq set, ignoring the Project and Seq given: they are
// numbered from the project's next event number in the order given, and the
// counter moves past them in the same transaction (design-train "给 `flow`
// 的事件"). An event is ErrInvalid, and none of events is appended, when its
// kind, time or payload is missing, when its payload is not the payload type
// of its kind, when an event of a boarding entry has no entry reference or an
// event about a segment no segment reference, when a reference lacks a
// field, or when an entry reference's ID is neither empty nor an id
// EntryIDOf gives. AppendEvents creates the project's row as PutParams does.
func (s *Store) AppendEvents(ctx context.Context, tx *gorm.DB, project ids.ProjectID, events []train.Event) ([]train.Event, error) {
	var appended []train.Event
	err := s.write(ctx, tx, "append events to project "+string(project), func(tx *gorm.DB) error {
		if err := checkProject(project); err != nil {
			return err
		}
		rows := make([]eventRow, len(events))
		for i, e := range events {
			var err error
			if rows[i], err = eventRowOf(i, e); err != nil {
				return err
			}
		}
		if len(events) == 0 {
			return nil
		}
		first, err := allocate(tx, project, eventSeqCounter, int64(len(events)))
		if err != nil {
			return err
		}
		out := slices.Clone(events)
		for i := range rows {
			rows[i].ProjectID, rows[i].Seq = project, first+int64(i)
			out[i].Project, out[i].Seq = project, rows[i].Seq
		}
		if err := tx.Create(&rows).Error; err != nil {
			return err
		}
		appended = out
		return nil
	})
	if err != nil {
		return nil, err
	}
	return appended, nil
}

var entryEventKinds = map[train.EventKind]bool{
	train.EventBoarded: true, train.EventVoided: true, train.EventLanded: true,
	train.EventNeedsAuthor: true, train.EventNeedsJudgement: true, train.EventYielded: true,
}

// aboutSegment reports whether e is an event about a segment.
func aboutSegment(e train.Event) bool {
	switch e.Kind {
	case train.EventBoarded, train.EventVoided:
		return true
	case train.EventLanded:
		p, ok := e.Payload.(train.LandedPayload)
		return !ok || !p.AsLanded
	}
	return false
}

// eventRowOf checks the i-th event given to AppendEvents and returns its row
// without a project and a number.
func eventRowOf(i int, e train.Event) (eventRow, error) {
	name := fmt.Sprintf("events[%d]", i)
	checks := []fieldCheck{
		{name + ".Kind", e.Kind != ""},
		{name + ".At", !e.At.IsZero()},
		{name + ".Payload", e.Payload != nil},
		{name + ".Entry", e.Entry != nil || !entryEventKinds[e.Kind]},
		{name + ".Segment", e.Segment != nil || !aboutSegment(e)},
	}
	if ref := e.Entry; ref != nil {
		checks = append(checks,
			fieldCheck{name + ".Entry.Unit", ref.Unit != ""},
			fieldCheck{name + ".Entry.Approval", ref.Approval != ""},
			fieldCheck{name + ".Entry.Target", ref.Target != ""})
	}
	if ref := e.Segment; ref != nil {
		checks = append(checks,
			fieldCheck{name + ".Segment.ID", ref.ID != ""},
			fieldCheck{name + ".Segment.Base", ref.Base != ""},
			fieldCheck{name + ".Segment.Tip", ref.Tip != ""})
	}
	if err := checkFields(ErrInvalid, "is missing", checks); err != nil {
		return eventRow{}, err
	}
	if ref := e.Entry; ref != nil && ref.ID != "" {
		if _, ok := EntrySeqOf(ref.ID); !ok {
			return eventRow{}, fmt.Errorf("%w: %s.Entry.ID %q names no boarding entry", ErrInvalid, name, ref.ID)
		}
	}
	row, err := newEventRow(e)
	if err != nil {
		return eventRow{}, fmt.Errorf("%w: %s.Payload does not encode: %w", ErrInvalid, name, err)
	}
	decoded, err := train.DecodePayload(e.Kind, []byte(row.Payload))
	if err != nil {
		return eventRow{}, fmt.Errorf("%w: %s.Payload does not decode as the payload of %q: %w", ErrInvalid, name, e.Kind, err)
	}
	if reflect.TypeOf(decoded) != reflect.TypeOf(e.Payload) {
		return eventRow{}, fmt.Errorf("%w: %s.Payload is a %T, not the payload of %q", ErrInvalid, name, e.Payload, e.Kind)
	}
	return row, nil
}
