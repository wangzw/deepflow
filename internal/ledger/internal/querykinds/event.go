package querykinds

import (
	"context"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
)

const eventKindName = ledger.ModuleName + ".event"

// eventKind is the kind over events, read through Reader.Events and
// Reader.Event. A list names the items whose events it reads.
type eventKind struct{ r ledger.Reader }

func (eventKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        eventKindName,
		Module:      ledger.ModuleName,
		Description: "Events of items in order, with cause, reason, deletion and corrections. A list needs the filter item.",
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldID, Description: "event identifier"},
			{Name: "item", Type: querykind.FieldID, Description: "item the event happened to"},
			{Name: "seq", Type: querykind.FieldInteger, Description: "order of the event within its item, from 1"},
			{Name: "kind", Type: querykind.FieldString, Description: "event kind"},
			{Name: "payload", Type: querykind.FieldObject, Description: "what the event carries"},
			{Name: "registered_at", Type: querykind.FieldTime, Description: "time the event was registered"},
			{Name: "registrant", Type: querykind.FieldObject, Description: "who registered the event"},
			{Name: "cause", Type: querykind.FieldObject, Description: "what caused the event, empty kind for none"},
			{Name: "reason", Type: querykind.FieldText, Description: "one-line reason"},
			{Name: "cause_deleted", Type: querykind.FieldBoolean, Description: "whether the cause was deleted after the event was registered"},
			{Name: "deleted", Type: querykind.FieldObject, Description: "who deleted the event, when and why, null when not deleted"},
			{Name: "corrections", Type: querykind.FieldList, Description: "corrections with the values they replaced"},
		},
		Filters: []querykind.Filter{
			{Name: "item", Type: querykind.FieldID, Description: "items whose events are listed; required", Multiple: true},
			{Name: "kind", Type: querykind.FieldString, Description: "event kind", Values: texts(ledger.EventKind("").Values()), Multiple: true},
			{Name: "deleted", Type: querykind.FieldBoolean, Description: "true for deleted events, false for the others"},
		},
		Tables: []string{"ledger_events", "ledger_corrections"},
	}
}

func (k eventKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return querykind.Page{}, err
	}
	in := req.Filter
	items, err := requiredItems(in)
	if err != nil {
		return querykind.Page{}, err
	}
	kinds, err := enumValues(in, "kind", ledger.EventKind("").Values())
	if err != nil {
		return querykind.Page{}, err
	}
	deleted, err := boolValue(in, "deleted")
	if err != nil {
		return querykind.Page{}, err
	}
	events, err := k.r.Events(ctx, tx, items)
	if err != nil {
		return querykind.Page{}, readError(err)
	}
	events = slices.DeleteFunc(events, func(e ledger.EventRecord) bool {
		return len(kinds) > 0 && !slices.Contains(kinds, e.Kind) || deleted != nil && (e.Deleted != nil) != *deleted
	})
	page, total, next, err := itemWindow(eventKindName, events, items, req.Cursor, req.Limit,
		func(e ledger.EventRecord) ids.ItemID { return e.Item }, func(e ledger.EventRecord) int { return e.Seq })
	if err != nil {
		return querykind.Page{}, err
	}
	out := make([]querykind.Summary, len(page))
	for i, e := range page {
		status := "registered"
		if e.Deleted != nil {
			status = "deleted"
		}
		out[i] = querykind.Summary{ID: string(e.ID), Title: string(e.Kind), Status: status, Time: e.At}
	}
	return querykind.Page{Items: out, Total: total, Next: next}, nil
}

func (k eventKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	eid, err := ids.Parse[ids.EventID](id)
	if err != nil {
		return nil, querykind.ErrNotFound
	}
	e, err := k.r.Event(ctx, tx, eid)
	if err != nil {
		return nil, getError(err)
	}
	return querykind.Record{
		"id":            string(e.ID),
		"item":          string(e.Item),
		"seq":           e.Seq,
		"kind":          string(e.Kind),
		"payload":       encodeValue(e.Payload),
		"registered_at": timeText(e.At),
		"registrant":    encodeValue(e.By.Registrant),
		"cause":         encodeValue(e.By.Cause),
		"reason":        e.By.Reason,
		"cause_deleted": e.CauseDeleted,
		"deleted":       encodeValue(e.Deleted),
		"corrections":   encodeValue(e.Corrections),
	}, nil
}
