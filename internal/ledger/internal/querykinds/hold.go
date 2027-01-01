package querykinds

import (
	"context"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
)

const holdKindName = ledger.ModuleName + ".hold"

// holdKind is the kind over holds, identified as "<item>/<hold>" and read
// through Reader.Holds, which gives the whole list in ascending identifier.
type holdKind struct{ r ledger.Reader }

func (holdKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        holdKindName,
		Module:      ledger.ModuleName,
		Description: "Holds on units and tasks, released ones included unless filtered out.",
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldString, Description: "item/hold"},
			{Name: "hold", Type: querykind.FieldID, Description: "hold identifier"},
			{Name: "item", Type: querykind.FieldID, Description: "item that is held"},
			{Name: "reason", Type: querykind.FieldString, Description: "identifier of the reason, opaque to the ledger"},
			{Name: "detail", Type: querykind.FieldText, Description: "detail of the reason"},
			{Name: "counterpart", Type: querykind.FieldID, Description: "item the hold names, null for none"},
			{Name: "awaiting", Type: querykind.FieldObject, Description: "pending item or change the hold waits for"},
			{Name: "placed_at", Type: querykind.FieldTime, Description: "time the hold was placed"},
			{Name: "placed_by", Type: querykind.FieldObject, Description: "who placed the hold"},
			{Name: "released", Type: querykind.FieldObject, Description: "when, by whom and why it was released, null for none"},
		},
		Filters: []querykind.Filter{
			{Name: "item", Type: querykind.FieldID, Description: "held items", Multiple: true},
			{Name: "project", Type: querykind.FieldID, Description: "project, its items included"},
			{Name: "released", Type: querykind.FieldBoolean, Description: "true for released holds, false for placed ones, absent for both"},
		},
		Tables: []string{"ledger_holds"},
	}
}

func (k holdKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return querykind.Page{}, err
	}
	in := req.Filter
	var f ledger.HoldFilter
	var err error
	if f.Items, err = idValues[ids.ItemID](in, "item"); err != nil {
		return querykind.Page{}, err
	}
	if f.Project, err = idValue[ids.ProjectID](in, "project"); err != nil {
		return querykind.Page{}, err
	}
	released, err := boolValue(in, "released")
	if err != nil {
		return querykind.Page{}, err
	}
	f.IncludeReleased = released == nil || *released
	if _, err = decodeCursor(holdKindName, req.Cursor, 1); err != nil {
		return querykind.Page{}, err
	}
	all, err := k.r.Holds(ctx, tx, f)
	if err != nil {
		return querykind.Page{}, readError(err)
	}
	all = slices.DeleteFunc(all, func(h ledger.HoldRecord) bool {
		return released != nil && *released != (h.Released != nil)
	})
	page, total, next, err := window(holdKindName, all, 1, req.Cursor, req.Limit,
		func(h ledger.HoldRecord) []string { return []string{string(h.ID)} },
		func(h ledger.HoldRecord, pos []string) bool { return string(h.ID) > pos[0] })
	if err != nil {
		return querykind.Page{}, err
	}
	out := make([]querykind.Summary, len(page))
	for i, h := range page {
		status := "placed"
		if h.Released != nil {
			status = "released"
		}
		out[i] = querykind.Summary{ID: scopedName(h.Item, string(h.ID)), Title: h.Reason, Status: status, Time: h.PlacedAt}
	}
	return querykind.Page{Items: out, Total: total, Next: next}, nil
}

func (k holdKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	item, rest, ok := scopedID(id)
	if !ok {
		return nil, querykind.ErrNotFound
	}
	all, err := k.r.Holds(ctx, tx, ledger.HoldFilter{Items: []ids.ItemID{item}, IncludeReleased: true})
	if err != nil {
		return nil, getError(err)
	}
	for _, h := range all {
		if string(h.ID) == rest && h.Item == item {
			rec := structRecord(h, "counterpart")
			rec["id"] = id
			rec["hold"] = string(h.ID)
			return rec, nil
		}
	}
	return nil, querykind.ErrNotFound
}
