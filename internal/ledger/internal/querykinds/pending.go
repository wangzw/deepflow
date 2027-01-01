package querykinds

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
)

const pendingKindName = ledger.ModuleName + ".pending"

// pendingKind is the kind over pending items, read through Reader.Pendings.
type pendingKind struct{ r ledger.Reader }

func (pendingKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        pendingKindName,
		Module:      ledger.ModuleName,
		Description: "Pending items with their notes, answer and withdrawal.",
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldID, Description: "pending item identifier"},
			{Name: "subject", Type: querykind.FieldObject, Description: "what the item is about: project, item, branch, credential name or report"},
			{Name: "kind", Type: querykind.FieldString, Description: "kind of pending item"},
			{Name: "raiser", Type: querykind.FieldID, Description: "run that raised the item, null for the engine"},
			{Name: "stops", Type: querykind.FieldObject, Description: "what the item stops"},
			{Name: "question", Type: querykind.FieldText, Description: "question put to the user"},
			{Name: "background", Type: querykind.FieldText, Description: "background of the question"},
			{Name: "options", Type: querykind.FieldList, Description: "options offered"},
			{Name: "recommendation", Type: querykind.FieldText, Description: "recommended option"},
			{Name: "notes", Type: querykind.FieldList, Description: "notes the engine added"},
			{Name: "answer", Type: querykind.FieldObject, Description: "the user's answer, null for none"},
			{Name: "withdrawn", Type: querykind.FieldObject, Description: "withdrawal, null for none"},
			{Name: "raised_at", Type: querykind.FieldTime, Description: "time the item was raised"},
			{Name: "by", Type: querykind.FieldObject, Description: "registrant, cause and reason"},
		},
		Filters: []querykind.Filter{
			{Name: "id", Type: querykind.FieldID, Description: "pending item identifier", Multiple: true},
			{Name: "item", Type: querykind.FieldID, Description: "item the pending item is about"},
			{Name: "project", Type: querykind.FieldID, Description: "project, its items included"},
			{Name: "answered", Type: querykind.FieldBoolean, Description: "true for answered items, false for unanswered ones"},
			{Name: "withdrawn", Type: querykind.FieldBoolean, Description: "true for withdrawn items, false for others"},
		},
		Tables: []string{"ledger_pendings", "ledger_pending_notes"},
	}
}

func (k pendingKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return querykind.Page{}, err
	}
	in := req.Filter
	f := ledger.PendingFilter{Cursor: req.Cursor, Limit: clampLimit(req.Limit)}
	var err error
	for _, read := range []func() error{
		func() (e error) { f.IDs, e = idValues[ids.PendingID](in, "id"); return },
		func() (e error) { f.Item, e = idValue[ids.ItemID](in, "item"); return },
		func() (e error) { f.Project, e = idValue[ids.ProjectID](in, "project"); return },
		func() (e error) { f.Answered, e = boolValue(in, "answered"); return },
		func() (e error) { f.Withdrawn, e = boolValue(in, "withdrawn"); return },
	} {
		if err = read(); err != nil {
			return querykind.Page{}, err
		}
	}
	page, err := k.r.Pendings(ctx, tx, f)
	if err != nil {
		return querykind.Page{}, readError(err)
	}
	items := make([]querykind.Summary, len(page.Pendings))
	for i, p := range page.Pendings {
		items[i] = querykind.Summary{ID: string(p.ID), Title: p.Question, Status: pendingStatus(p), Time: p.RaisedAt}
	}
	return querykind.Page{Items: items, Total: page.Total, Next: page.Next}, nil
}

func pendingStatus(p ledger.PendingRecord) string {
	switch {
	case p.Answer != nil:
		return "answered"
	case p.Withdrawn != nil:
		return "withdrawn"
	}
	return "open"
}

func (k pendingKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	pid, err := ids.Parse[ids.PendingID](id)
	if err != nil {
		return nil, querykind.ErrNotFound
	}
	page, err := k.r.Pendings(ctx, tx, ledger.PendingFilter{IDs: []ids.PendingID{pid}, Limit: 1})
	if err != nil {
		return nil, getError(err)
	}
	if len(page.Pendings) != 1 || page.Pendings[0].ID != pid {
		return nil, querykind.ErrNotFound
	}
	return structRecord(page.Pendings[0], "raiser"), nil
}
