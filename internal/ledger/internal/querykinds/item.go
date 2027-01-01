package querykinds

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
)

const itemKindName = ledger.ModuleName + ".item"

// itemKind is the kind over items, read through Reader.ListItems and
// Reader.Items.
type itemKind struct{ r ledger.Reader }

func (itemKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        itemKindName,
		Module:      ledger.ModuleName,
		Description: "Tasks, units and work items with their derived status.",
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldID, Description: "item identifier"},
			{Name: "kind", Type: querykind.FieldString, Description: "task, unit or work-item"},
			{Name: "project", Type: querykind.FieldID, Description: "project of the item"},
			{Name: "parent", Type: querykind.FieldID, Description: "parent item, null for a task"},
			{Name: "title", Type: querykind.FieldText, Description: "title as last updated"},
			{Name: "created_at", Type: querykind.FieldTime, Description: "time the item was created"},
			{Name: "created_by", Type: querykind.FieldObject, Description: "registrant: kind, run and control"},
			{Name: "task", Type: querykind.FieldObject, Description: "task part: origin, scope, done criteria, target branch, interfaces; null for other kinds"},
			{Name: "unit", Type: querykind.FieldObject, Description: "unit part: priority, urgent, theme, fix, introduced by; null for other kinds"},
			{Name: "work_item", Type: querykind.FieldObject, Description: "work item part: number; null for other kinds"},
			{Name: "task_id", Type: querykind.FieldID, Description: "task the item belongs to, the item itself for a task"},
			{Name: "status", Type: querykind.FieldString, Description: "current status"},
			{Name: "status_since", Type: querykind.FieldTime, Description: "time the status began, for an ended item when it ended"},
			{Name: "reopened", Type: querykind.FieldBoolean, Description: "whether the item was ever reopened"},
			{Name: "issue", Type: querykind.FieldObject, Description: "issue reference and link of the latest issue-linked event, null for none"},
		},
		Filters: []querykind.Filter{
			{Name: "project", Type: querykind.FieldID, Description: "project of the item"},
			{Name: "kind", Type: querykind.FieldString, Description: "item kind", Values: texts(ledger.ItemKind("").Values()), Multiple: true},
			{Name: "parent", Type: querykind.FieldID, Description: "parent item"},
			{Name: "requirement", Type: querykind.FieldID, Description: "requirement a task comes from"},
			{Name: "report", Type: querykind.FieldID, Description: "cross-project report a task comes from"},
			{Name: "status", Type: querykind.FieldString, Description: "current status", Values: texts(ledger.Status("").Values()), Multiple: true},
			{Name: "ended", Type: querykind.FieldBoolean, Description: "true for ended items, false for open ones"},
			{Name: "ended_from", Type: querykind.FieldTime, Description: "items that ended at or after this time"},
			{Name: "ended_to", Type: querykind.FieldTime, Description: "items that ended before this time"},
		},
		Tables: []string{"ledger_items", "ledger_unit_origins"},
	}
}

func (k itemKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	f, err := k.itemFilter(req)
	if err != nil {
		return querykind.Page{}, err
	}
	page, err := k.r.ListItems(ctx, tx, f)
	if err != nil {
		return querykind.Page{}, readError(err)
	}
	items := make([]querykind.Summary, len(page.Items))
	for i, it := range page.Items {
		items[i] = querykind.Summary{ID: string(it.ID), Title: it.Title, Status: string(it.Status), Time: it.StatusSince}
	}
	return querykind.Page{Items: items, Total: page.Total, Next: page.Next}, nil
}

func (k itemKind) itemFilter(req querykind.ListRequest) (ledger.ItemFilter, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return ledger.ItemFilter{}, err
	}
	in := req.Filter
	f := ledger.ItemFilter{Cursor: req.Cursor, Limit: clampLimit(req.Limit)}
	var err error
	for _, read := range []func() error{
		func() (e error) { f.Project, e = idValue[ids.ProjectID](in, "project"); return },
		func() (e error) { f.Kinds, e = enumValues(in, "kind", ledger.ItemKind("").Values()); return },
		func() (e error) { f.Parent, e = idValue[ids.ItemID](in, "parent"); return },
		func() (e error) { f.Requirement, e = idValue[ids.RequirementID](in, "requirement"); return },
		func() (e error) { f.Report, e = idValue[ids.ReportID](in, "report"); return },
		func() (e error) { f.Statuses, e = enumValues(in, "status", ledger.Status("").Values()); return },
		func() (e error) { f.Ended, e = boolValue(in, "ended"); return },
		func() (e error) { f.EndedFrom, e = timeValue(in, "ended_from"); return },
		func() (e error) { f.EndedTo, e = timeValue(in, "ended_to"); return },
	} {
		if err = read(); err != nil {
			return ledger.ItemFilter{}, err
		}
	}
	return f, nil
}

func (k itemKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	item, err := ids.Parse[ids.ItemID](id)
	if err != nil {
		return nil, querykind.ErrNotFound
	}
	found, err := k.r.Items(ctx, tx, []ids.ItemID{item})
	if err != nil {
		return nil, getError(err)
	}
	if len(found) != 1 {
		return nil, querykind.ErrNotFound
	}
	it := found[0]
	return querykind.Record{
		"id":           string(it.ID),
		"kind":         string(it.Kind),
		"project":      string(it.Project),
		"parent":       textOrNull(it.Parent),
		"title":        it.Title,
		"created_at":   timeText(it.CreatedAt),
		"created_by":   encodeValue(it.CreatedBy),
		"task":         encodeValue(it.ItemRecord.Task),
		"unit":         encodeValue(it.Unit),
		"work_item":    encodeValue(it.WorkItem),
		"task_id":      string(it.Task),
		"status":       string(it.Status),
		"status_since": timeText(it.StatusSince),
		"reopened":     it.Reopened,
		"issue":        encodeValue(it.Issue),
	}, nil
}
