package querykinds

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
)

const decisionKindName = ledger.ModuleName + ".decision"

// decisionKind is the kind over decisions, read through Reader.Decisions.
type decisionKind struct{ r ledger.Reader }

func (decisionKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        decisionKindName,
		Module:      ledger.ModuleName,
		Description: "Decisions with their options, choice, rationale and corrections.",
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldID, Description: "decision identifier"},
			{Name: "project", Type: querykind.FieldID, Description: "project of the decision"},
			{Name: "item", Type: querykind.FieldID, Description: "item the decision belongs to, null for the project only"},
			{Name: "source", Type: querykind.FieldString, Description: "who decided"},
			{Name: "question", Type: querykind.FieldText, Description: "question decided"},
			{Name: "options", Type: querykind.FieldList, Description: "options considered"},
			{Name: "choice", Type: querykind.FieldText, Description: "option chosen"},
			{Name: "rationale", Type: querykind.FieldText, Description: "why the choice was made"},
			{Name: "undo", Type: querykind.FieldText, Description: "how to undo the choice"},
			{Name: "basis", Type: querykind.FieldObject, Description: "what the decision rests on, null for none"},
			{Name: "rejected_issues", Type: querykind.FieldList, Description: "review issues the decision rejects"},
			{Name: "registered_at", Type: querykind.FieldTime, Description: "time the decision was registered"},
			{Name: "by", Type: querykind.FieldObject, Description: "registrant, cause and reason"},
			{Name: "corrections", Type: querykind.FieldList, Description: "corrections with the values they replaced"},
		},
		Filters: []querykind.Filter{
			{Name: "id", Type: querykind.FieldID, Description: "decision identifier", Multiple: true},
			{Name: "item", Type: querykind.FieldID, Description: "item the decision belongs to"},
			{Name: "project", Type: querykind.FieldID, Description: "project of the decision"},
			{Name: "source", Type: querykind.FieldString, Description: "who decided", Values: texts(ledger.DecisionSource("").Values())},
		},
		Tables: []string{"ledger_decisions", "ledger_corrections"},
	}
}

func (k decisionKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return querykind.Page{}, err
	}
	in := req.Filter
	f := ledger.DecisionFilter{Cursor: req.Cursor, Limit: clampLimit(req.Limit)}
	var err error
	if f.IDs, err = idValues[ids.DecisionID](in, "id"); err != nil {
		return querykind.Page{}, err
	}
	if f.Item, err = idValue[ids.ItemID](in, "item"); err != nil {
		return querykind.Page{}, err
	}
	if f.Project, err = idValue[ids.ProjectID](in, "project"); err != nil {
		return querykind.Page{}, err
	}
	if f.Source, err = idValue[ledger.DecisionSource](in, "source"); err != nil {
		return querykind.Page{}, err
	}
	page, err := k.r.Decisions(ctx, tx, f)
	if err != nil {
		return querykind.Page{}, readError(err)
	}
	items := make([]querykind.Summary, len(page.Decisions))
	for i, d := range page.Decisions {
		items[i] = querykind.Summary{ID: string(d.ID), Title: d.Question, Status: string(d.Source), Time: d.RegisteredAt}
	}
	return querykind.Page{Items: items, Total: page.Total, Next: page.Next}, nil
}

func (k decisionKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	did, err := ids.Parse[ids.DecisionID](id)
	if err != nil {
		return nil, querykind.ErrNotFound
	}
	page, err := k.r.Decisions(ctx, tx, ledger.DecisionFilter{IDs: []ids.DecisionID{did}, Limit: 1})
	if err != nil {
		return nil, getError(err)
	}
	if len(page.Decisions) != 1 || page.Decisions[0].ID != did {
		return nil, querykind.ErrNotFound
	}
	return structRecord(page.Decisions[0], "item"), nil
}

// structRecord encodes a ledger record as a querykind.Record; the named keys
// hold null for the empty text.
func structRecord(v any, nullable ...string) querykind.Record {
	rec, _ := encodeValue(v).(map[string]any)
	for _, key := range nullable {
		if s, ok := rec[key].(string); ok && s == "" {
			rec[key] = nil
		}
	}
	return rec
}
