package querykinds

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/internal/store"
)

const (
	waitingUnitKindName = reconcile.ModuleName + ".waiting_unit"
	checkResultsTable   = "reconcile_check_results"
	// waitingUnitRows is the value of the kind column of a waiting unit.
	waitingUnitRows = "waiting-unit"
	// directPerUnit bounds the direct waits listed for one unit.
	directPerUnit = 20
)

var waitingUnitRules = map[string]filterRule{
	"project":   anyID[ids.ProjectID]("project IN ?"),
	"end_class": anyOf("EXISTS (SELECT 1 FROM json_each(reconcile_check_results.payload, '$.ends') WHERE json_extract(json_each.value, '$.class') IN ?)"),
	"end_kind":  anyOf("EXISTS (SELECT 1 FROM json_each(reconcile_check_results.payload, '$.ends') WHERE json_extract(json_each.value, '$.kind') IN ?)"),
}

// waitingUnitKind is the query kind over the waiting units of the last saved
// check, in the order of their item ids.
type waitingUnitKind struct{}

func (waitingUnitKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        waitingUnitKindName,
		Module:      reconcile.ModuleName,
		Description: "Units that wait for something, as of the last saved check, with what each waits for directly and where the chain of waits ends. Ordered by item id.",
		Tables:      []string{checkResultsTable},
		Fields: []querykind.Field{
			{Name: "unit", Type: querykind.FieldObject, Description: "The waiting unit (project, kind, id); identifies the record by its id."},
			{Name: "checked_at", Type: querykind.FieldTime, Description: "Time of the check that saved the unit; null when there is none."},
			{Name: "direct_total", Type: querykind.FieldInteger, Description: "Number of direct waits."},
			{Name: "direct", Type: querykind.FieldList, Description: "Direct waits (target, object, pending, until, since, detail), at most 20 and cut to a size budget from the end; direct_total counts all."},
			{Name: "ends_total", Type: querykind.FieldInteger, Description: "Number of ends of the chain of waits."},
			{Name: "ends", Type: querykind.FieldList, Description: "Ends of the chain (class, kind, object, pending, until, since), cut to a size budget from the end; ends_total counts all."},
			{Name: "via_total", Type: querykind.FieldInteger, Description: "Number of items the chain passes through."},
			{Name: "via", Type: querykind.FieldList, Description: "Item ids the chain passes through, cut to a size budget from the end; via_total counts all."},
		},
		Filters: []querykind.Filter{
			{Name: "project", Type: querykind.FieldID, Description: "Units of the project.", Multiple: true},
			{Name: "end_class", Type: querykind.FieldString, Description: "Units with an end of the class.", Values: enumValues[reconcile.EndClass](), Multiple: true},
			{Name: "end_kind", Type: querykind.FieldString, Description: "Units with an end of the kind.", Values: enumValues[reconcile.EndKind](), Multiple: true},
		},
	}
}

func (k waitingUnitKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return querykind.Page{}, err
	}
	keys, err := decodeCursor(waitingUnitKindName, req.Cursor, 1)
	if err != nil {
		return querykind.Page{}, err
	}
	filtered := func() (*gorm.DB, error) {
		q := tx.WithContext(ctx).Model(&store.CheckResultRow{}).Where("kind = ?", waitingUnitRows)
		return applyFilter(q, req.Filter, waitingUnitRules)
	}
	q, err := filtered()
	if err != nil {
		return querykind.Page{}, err
	}
	var total int64
	if err = q.Count(&total).Error; err != nil {
		return querykind.Page{}, fmt.Errorf("reconcile: counting waiting units: %w", err)
	}
	if q, err = filtered(); err != nil {
		return querykind.Page{}, err
	}
	if keys != nil {
		q = q.Where("ref > ?", keys[0])
	}
	var rows []store.CheckResultRow
	if err = q.Order("ref ASC").Limit(req.Limit + 1).Find(&rows).Error; err != nil {
		return querykind.Page{}, fmt.Errorf("reconcile: listing waiting units: %w", err)
	}
	page := querykind.Page{Total: int(total)}
	if len(rows) > req.Limit {
		rows = rows[:req.Limit]
		page.Next = encodeCursor(waitingUnitKindName, rows[len(rows)-1].Ref)
	}
	for _, r := range rows {
		u, err := r.DecodeWaitingUnit()
		if err != nil {
			return querykind.Page{}, fmt.Errorf("reconcile: decoding waiting unit %s: %w", r.Ref, err)
		}
		var since time.Time
		if r.Since != nil {
			since = r.Since.UTC()
		}
		page.Items = append(page.Items, querykind.Summary{
			ID:     r.Ref,
			Title:  r.Ref,
			Status: waitingUnitStatus(u.Ends),
			Time:   since,
		})
	}
	return page, nil
}

func (waitingUnitKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	var rows []store.CheckResultRow
	err := tx.WithContext(ctx).Where("kind = ? AND ref = ?", waitingUnitRows, id).Limit(1).Find(&rows).Error
	if err != nil {
		return nil, fmt.Errorf("reconcile: reading waiting unit %s: %w", id, err)
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("%w: waiting unit %q", querykind.ErrNotFound, id)
	}
	var state []store.CheckStateRow
	if err = tx.WithContext(ctx).Limit(1).Find(&state).Error; err != nil {
		return nil, fmt.Errorf("reconcile: reading the check state: %w", err)
	}
	var checkedAt *time.Time
	if len(state) > 0 {
		checkedAt = state[0].CheckedAt
	}
	return waitingUnitRecord(rows[0], checkedAt)
}

// waitingUnitStatus is the class of the ends, mixed for several classes and
// none for no end.
func waitingUnitStatus(ends []reconcile.End) string {
	if len(ends) == 0 {
		return "none"
	}
	for _, e := range ends[1:] {
		if e.Class != ends[0].Class {
			return "mixed"
		}
	}
	return ends[0].Class.String()
}

// endEntry is one end in a list field.
type endEntry struct {
	Class   string       `json:"class"`
	Kind    string       `json:"kind"`
	Object  *objectEntry `json:"object"`
	Pending *string      `json:"pending"`
	Until   *string      `json:"until"`
	Since   *string      `json:"since"`
}

func newEndEntry(e reconcile.End) endEntry {
	out := endEntry{
		Class:  e.Class.String(),
		Kind:   e.Kind.String(),
		Object: newObjectEntry(e.Object),
		Until:  optTime(e.Until),
		Since:  optTime(e.Since),
	}
	if e.Pending != "" {
		p := string(e.Pending)
		out.Pending = &p
	}
	return out
}

// waitingUnitRecord returns the full record of r, the unit that the check
// finished at checkedAt saved.
func waitingUnitRecord(r store.CheckResultRow, checkedAt *time.Time) (querykind.Record, error) {
	u, err := r.DecodeWaitingUnit()
	if err != nil {
		return nil, fmt.Errorf("reconcile: decoding waiting unit %s: %w", r.Ref, err)
	}
	direct := []waitEntry{}
	for _, w := range u.Direct[:min(len(u.Direct), directPerUnit)] {
		direct = append(direct, newWaitEntry(w, true))
	}
	keptDirect, _, err := boundList(direct, listBudget)
	if err != nil {
		return nil, fmt.Errorf("reconcile: bounding the direct waits of %s: %w", r.Ref, err)
	}
	ends := make([]endEntry, len(u.Ends))
	for i, e := range u.Ends {
		ends[i] = newEndEntry(e)
	}
	keptEnds, _, err := boundList(ends, listBudget)
	if err != nil {
		return nil, fmt.Errorf("reconcile: bounding the ends of %s: %w", r.Ref, err)
	}
	via := make([]string, len(u.Via))
	for i, v := range u.Via {
		via[i] = string(v)
	}
	keptVia, _, err := boundList(via, listBudget)
	if err != nil {
		return nil, fmt.Errorf("reconcile: bounding the via items of %s: %w", r.Ref, err)
	}
	out := querykind.Record{
		"unit":         newObjectEntry(u.Unit),
		"checked_at":   nil,
		"direct_total": len(u.Direct),
		"direct":       keptDirect,
		"ends_total":   len(u.Ends),
		"ends":         keptEnds,
		"via_total":    len(u.Via),
		"via":          keptVia,
	}
	if checkedAt != nil {
		out["checked_at"] = timeText(*checkedAt)
	}
	return out, nil
}
