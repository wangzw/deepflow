package querykinds

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/internal/store"
)

const (
	periodKindName       = reconcile.ModuleName + ".period"
	excludedPeriodsTable = "reconcile_excluded_periods"
	// periodIDSep separates the parts of a period's id; url.QueryEscape
	// escapes it inside every part.
	periodIDSep = ":"
)

var excludedPeriodRules = map[string]filterRule{
	"kind":    anyOf("kind IN ?"),
	"project": anyID[ids.ProjectID]("scope_project IN ?"),
	"open":    whether("end_at IS NULL", "end_at IS NOT NULL"),
	"from":    timeBound("(end_at IS NULL OR end_at > ?)"),
	"to":      timeBound("start_at < ?"),
}

// excludedPeriodKind is the query kind over the excluded periods, latest
// start first.
type excludedPeriodKind struct{}

func (excludedPeriodKind) Descriptor() querykind.Descriptor {
	kinds := enumValues[reconcile.PeriodKind]()
	return querykind.Descriptor{
		Name:        periodKindName,
		Module:      reconcile.ModuleName,
		Description: "Periods left out of the time a wait has lasted, open and closed, latest start first.",
		Tables:      []string{excludedPeriodsTable},
		Fields: []querykind.Field{
			{Name: "kind", Type: querykind.FieldString, Description: "Kind of period: " + joinValues(kinds) + "; unknown for a kind this service does not know."},
			{Name: "scope", Type: querykind.FieldObject, Description: "What the period belongs to (project, kind, id): a project (kind project, empty id), a target branch (kind project, id the branch) or an item; null for the whole service."},
			{Name: "start", Type: querykind.FieldTime, Description: "Start of the period."},
			{Name: "end", Type: querykind.FieldTime, Description: "End of the period; null while open."},
			{Name: "open", Type: querykind.FieldBoolean, Description: "True while the period has not ended."},
		},
		Filters: []querykind.Filter{
			{Name: "kind", Type: querykind.FieldString, Description: "Kind of period.", Values: kinds, Multiple: true},
			{Name: "project", Type: querykind.FieldID, Description: "Periods whose scope is in the project.", Multiple: true},
			{Name: "open", Type: querykind.FieldBoolean, Description: "True for open periods, false for closed ones."},
			{Name: "from", Type: querykind.FieldTime, Description: "Periods open or ending after the instant; with to, the periods that overlap [from, to)."},
			{Name: "to", Type: querykind.FieldTime, Description: "Periods starting before the instant."},
		},
	}
}

func (k excludedPeriodKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return querykind.Page{}, err
	}
	parts, err := decodeCursor(periodKindName, req.Cursor, 5)
	if err != nil {
		return querykind.Page{}, err
	}
	var after store.ExcludedPeriodRow
	if parts != nil {
		if after, err = periodKey(parts); err != nil {
			return querykind.Page{}, fmt.Errorf("%w: the cursor was not given by %s", querykind.ErrInvalidFilter, periodKindName)
		}
	}
	filtered := func() (*gorm.DB, error) {
		return applyFilter(tx.WithContext(ctx).Model(&store.ExcludedPeriodRow{}), req.Filter, excludedPeriodRules)
	}
	q, err := filtered()
	if err != nil {
		return querykind.Page{}, err
	}
	var total int64
	if err = q.Count(&total).Error; err != nil {
		return querykind.Page{}, fmt.Errorf("reconcile: counting excluded periods: %w", err)
	}
	if q, err = filtered(); err != nil {
		return querykind.Page{}, err
	}
	if parts != nil {
		// The condition follows the order below: start descending, the rest
		// of the key ascending.
		q = q.Where("(start_at < ? OR (start_at = ? AND (kind, scope_project, scope_kind, scope_id) > (?, ?, ?, ?)))",
			after.StartAt, after.StartAt, after.Kind, after.ScopeProject, after.ScopeKind, after.ScopeID)
	}
	var rows []store.ExcludedPeriodRow
	err = q.Order("start_at DESC").Order("kind").Order("scope_project").Order("scope_kind").Order("scope_id").
		Limit(req.Limit + 1).Find(&rows).Error
	if err != nil {
		return querykind.Page{}, fmt.Errorf("reconcile: listing excluded periods: %w", err)
	}
	page := querykind.Page{Total: int(total)}
	if len(rows) > req.Limit {
		rows = rows[:req.Limit]
		page.Next = encodeCursor(periodKindName, periodKeyParts(rows[len(rows)-1])...)
	}
	for _, r := range rows {
		status := "closed"
		if r.EndAt == nil {
			status = "open"
		}
		page.Items = append(page.Items, querykind.Summary{
			ID:     periodID(r),
			Title:  periodTitle(r.Decode()),
			Status: status,
			Time:   r.StartAt.UTC(),
		})
	}
	return page, nil
}

func (excludedPeriodKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	key, err := parsePeriodID(id)
	if err != nil {
		return nil, fmt.Errorf("%w: period %q", querykind.ErrNotFound, id)
	}
	var rows []store.ExcludedPeriodRow
	err = tx.WithContext(ctx).
		Where("kind = ? AND scope_project = ? AND scope_kind = ? AND scope_id = ? AND start_at = ?",
			key.Kind, key.ScopeProject, key.ScopeKind, key.ScopeID, key.StartAt).
		Limit(1).Find(&rows).Error
	if err != nil {
		return nil, fmt.Errorf("reconcile: reading period %q: %w", id, err)
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("%w: period %q", querykind.ErrNotFound, id)
	}
	p := rows[0].Decode()
	out := querykind.Record{
		"kind":  p.Kind.String(),
		"scope": nil,
		"start": timeText(p.Start),
		"end":   timeOrNil(p.End),
		"open":  p.End == nil,
	}
	if scope := newObjectEntry(p.Scope); scope != nil {
		out["scope"] = scope
	}
	return out, nil
}

// periodKeyParts returns the stored texts of r's key in the order of its id:
// kind, start, scope project, scope kind and scope id.
func periodKeyParts(r store.ExcludedPeriodRow) []string {
	return []string{r.Kind, timeText(r.StartAt), r.ScopeProject, r.ScopeKind, r.ScopeID}
}

// periodKey returns the key that periodKeyParts gave parts for, or an error
// when the start does not parse.
func periodKey(parts []string) (store.ExcludedPeriodRow, error) {
	start, err := time.Parse(time.RFC3339Nano, parts[1])
	if err != nil {
		return store.ExcludedPeriodRow{}, err
	}
	return store.ExcludedPeriodRow{
		Kind:         parts[0],
		StartAt:      start.UTC(),
		ScopeProject: parts[2],
		ScopeKind:    parts[3],
		ScopeID:      parts[4],
	}, nil
}

// periodID is the id of r: the parts of its key, each query-escaped, joined
// by periodIDSep.
func periodID(r store.ExcludedPeriodRow) string {
	parts := periodKeyParts(r)
	for i, p := range parts {
		parts[i] = url.QueryEscape(p)
	}
	return strings.Join(parts, periodIDSep)
}

// parsePeriodID returns the key of the period that periodID gave id for, or
// an error when id is not of that form.
func parsePeriodID(id string) (store.ExcludedPeriodRow, error) {
	parts := strings.Split(id, periodIDSep)
	if len(parts) != 5 {
		return store.ExcludedPeriodRow{}, fmt.Errorf("want 5 parts, got %d", len(parts))
	}
	for i, p := range parts {
		var err error
		if parts[i], err = url.QueryUnescape(p); err != nil {
			return store.ExcludedPeriodRow{}, err
		}
	}
	return periodKey(parts)
}

// periodTitle is the kind and the scope of p, the scope written
// project/kind/id, or service for the whole service.
func periodTitle(p reconcile.Period) string {
	scope := "service"
	if p.Scope != (reconcile.Object{}) {
		scope = fmt.Sprintf("%s/%s/%s", p.Scope.Project, p.Scope.Kind, p.Scope.ID)
	}
	return p.Kind.String() + " " + scope
}
