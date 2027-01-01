// Package usagekind registers the query kind stats.usage, which answers the
// usage of one scope from stats.Service. The kind has no table; every record
// is computed in the caller's read-only transaction.
package usagekind

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/stats/port"
)

const (
	moduleName = "stats"
	kindName   = moduleName + ".usage"
	serviceID  = string(stats.ScopeService)
	cursorTag  = "o"
)

type kind struct {
	svc      stats.Service
	projects port.Projects
}

// New returns the query kind stats.usage. The ids are service,
// project:<project id>, task:<item id> and unit:<item id>, each optionally
// followed by @<from>..<to> with local dates YYYY-MM-DD.
func New(svc stats.Service, projects port.Projects) querykind.Kind {
	return &kind{svc: svc, projects: projects}
}

func (*kind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:   kindName,
		Module: moduleName,
		Description: "Token usage and estimated cost of the service, one project, one task or one unit. " +
			"The id names the scope: service, project:<project id>, task:<item id> or unit:<item id>; " +
			"append @<from>..<to> (local dates, YYYY-MM-DD, both required) to count only runs that ended " +
			"in that closed range. Costs are estimated, not a bill: cost_micro_usd is an integer number of micro-USD, except in " +
			"average_per_ended_unit of a project, whose tokens and cost_micro_usd are floating-point averages. " +
			"The top-level fields are the fields of the result; list returns the service and the confirmed " +
			"projects, and task and unit ids come from the ledger kinds.",
		Fields: []querykind.Field{
			{Name: "scope", Type: querykind.FieldString, Description: "service, project, task or unit."},
			{Name: "id", Type: querykind.FieldString, Description: "The id of the record, including the date range."},
			{Name: "from", Type: querykind.FieldString, Description: "First local date of the range, null without a range."},
			{Name: "to", Type: querykind.FieldString, Description: "Last local date of the range, null without a range."},
			{Name: "total", Type: querykind.FieldObject, Description: "Usage of the scope: input, output, cache_read, cache_write, cost_micro_usd, runs, duration_ns."},
			{Name: "categories", Type: querykind.FieldList, Description: "Usage per category (implementation, review, architect, coordination) with its share of the total."},
			{Name: "days", Type: querykind.FieldList, Description: "Usage per local day that has a finished run, by category, ascending."},
			{Name: "excluded", Type: querykind.FieldObject, Description: "Runs left out of the total: in_progress (null outside today's range), without_usage, back_filled, no_cost."},
			{Name: "detail", Type: querykind.FieldObject, Description: "The part of the result specific to the scope; the task rows of a project carry no days."},
		},
	}
}

func (k *kind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return querykind.Page{}, err
	}
	if req.Limit < 1 {
		return querykind.Page{}, fmt.Errorf("%w: limit %d is not positive", querykind.ErrInvalidFilter, req.Limit)
	}
	facts, err := k.projects.Projects(ctx, tx)
	if err != nil {
		return querykind.Page{}, fmt.Errorf("stats: listing projects: %w", err)
	}
	sort.SliceStable(facts, func(i, j int) bool {
		if facts[i].Name != facts[j].Name {
			return facts[i].Name < facts[j].Name
		}
		return facts[i].ID < facts[j].ID
	})
	all := make([]querykind.Summary, 0, len(facts)+1)
	all = append(all, querykind.Summary{ID: serviceID, Title: serviceID})
	for _, p := range facts {
		all = append(all, querykind.Summary{ID: formatID(stats.ProjectScope(p.ID), nil), Title: p.Name})
	}
	start, err := parseCursor(req.Cursor, len(all))
	if err != nil {
		return querykind.Page{}, err
	}
	end := min(start+req.Limit, len(all))
	page := querykind.Page{Items: all[start:end], Total: len(all)}
	if end < len(all) {
		page.Next = cursorTag + strconv.Itoa(end)
	}
	return page, nil
}

func (k *kind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	scope, dates, err := parseID(id)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", querykind.ErrNotFound, err)
	}
	res, err := k.svc.Usage(ctx, tx, scope, dates)
	switch {
	case errors.Is(err, stats.ErrNotFound), errors.Is(err, stats.ErrInvalid):
		return nil, fmt.Errorf("%w: usage %q: %w", querykind.ErrNotFound, id, err)
	case err != nil:
		return nil, err
	}
	return record(id, res), nil
}

func parseCursor(c string, total int) (int, error) {
	if c == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(strings.TrimPrefix(c, cursorTag))
	if !strings.HasPrefix(c, cursorTag) || err != nil || n < 1 || n >= total || cursorTag+strconv.Itoa(n) != c {
		return 0, fmt.Errorf("%w: cursor %q", querykind.ErrInvalidFilter, c)
	}
	return n, nil
}

func formatID(s stats.Scope, r *stats.DateRange) string {
	id := string(s.Kind)
	switch s.Kind {
	case stats.ScopeProject:
		id += ":" + string(s.Project)
	case stats.ScopeTask, stats.ScopeUnit:
		id += ":" + string(s.Item)
	}
	if r != nil {
		id += "@" + r.From.String() + ".." + r.To.String()
	}
	return id
}

var errBadID = errors.New("malformed usage id")

func parseID(id string) (stats.Scope, *stats.DateRange, error) {
	head, span, hasRange := strings.Cut(id, "@")
	var dates *stats.DateRange
	if hasRange {
		from, to, ok := strings.Cut(span, "..")
		if !ok {
			return stats.Scope{}, nil, fmt.Errorf("%w %q: the range is not <from>..<to>", errBadID, id)
		}
		f, err := stats.ParseDate(from)
		if err != nil {
			return stats.Scope{}, nil, fmt.Errorf("%w %q: %w", errBadID, id, err)
		}
		t, err := stats.ParseDate(to)
		if err != nil {
			return stats.Scope{}, nil, fmt.Errorf("%w %q: %w", errBadID, id, err)
		}
		dates = &stats.DateRange{From: f, To: t}
		if err := dates.Validate(); err != nil {
			return stats.Scope{}, nil, fmt.Errorf("%w %q: %w", errBadID, id, err)
		}
	}
	prefix, ident, hasIdent := strings.Cut(head, ":")
	var scope stats.Scope
	switch {
	case prefix == serviceID && !hasIdent:
		scope = stats.ServiceScope()
	case !hasIdent || ident == "":
		return stats.Scope{}, nil, fmt.Errorf("%w %q: the scope needs an identifier", errBadID, id)
	case prefix == string(stats.ScopeProject):
		scope = stats.ProjectScope(ids.ProjectID(ident))
	case prefix == string(stats.ScopeTask):
		scope = stats.TaskScope(ids.ItemID(ident))
	case prefix == string(stats.ScopeUnit):
		scope = stats.UnitScope(ids.ItemID(ident))
	default:
		return stats.Scope{}, nil, fmt.Errorf("%w %q: unknown scope %q", errBadID, id, prefix)
	}
	return scope, dates, nil
}
