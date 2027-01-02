package queries

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Reports returns one page of the reports that rq.Project received or sent,
// or of every report, in the order they were received. Waits come from
// State in the same transaction.
func (q *Queries) Reports(ctx context.Context, tx *gorm.DB, rq flow.ReportQuery) (flow.ReportPage, error) {
	check := checkList(listReports, rq.Validate(), rq.Cursor)
	return delegate(ctx, q, tx, check, func(tx *gorm.DB) (flow.ReportPage, error) {
		stored, err := q.reportsOf(ctx, tx, rq.Project)
		if err != nil {
			return flow.ReportPage{}, err
		}
		page, next, err := paged(listReports, stored, rq.Cursor, rq.Limit, reportKey)
		if err != nil {
			return flow.ReportPage{}, err
		}
		out := flow.ReportPage{Next: next}
		if len(page) == 0 {
			return out, nil
		}
		reports := make([]ids.ReportID, len(page))
		for i, r := range page {
			reports[i] = r.ID
		}
		waits, err := q.state.ReportWaits(ctx, tx, reports)
		if err != nil {
			return flow.ReportPage{}, readFailed("the waits of the reports", err)
		}
		for _, r := range page {
			v, err := q.reportView(ctx, tx, r)
			if err != nil {
				return flow.ReportPage{}, err
			}
			v.Waits = slices.Clone(waits[r.ID])
			out.Reports = append(out.Reports, v)
		}
		return out, nil
	})
}

// reportsOf returns the reports project received or sent, in the order of
// their keys.
func (q *Queries) reportsOf(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]store.Report, error) {
	filters := []store.ReportFilter{{}}
	if project != "" {
		filters = []store.ReportFilter{{Projects: []ids.ProjectID{project}}, {FromProjects: []ids.ProjectID{project}}}
	}
	var all []store.Report
	for _, f := range filters {
		got, err := q.store.Reports(ctx, tx, f)
		if err != nil {
			return nil, readFailed("the reports", err)
		}
		for _, r := range got {
			if !slices.ContainsFunc(all, func(o store.Report) bool { return o.ID == r.ID }) {
				all = append(all, r)
			}
		}
	}
	slices.SortStableFunc(all, func(a, b store.Report) int { return strings.Compare(reportKey(a), reportKey(b)) })
	return all, nil
}

func reportKey(r store.Report) string { return timeKey(r.ReceivedAt) + "/" + string(r.ID) }

func (q *Queries) reportView(ctx context.Context, tx *gorm.DB, r store.Report) (flow.ReportView, error) {
	progress, err := flow.ParseReportProgress(r.Progress)
	if err != nil {
		return flow.ReportView{}, fmt.Errorf("%w: report %s: %w", core.ErrInvalid, r.ID, err)
	}
	v := flow.ReportView{
		ID: r.ID, Project: r.Project, From: r.FromProject, FromTask: r.FromTask, Follows: r.Follows, Content: r.Content,
		Basis: slices.Clone(r.Basis), Conclusion: slices.Clone(r.Conclusion), UserAnswer: slices.Clone(r.UserAnswer),
		Progress: progress, ReceivedAt: r.ReceivedAt, Since: r.UpdatedAt,
	}
	if len(r.KnownItems) > 0 {
		if json.Unmarshal(r.KnownItems, &v.Existing) != nil {
			return flow.ReportView{}, fmt.Errorf("%w: report %s: the known items are not a list of texts", core.ErrInvalid, r.ID)
		}
	}
	tasks, err := q.ledger.OriginTasks(ctx, tx, port.Origin{Report: r.ID})
	if err != nil {
		return flow.ReportView{}, readFailed("the tasks of a report", err)
	}
	for _, t := range tasks {
		v.Tasks = append(v.Tasks, t.ID)
	}
	return v, nil
}
