package querykinds

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

const (
	periodKindName = train.ModuleName + ".period"
	periodsTable   = "train_unavailable_periods"
)

// periodKind is the query kind over the periods when a target branch or a
// whole project could not take entries, in project and period number order.
type periodKind struct{ s store.ReadRepository }

func (periodKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        periodKindName,
		Module:      train.ModuleName,
		Description: "Periods when a target branch, or a whole project, was unavailable to the train, and why, in project and period number order.",
		Tables:      []string{periodsTable},
		Fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "The project."},
			{Name: "no", Type: querykind.FieldInteger, Description: "The period's number within the project, from 1."},
			{Name: "target", Type: querykind.FieldString, Description: "The target branch; empty for a period of the whole project."},
			{Name: "reason", Type: querykind.FieldString, Description: "Why the period began: broken, full, paused or missing."},
			{Name: "started_at", Type: querykind.FieldTime, Description: "When the period began."},
			{Name: "ended_at", Type: querykind.FieldTime, Description: "When the period ended; null while it is open."},
			{Name: "open", Type: querykind.FieldBoolean, Description: "True while the period has not ended."},
		},
		Filters: []querykind.Filter{
			{Name: "project", Type: querykind.FieldID, Description: "The project.", Multiple: true},
			{Name: "target", Type: querykind.FieldString, Description: "The target branch; the empty name selects the periods of a whole project.", Multiple: true},
			{Name: "reason", Type: querykind.FieldString, Description: "Why the period began.", Multiple: true, Values: []string{
				string(train.UnavailableBroken), string(train.UnavailableFull), string(train.UnavailablePaused), string(train.UnavailableMissing),
			}},
			{Name: "open", Type: querykind.FieldBoolean, Description: "True keeps the periods that have not ended; false does not filter."},
			{Name: "since", Type: querykind.FieldTime, Description: "Keeps the periods open at this instant or ended after it."},
			{Name: "until", Type: querykind.FieldTime, Description: "Keeps the periods started before this instant."},
		},
	}
}

func (k periodKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	d := k.Descriptor()
	if err := checkLimit(req.Limit); err != nil {
		return querykind.Page{}, err
	}
	if err := querykind.CheckFilter(d, req.Filter); err != nil {
		return querykind.Page{}, err
	}
	after, err := decodeCursor(d.Name, req.Cursor)
	if err != nil {
		return querykind.Page{}, err
	}
	var f store.PeriodFilter
	if f.Projects, err = filterIDs[ids.ProjectID](req.Filter, "project"); err != nil {
		return querykind.Page{}, err
	}
	if f.Targets, err = filterStrings[string](req.Filter, "target"); err != nil {
		return querykind.Page{}, err
	}
	if f.Reasons, err = filterStrings[train.UnavailableReason](req.Filter, "reason"); err != nil {
		return querykind.Page{}, err
	}
	open, err := filterBool(req.Filter, "open")
	if err != nil {
		return querykind.Page{}, err
	}
	f.Open = open != nil && *open
	if f.Since, err = filterTime(req.Filter, "since"); err != nil {
		return querykind.Page{}, err
	}
	if f.Until, err = filterTime(req.Filter, "until"); err != nil {
		return querykind.Page{}, err
	}
	var page querykind.Page
	err = inTx(ctx, k.s, tx, func(tx *gorm.DB) error {
		periods, total, readErr := k.s.PeriodPage(ctx, tx, f, after, req.Limit+1)
		if readErr != nil {
			return fmt.Errorf("train: listing periods: %w", readErr)
		}
		page.Total = total
		if len(periods) > req.Limit {
			periods = periods[:req.Limit]
			last := periods[len(periods)-1]
			page.Next = encodeCursor(d.Name, store.Position{Project: last.Project, Number: last.No})
		}
		for _, p := range periods {
			page.Items = append(page.Items, querykind.Summary{
				ID: recordID(p.Project, fmt.Sprint(p.No)), Title: p.Target, Status: string(p.Reason), Time: p.StartedAt.UTC(),
			})
		}
		return nil
	})
	if err != nil {
		return querykind.Page{}, err
	}
	return page, nil
}

func (k periodKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	project, rest, err := splitRecordID(id)
	if err != nil {
		return nil, err
	}
	no, ok := numberOf(rest)
	if !ok {
		return nil, missing("period", id)
	}
	var rec querykind.Record
	err = inTx(ctx, k.s, tx, func(tx *gorm.DB) error {
		periods, _, readErr := k.s.PeriodPage(ctx, tx, store.PeriodFilter{Projects: []ids.ProjectID{project}}, &store.Position{Project: project, Number: no - 1}, 1)
		if readErr != nil {
			return fmt.Errorf("train: reading a period: %w", readErr)
		}
		if len(periods) == 0 || periods[0].No != no {
			return missing("period", id)
		}
		p := periods[0]
		rec = querykind.Record{
			"project": string(p.Project), "no": p.No, "target": cutText(p.Target, entryTextLimit), "reason": string(p.Reason),
			"started_at": timeText(p.StartedAt), "ended_at": optTime(p.EndedAt), "open": p.EndedAt.IsZero(),
		}
		return nil
	})
	return rec, err
}
