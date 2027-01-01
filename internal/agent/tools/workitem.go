package tools

import (
	"context"
	"fmt"

	"github.com/vislake/speed/pkg/db"
	speedhttp "github.com/vislake/speed/pkg/http"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

type reportWorkItemIn struct {
	Item  ids.ItemID         `json:"item" description:"The work item, one of your unit's."`
	Event port.WorkItemEvent `json:"event" description:"started or completed."`
}

type reportWorkItemOut struct {
	Repeated      bool `json:"repeated" description:"True when the work item's latest event already is this one."`
	StopRequested bool `json:"stop_requested" description:"True when this run has been asked to stop: start no further work item."`
}

func reportWorkItemOperation() speedhttp.Operation[reportWorkItemIn, reportWorkItemOut] {
	return newOperation[reportWorkItemIn, reportWorkItemOut](
		IDReportWorkItem,
		"Report that a work item started or completed",
		"Record in the ledger that a work item of your unit started or completed. A completion reported by mistake is "+
			"undone by reporting started again. Reporting the same event again returns repeated true. stop_requested "+
			"true means this run has been asked to stop: start no further work item. A 422 names what is invalid; a "+
			"404 means the item does not exist.",
		"The work item and the event.",
		notFoundProblem("The item does not exist."),
	)
}

func reportWorkItem(d Deps) func(context.Context, agent.Caller, reportWorkItemIn) (reportWorkItemOut, error) {
	return func(ctx context.Context, c agent.Caller, in reportWorkItemIn) (reportWorkItemOut, error) {
		if _, err := ids.Parse[ids.ItemID](string(in.Item)); err != nil {
			return reportWorkItemOut{}, fmt.Errorf("%w: item: %w", agent.ErrInvalidRequest, err)
		}
		if _, err := port.ParseWorkItemEvent(string(in.Event)); err != nil {
			return reportWorkItemOut{}, fmt.Errorf("%w: event: %w", agent.ErrInvalidRequest, err)
		}
		var out reportWorkItemOut
		err := db.Transact(ctx, d.DB, func(ctx context.Context, tx *gorm.DB) error {
			info, err := d.Ledger.Item(ctx, tx, in.Item)
			if err != nil {
				return err
			}
			if info.Kind != port.ItemWorkItem || info.Unit != c.Owner.Item {
				return fmt.Errorf("%w: item: %s is not a work item of your unit %s", agent.ErrInvalidRequest, in.Item, c.Owner.Item)
			}
			repeated, err := d.Ledger.RecordWorkItem(ctx, tx, port.WorkItemReport{Item: in.Item, Event: in.Event, Run: c.Run})
			if err != nil {
				return err
			}
			run, err := d.Store.Run(ctx, tx, c.Run)
			if err != nil {
				return err
			}
			out = reportWorkItemOut{Repeated: repeated, StopRequested: !run.StopRequestedAt.IsZero()}
			return nil
		})
		if err != nil {
			return reportWorkItemOut{}, err
		}
		return out, nil
	}
}
