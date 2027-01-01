package querykinds

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/internal/store"
)

const (
	checkKindName   = reconcile.ModuleName + ".check"
	checkStateTable = "reconcile_check_state"
	// checkRecordID identifies the one record of the check kind.
	checkRecordID = "check"
)

// checkKind is the query kind over the check state: one record for the
// tenant, with empty values before the first write.
type checkKind struct{}

func (checkKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        checkKindName,
		Module:      reconcile.ModuleName,
		Description: "When reconcile last checked, when the service was last recorded alive, and the last position given to an anomaly's appearance or clearing. One record with the id check; its values are null and 0 before the first check.",
		Tables:      []string{checkStateTable},
		Fields: []querykind.Field{
			{Name: "checked_at", Type: querykind.FieldTime, Description: "Time of the last successful check; null before the first."},
			{Name: "alive_at", Type: querykind.FieldTime, Description: "Last recorded instant the service was alive; null before the first."},
			{Name: "last_position", Type: querykind.FieldInteger, Description: "Last position given out; 0 before the first."},
		},
	}
}

func (k checkKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return querykind.Page{}, err
	}
	if req.Cursor != "" {
		return querykind.Page{}, fmt.Errorf("%w: the cursor was not given by %s", querykind.ErrInvalidFilter, checkKindName)
	}
	state, err := readCheckState(ctx, tx)
	if err != nil {
		return querykind.Page{}, err
	}
	item := querykind.Summary{ID: checkRecordID, Title: checkRecordID, Status: "never_checked"}
	if state.CheckedAt != nil {
		item.Status = "checked"
		item.Time = state.CheckedAt.UTC()
	}
	return querykind.Page{Items: []querykind.Summary{item}, Total: 1}, nil
}

func (checkKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	if id != checkRecordID {
		return nil, fmt.Errorf("%w: check state %q", querykind.ErrNotFound, id)
	}
	state, err := readCheckState(ctx, tx)
	if err != nil {
		return nil, err
	}
	return querykind.Record{
		"checked_at":    timeOrNil(state.CheckedAt),
		"alive_at":      timeOrNil(state.AliveAt),
		"last_position": state.LastPos,
	}, nil
}

// readCheckState returns the tenant's check state, the zero row before the
// first write.
func readCheckState(ctx context.Context, tx *gorm.DB) (store.CheckStateRow, error) {
	var rows []store.CheckStateRow
	if err := tx.WithContext(ctx).Limit(1).Find(&rows).Error; err != nil {
		return store.CheckStateRow{}, fmt.Errorf("reconcile: reading the check state: %w", err)
	}
	if len(rows) == 0 {
		return store.CheckStateRow{}, nil
	}
	return rows[0], nil
}

// timeOrNil is the text of *t, or nil when t is nil.
func timeOrNil(t *time.Time) any {
	if t == nil {
		return nil
	}
	return timeText(*t)
}
