package line

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Applier, Applied and the functions below give the external tests the
// applier.
type (
	Applier = applier
	Applied = applied
)

var StallKey = stallKey

func NewApplier(st stallTimerStore, l port.LedgerWriter, w RecordWriter, r ActionRecorder) *Applier {
	return &applier{store: st, ledger: l, records: w, actions: r}
}

func (a *applier) Plan(ctx context.Context, tx *gorm.DB, project ids.ProjectID, p core.Plan, at time.Time, out *Applied) error {
	return a.plan(ctx, tx, project, p, at, out)
}

func (a *applier) Next(ctx context.Context, tx *gorm.DB, project ids.ProjectID, n core.Next, at time.Time, out *Applied) error {
	return a.next(ctx, tx, project, n, at, out)
}

func (a *applier) Finish(ctx context.Context, tx *gorm.DB, in core.Input, out *Applied) error {
	return a.finish(ctx, tx, in, out)
}
