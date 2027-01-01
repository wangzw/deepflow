package porttest

import (
	"context"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Ledger is a programmable port.Ledger.
type Ledger struct {
	ChangeSeqFunc       func() uint64
	WaitChangeFunc      func(ctx context.Context, seen uint64) (uint64, error)
	WriteFunc           func(ctx context.Context, tx *gorm.DB, w port.LedgerWrite) (port.WriteResult, error)
	ItemsFunc           func(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]port.ItemInfo, error)
	OpenItemsFunc       func(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]port.ItemInfo, error)
	UnitsFunc           func(ctx context.Context, tx *gorm.DB, units []ids.ItemID) ([]port.UnitValues, error)
	DecisionsFunc       func(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]port.DecisionValue, error)
	TasksFunc           func(ctx context.Context, tx *gorm.DB, tasks []ids.ItemID) ([]port.TaskValues, error)
	WaitersFunc         func(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error)
	HoldsNamingFunc     func(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error)
	ProjectPendingsFunc func(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]port.PendingValue, error)
	PendingFunc         func(ctx context.Context, tx *gorm.DB, id ids.PendingID) (port.PendingValue, error)
	EventItemFunc       func(ctx context.Context, tx *gorm.DB, id ids.EventID) (port.ItemInfo, error)
	DecisionSubjectFunc func(ctx context.Context, tx *gorm.DB, id ids.DecisionID) (ids.ProjectID, ids.ItemID, error)
	OriginTasksFunc     func(ctx context.Context, tx *gorm.DB, origin port.Origin) ([]port.ItemInfo, error)
	CheckCycleFunc      func(ctx context.Context, tx *gorm.DB, p port.CycleProposal) (port.CycleResult, error)
	ChangesFunc         func(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]port.LedgerChange, error)
	ChangeFunc          func(ctx context.Context, tx *gorm.DB, number int64) (port.LedgerChange, error)
	LatestChangeFunc    func(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (int64, error)

	rec recorder
}

var _ port.Ledger = (*Ledger)(nil)

// Calls returns every call so far in order, failed ones included.
func (l *Ledger) Calls() []Call { return l.rec.snapshot() }

// ChangeSeq implements port.Ledger.
func (l *Ledger) ChangeSeq() uint64 { return changeSeq(&l.rec, l.ChangeSeqFunc) }

// WaitChange implements port.Ledger.
func (l *Ledger) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	return waitChange(ctx, &l.rec, l.WaitChangeFunc, seen)
}

// Write implements port.Ledger.
func (l *Ledger) Write(ctx context.Context, tx *gorm.DB, w port.LedgerWrite) (port.WriteResult, error) {
	f := l.WriteFunc
	if err := l.rec.enter(ctx, "Write", tx, f != nil, w); err != nil {
		return port.WriteResult{}, err
	}
	return f(ctx, tx, w)
}

// Items implements port.Ledger.
func (l *Ledger) Items(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]port.ItemInfo, error) {
	f := l.ItemsFunc
	if err := l.rec.enter(ctx, "Items", tx, f != nil, items); err != nil {
		return nil, err
	}
	return f(ctx, tx, items)
}

// OpenItems implements port.Ledger.
func (l *Ledger) OpenItems(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]port.ItemInfo, error) {
	f := l.OpenItemsFunc
	if err := l.rec.enter(ctx, "OpenItems", tx, f != nil, project); err != nil {
		return nil, err
	}
	return f(ctx, tx, project)
}

// Units implements port.Ledger.
func (l *Ledger) Units(ctx context.Context, tx *gorm.DB, units []ids.ItemID) ([]port.UnitValues, error) {
	f := l.UnitsFunc
	if err := l.rec.enter(ctx, "Units", tx, f != nil, units); err != nil {
		return nil, err
	}
	return f(ctx, tx, units)
}

// Decisions implements port.Ledger.
func (l *Ledger) Decisions(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]port.DecisionValue, error) {
	f := l.DecisionsFunc
	if err := l.rec.enter(ctx, "Decisions", tx, f != nil, items); err != nil {
		return nil, err
	}
	return f(ctx, tx, items)
}

// DecisionsOf returns a DecisionsFunc that serves all: the decisions about
// the items asked for, in the order of all, which is the registration order.
func DecisionsOf(all []port.DecisionValue) func(context.Context, *gorm.DB, []ids.ItemID) ([]port.DecisionValue, error) {
	return func(_ context.Context, _ *gorm.DB, items []ids.ItemID) ([]port.DecisionValue, error) {
		var out []port.DecisionValue
		for _, d := range all {
			if slices.Contains(items, d.Item) {
				out = append(out, d)
			}
		}
		return out, nil
	}
}

// Tasks implements port.Ledger.
func (l *Ledger) Tasks(ctx context.Context, tx *gorm.DB, tasks []ids.ItemID) ([]port.TaskValues, error) {
	f := l.TasksFunc
	if err := l.rec.enter(ctx, "Tasks", tx, f != nil, tasks); err != nil {
		return nil, err
	}
	return f(ctx, tx, tasks)
}

// Waiters implements port.Ledger.
func (l *Ledger) Waiters(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
	f := l.WaitersFunc
	if err := l.rec.enter(ctx, "Waiters", tx, f != nil, items); err != nil {
		return nil, err
	}
	return f(ctx, tx, items)
}

// HoldsNaming implements port.Ledger.
func (l *Ledger) HoldsNaming(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
	f := l.HoldsNamingFunc
	if err := l.rec.enter(ctx, "HoldsNaming", tx, f != nil, items); err != nil {
		return nil, err
	}
	return f(ctx, tx, items)
}

// ProjectPendings implements port.Ledger.
func (l *Ledger) ProjectPendings(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]port.PendingValue, error) {
	f := l.ProjectPendingsFunc
	if err := l.rec.enter(ctx, "ProjectPendings", tx, f != nil, project); err != nil {
		return nil, err
	}
	return f(ctx, tx, project)
}

// Pending implements port.Ledger.
func (l *Ledger) Pending(ctx context.Context, tx *gorm.DB, id ids.PendingID) (port.PendingValue, error) {
	f := l.PendingFunc
	if err := l.rec.enter(ctx, "Pending", tx, f != nil, id); err != nil {
		return port.PendingValue{}, err
	}
	return f(ctx, tx, id)
}

// EventItem implements port.Ledger.
func (l *Ledger) EventItem(ctx context.Context, tx *gorm.DB, id ids.EventID) (port.ItemInfo, error) {
	f := l.EventItemFunc
	if err := l.rec.enter(ctx, "EventItem", tx, f != nil, id); err != nil {
		return port.ItemInfo{}, err
	}
	return f(ctx, tx, id)
}

// DecisionSubject implements port.Ledger.
func (l *Ledger) DecisionSubject(ctx context.Context, tx *gorm.DB, id ids.DecisionID) (ids.ProjectID, ids.ItemID, error) {
	f := l.DecisionSubjectFunc
	if err := l.rec.enter(ctx, "DecisionSubject", tx, f != nil, id); err != nil {
		return "", "", err
	}
	return f(ctx, tx, id)
}

// OriginTasks implements port.Ledger.
func (l *Ledger) OriginTasks(ctx context.Context, tx *gorm.DB, origin port.Origin) ([]port.ItemInfo, error) {
	f := l.OriginTasksFunc
	if err := l.rec.enter(ctx, "OriginTasks", tx, f != nil, origin); err != nil {
		return nil, err
	}
	return f(ctx, tx, origin)
}

// CheckCycle implements port.Ledger.
func (l *Ledger) CheckCycle(ctx context.Context, tx *gorm.DB, p port.CycleProposal) (port.CycleResult, error) {
	f := l.CheckCycleFunc
	if err := l.rec.enter(ctx, "CheckCycle", tx, f != nil, p); err != nil {
		return port.CycleResult{}, err
	}
	return f(ctx, tx, p)
}

// Changes implements port.Ledger.
func (l *Ledger) Changes(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]port.LedgerChange, error) {
	f := l.ChangesFunc
	if err := l.rec.enter(ctx, "Changes", tx, f != nil, project, after, limit); err != nil {
		return nil, err
	}
	return f(ctx, tx, project, after, limit)
}

// Change implements port.Ledger.
func (l *Ledger) Change(ctx context.Context, tx *gorm.DB, number int64) (port.LedgerChange, error) {
	f := l.ChangeFunc
	if err := l.rec.enter(ctx, "Change", tx, f != nil, number); err != nil {
		return port.LedgerChange{}, err
	}
	return f(ctx, tx, number)
}

// LatestChange implements port.Ledger.
func (l *Ledger) LatestChange(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (int64, error) {
	f := l.LatestChangeFunc
	if err := l.rec.enter(ctx, "LatestChange", tx, f != nil, project); err != nil {
		return 0, err
	}
	return f(ctx, tx, project)
}
