package query

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// UnavailablePeriods returns the periods that overlap f's range as
// train.Reader.UnavailablePeriods does, in order of their start. An empty
// f.Target selects every target and the project's pauses.
func (q *Queries) UnavailablePeriods(ctx context.Context, tx *gorm.DB, f train.Filter) ([]train.UnavailablePeriod, error) {
	if err := checkFilter(f); err != nil {
		return nil, err
	}
	periods, err := q.store.Periods(ctx, tx, store.PeriodFilter{
		Projects: []ids.ProjectID{f.Project}, Targets: targets(f.Target), Since: f.Since, Until: f.Until,
	})
	if err != nil {
		return nil, err
	}
	var views []train.UnavailablePeriod
	for _, p := range periods {
		views = append(views, periodView(p))
	}
	return views, nil
}

// targets is the store's target list for a filter's target: nil, selecting
// every target, when it is empty.
func targets(target string) []string {
	if target == "" {
		return nil
	}
	return []string{target}
}
