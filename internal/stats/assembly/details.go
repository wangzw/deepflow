package assembly

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/stats/port"
	"github.com/wangzw/deepflow/internal/stats/tally"
	"github.com/wangzw/deepflow/internal/telemetry"
)

var _ port.Details = (*detailsAdapter)(nil)

// detailsAdapter reads the details of runs from telemetry.
type detailsAdapter struct{ src telemetry.Reads }

func newDetails(src telemetry.Reads) *detailsAdapter { return &detailsAdapter{src: src} }

func (a *detailsAdapter) RunDetails(ctx context.Context, tx *gorm.DB, runs []ids.RunID) (map[ids.RunID]port.RunDetail, error) {
	got, err := a.src.RunDetails(ctx, tx, runs)
	if err != nil {
		return nil, fmt.Errorf("stats: read details of %d runs: %w", len(runs), err)
	}
	out := make(map[ids.RunID]port.RunDetail, len(got))
	for id, d := range got {
		_, sub := d.Split()
		out[id] = port.RunDetail{
			Total:     amount(d.Total()),
			Subagents: amount(sub),
			Complete:  d.State == telemetry.StateIntact && !d.PossiblyIncomplete,
		}
	}
	return out, nil
}

func amount(u telemetry.Usage) tally.Amount {
	return tally.Amount{
		Tokens: stats.TokenCounts{Input: u.Tokens.Input, Output: u.Tokens.Output, CacheRead: u.Tokens.CacheRead, CacheWrite: u.Tokens.CacheWrite},
		Cost:   u.CostMicroUSD,
	}
}
