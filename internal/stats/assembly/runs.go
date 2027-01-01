package assembly

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/stats/port"
	"github.com/wangzw/deepflow/internal/stats/tally"
)

var _ port.Runs = (*runsAdapter)(nil)

// runsAdapter reads the runs of sessions from agent.
type runsAdapter struct{ src agent.RecordReads }

func newRuns(src agent.RecordReads) *runsAdapter { return &runsAdapter{src: src} }

func (a *runsAdapter) Runs(ctx context.Context, tx *gorm.DB, sel port.RunSelect) ([]tally.RunFact, error) {
	recs, err := a.src.Runs(ctx, tx, agent.RunQuery{
		Projects:  sel.Projects,
		Items:     sel.Items,
		Ended:     true,
		Running:   sel.Running,
		EndedFrom: sel.EndedFrom,
		EndedTo:   sel.EndedTo,
	})
	if err != nil {
		return nil, fmt.Errorf("stats: read runs: %w", err)
	}
	out := make([]tally.RunFact, 0, len(recs))
	for _, r := range recs {
		out = append(out, runFact(r))
	}
	return out, nil
}

func runFact(r agent.RunRecord) tally.RunFact {
	f := tally.RunFact{
		ID:        r.ID,
		Kind:      tally.SessionKind(r.Kind),
		Project:   r.Owner.Project,
		Item:      r.Owner.Item,
		StartedAt: r.StartedAt,
		EndedAt:   r.EndedAt,
	}
	if r.Outcome != nil {
		switch r.Outcome.Kind {
		case agent.OutcomeNotStarted:
			f.NotStarted = true
		case agent.OutcomeNoResult, agent.OutcomeInvalidResult, agent.OutcomeLost:
			f.WithoutValidResult = true
		}
	}
	if r.Usage != nil && !r.EndedAt.IsZero() {
		t := r.Usage.Total()
		f.Usage = &tally.Amount{
			Tokens: stats.TokenCounts{Input: t.Input, Output: t.Output, CacheRead: t.CacheRead, CacheWrite: t.CacheWrite},
			Cost:   r.Usage.Cost,
		}
		f.Backfilled = r.Usage.Source == agent.UsageSourceBackfill
		f.NoCost = r.Usage.NoCost
	}
	return f
}
