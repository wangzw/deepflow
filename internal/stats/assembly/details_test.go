package assembly

import (
	"context"
	"errors"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/stats/tally"
	"github.com/wangzw/deepflow/internal/telemetry"
)

type telemetryStub struct {
	telemetry.Reads
	callLog
	details map[ids.RunID]telemetry.RunDetail
	asked   []ids.RunID
	err     error
}

func (s *telemetryStub) RunDetails(ctx context.Context, tx *gorm.DB, runs []ids.RunID) (map[ids.RunID]telemetry.RunDetail, error) {
	s.note(ctx, "RunDetails", tx)
	s.asked = runs
	if s.err != nil {
		return nil, s.err
	}
	out := map[ids.RunID]telemetry.RunDetail{}
	for _, id := range runs {
		if d, ok := s.details[id]; ok {
			out[id] = d
		}
	}
	return out, nil
}

func TestDetailsAdapter(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(t)
	tx := &gorm.DB{}
	models := []telemetry.ModelUsage{
		{Model: "m", Executor: telemetry.MainSession, Tokens: telemetry.Tokens{Input: 100, Output: 200, CacheRead: 300, CacheWrite: 400}, CostMicroUSD: 1000},
		{Model: "m", Executor: "sub-1", Tokens: telemetry.Tokens{Input: 1, Output: 2, CacheRead: 3, CacheWrite: 4}, CostMicroUSD: 10},
		{Model: "n", Executor: "sub-2", Tokens: telemetry.Tokens{Input: 10, Output: 20, CacheRead: 30, CacheWrite: 40}, CostMicroUSD: 20},
	}
	detail := func(id string, st telemetry.CompletionState, low bool) telemetry.RunDetail {
		return telemetry.RunDetail{Run: ids.RunID(id), State: st, PossiblyIncomplete: low, Models: models}
	}
	stub := &telemetryStub{details: map[ids.RunID]telemetry.RunDetail{
		"intact":     detail("intact", telemetry.StateIntact, false),
		"low":        detail("low", telemetry.StateIntact, true),
		"filled":     detail("filled", telemetry.StateFilled, false),
		"incomplete": detail("incomplete", telemetry.StateIncomplete, false),
		"pending":    detail("pending", telemetry.StatePending, false),
	}}
	runs := []ids.RunID{"intact", "low", "filled", "incomplete", "pending", "absent"}
	got, err := newDetails(stub).RunDetails(ctx, tx, runs)
	if err != nil {
		t.Fatal(err)
	}
	if len(stub.asked) != len(runs) || len(stub.calls) != 1 {
		t.Errorf("asked %v in %d calls, want one call for all", stub.asked, len(stub.calls))
	}
	if _, ok := got["absent"]; ok || len(got) != 5 {
		t.Errorf("absent run present or wrong size: %d entries", len(got))
	}
	wantTotal := tally.Amount{Tokens: stats.TokenCounts{Input: 111, Output: 222, CacheRead: 333, CacheWrite: 444}, Cost: 1030}
	wantSub := tally.Amount{Tokens: stats.TokenCounts{Input: 11, Output: 22, CacheRead: 33, CacheWrite: 44}, Cost: 30}
	complete := map[ids.RunID]bool{"intact": true}
	for _, id := range runs[:5] {
		d := got[id]
		if d.Total != wantTotal || d.Subagents != wantSub || d.Complete != complete[id] {
			t.Errorf("%s = %+v, want complete %v", id, d, complete[id])
		}
	}
	stub.requireAll(t, tx, "t1")

	stub.err = errors.New("disk")
	if _, err := newDetails(stub).RunDetails(ctx, tx, runs); !errors.Is(err, stub.err) {
		t.Errorf("err = %v", err)
	}
}
