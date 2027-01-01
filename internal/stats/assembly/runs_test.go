package assembly

import (
	"context"
	"errors"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/stats/port"
	"github.com/wangzw/deepflow/internal/stats/tally"
)

type agentStub struct {
	agent.RecordReads
	callLog
	recs  []agent.RunRecord
	query agent.RunQuery
	err   error
}

func (s *agentStub) Runs(ctx context.Context, tx *gorm.DB, q agent.RunQuery) ([]agent.RunRecord, error) {
	s.note(ctx, "Runs", tx)
	s.query = q
	return s.recs, s.err
}

func TestRunsAdapter(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(t)
	tx := &gorm.DB{}
	start := time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)

	sessionKinds := []agent.SessionKind{agent.KindArchitect, agent.KindEngineer, agent.KindReviewer, agent.KindTriager, agent.KindDispatcher, agent.KindAssistant}
	outcomes := []struct {
		kind         agent.OutcomeKind
		notStarted   bool
		withoutValid bool
	}{
		{agent.OutcomeNotStarted, true, false},
		{agent.OutcomeStopped, false, false},
		{agent.OutcomeLost, false, true},
		{agent.OutcomeLoginExpired, false, false},
		{agent.OutcomeRateLimited, false, false},
		{agent.OutcomeServerError, false, false},
		{agent.OutcomeNoResult, false, true},
		{agent.OutcomeInvalidResult, false, true},
		{agent.OutcomeValidResult, false, false},
	}

	t.Run("kinds and outcomes", func(t *testing.T) {
		t.Parallel()
		var recs []agent.RunRecord
		for i, k := range sessionKinds {
			recs = append(recs, agent.RunRecord{
				ID: ids.RunID("k" + string(k)), Kind: k, StartedAt: start, EndedAt: end,
				Owner:   agent.Owner{Project: "p1", Item: ids.ItemID("i" + string(rune('0'+i)))},
				Outcome: &agent.Outcome{Kind: agent.OutcomeValidResult},
			})
		}
		for _, o := range outcomes {
			recs = append(recs, agent.RunRecord{
				ID: ids.RunID("o" + string(o.kind)), Kind: agent.KindEngineer, StartedAt: start, EndedAt: end,
				Outcome: &agent.Outcome{Kind: o.kind},
			})
		}
		stub := &agentStub{recs: recs}
		got, err := newRuns(stub).Runs(ctx, tx, port.RunSelect{})
		if err != nil || len(got) != len(recs) {
			t.Fatalf("got %d facts, %v", len(got), err)
		}
		for i, k := range sessionKinds {
			f := got[i]
			if f.Kind != tally.SessionKind(k) || f.Project != "p1" || f.Item != recs[i].Owner.Item || !f.StartedAt.Equal(start) || !f.EndedAt.Equal(end) || f.NotStarted || f.WithoutValidResult {
				t.Errorf("session kind %s: %+v", k, f)
			}
		}
		for i, o := range outcomes {
			f := got[len(sessionKinds)+i]
			if f.NotStarted != o.notStarted || f.WithoutValidResult != o.withoutValid {
				t.Errorf("outcome %s: NotStarted %v WithoutValidResult %v", o.kind, f.NotStarted, f.WithoutValidResult)
			}
		}
		stub.requireAll(t, tx, "t1")
	})

	t.Run("usage", func(t *testing.T) {
		t.Parallel()
		two := agent.Usage{
			Models: []agent.ModelUsage{
				{Model: "a", Tokens: agent.Tokens{Input: 1, Output: 2, CacheRead: 3, CacheWrite: 4}},
				{Model: "b", Tokens: agent.Tokens{Input: 10, Output: 20, CacheRead: 30, CacheWrite: 40}},
			},
			Cost: 1234,
		}
		noCost := agent.Usage{Models: []agent.ModelUsage{{Model: "a", Tokens: agent.Tokens{Input: 5}}}, NoCost: true}
		fin := func(id string, u *agent.RunUsage) agent.RunRecord {
			return agent.RunRecord{ID: ids.RunID(id), Kind: agent.KindEngineer, StartedAt: start, EndedAt: end, Outcome: &agent.Outcome{Kind: agent.OutcomeValidResult}, Usage: u}
		}
		stub := &agentStub{recs: []agent.RunRecord{
			fin("total", &agent.RunUsage{Usage: two, Source: agent.UsageSourceTotal}),
			fin("backfill", &agent.RunUsage{Usage: two, Source: agent.UsageSourceBackfill, PossiblyLow: true}),
			fin("nocost", &agent.RunUsage{Usage: noCost, Source: agent.UsageSourceTotal}),
			fin("none", nil),
			{ID: "running", Kind: agent.KindEngineer, StartedAt: start, Usage: &agent.RunUsage{Usage: two, Source: agent.UsageSourceTotal}},
		}}
		got, err := newRuns(stub).Runs(ctx, tx, port.RunSelect{Running: true})
		if err != nil || len(got) != 5 {
			t.Fatalf("got %d facts, %v", len(got), err)
		}
		sum := &tally.Amount{Tokens: stats.TokenCounts{Input: 11, Output: 22, CacheRead: 33, CacheWrite: 44}, Cost: 1234}
		if got[0].Usage == nil || *got[0].Usage != *sum || got[0].Backfilled || got[0].NoCost {
			t.Errorf("total run: %+v", got[0])
		}
		if got[1].Usage == nil || *got[1].Usage != *sum || !got[1].Backfilled {
			t.Errorf("backfilled run: %+v", got[1])
		}
		if got[2].Usage == nil || got[2].Usage.Tokens.Input != 5 || got[2].Usage.Cost != 0 || !got[2].NoCost {
			t.Errorf("no-cost run: %+v", got[2])
		}
		if got[3].Usage != nil {
			t.Errorf("run without usage: %+v", got[3])
		}
		r := got[4]
		if !r.EndedAt.IsZero() || r.Usage != nil || r.Provisional != nil || r.Subagents != nil || r.NotStarted || r.WithoutValidResult {
			t.Errorf("running run: %+v", r)
		}
	})

	t.Run("select becomes the query", func(t *testing.T) {
		t.Parallel()
		stub := &agentStub{}
		from, to := start, end
		sel := port.RunSelect{Projects: []ids.ProjectID{"p1", "p2"}, Items: []ids.ItemID{"i1"}, EndedFrom: from, EndedTo: to, Running: true}
		if _, err := newRuns(stub).Runs(ctx, tx, sel); err != nil {
			t.Fatal(err)
		}
		q := stub.query
		if !q.Ended || !q.Running || len(q.Projects) != 2 || q.Projects[1] != "p2" || len(q.Items) != 1 || q.Items[0] != "i1" ||
			!q.EndedFrom.Equal(from) || !q.EndedTo.Equal(to) || len(q.Runs) != 0 || len(q.Sessions) != 0 || len(q.Kinds) != 0 {
			t.Errorf("query = %+v", q)
		}
		if err := q.Validate(); err != nil {
			t.Errorf("query is invalid: %v", err)
		}
		if _, err := newRuns(stub).Runs(ctx, tx, port.RunSelect{}); err != nil {
			t.Fatal(err)
		}
		if q := stub.query; !q.Ended || q.Running || !q.EndedFrom.IsZero() || !q.EndedTo.IsZero() {
			t.Errorf("open select query = %+v", q)
		}
	})

	t.Run("failure", func(t *testing.T) {
		t.Parallel()
		boom := errors.New("disk")
		if _, err := newRuns(&agentStub{err: boom}).Runs(ctx, tx, port.RunSelect{}); !errors.Is(err, boom) {
			t.Errorf("err = %v", err)
		}
	})
}
