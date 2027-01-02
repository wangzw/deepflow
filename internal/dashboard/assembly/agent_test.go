package assembly

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/stats/statstest"
)

type agentDouble struct {
	agent.RecordReads
	sessions  []agent.SessionRecord
	runs      []agent.RunRecord
	questions []agent.UnansweredQuestion

	sessionsErr, runsErr, questionsErr error

	runQueries      []agent.RunQuery
	sessionQueries  []agent.SessionQuery
	questionQueries [][]ids.ItemID
	txs             []*gorm.DB
}

func (d *agentDouble) Sessions(_ context.Context, tx *gorm.DB, q agent.SessionQuery) ([]agent.SessionRecord, error) {
	d.sessionQueries = append(d.sessionQueries, q)
	d.txs = append(d.txs, tx)
	if d.sessionsErr != nil {
		return nil, d.sessionsErr
	}
	var out []agent.SessionRecord
	for _, s := range d.sessions {
		if q.Matches(s) {
			out = append(out, s)
		}
	}
	return out, nil
}

func (d *agentDouble) Runs(_ context.Context, tx *gorm.DB, q agent.RunQuery) ([]agent.RunRecord, error) {
	d.runQueries = append(d.runQueries, q)
	d.txs = append(d.txs, tx)
	if d.runsErr != nil {
		return nil, d.runsErr
	}
	var out []agent.RunRecord
	for _, r := range d.runs {
		if q.Matches(r) {
			out = append(out, r)
		}
	}
	return out, nil
}

func (d *agentDouble) UnansweredQuestions(_ context.Context, tx *gorm.DB, items []ids.ItemID) ([]agent.UnansweredQuestion, error) {
	d.questionQueries = append(d.questionQueries, items)
	d.txs = append(d.txs, tx)
	if d.questionsErr != nil {
		return nil, d.questionsErr
	}
	if len(items) == 0 {
		return nil, agent.ErrInvalidRequest
	}
	var out []agent.UnansweredQuestion
	for _, q := range d.questions {
		for _, it := range items {
			if q.Item == it {
				out = append(out, q)
			}
		}
	}
	return out, nil
}

type lookupDouble struct {
	labels []dashboard.ItemLabel
	err    error
	asked  [][]ids.ItemID
}

func (l *lookupDouble) Items(_ context.Context, _ *gorm.DB, items []ids.ItemID) ([]dashboard.ItemLabel, error) {
	l.asked = append(l.asked, items)
	if l.err != nil {
		return nil, l.err
	}
	var out []dashboard.ItemLabel
	for _, lab := range l.labels {
		for _, it := range items {
			if lab.ID == it {
				out = append(out, lab)
				break
			}
		}
	}
	return out, nil
}

func TestAgentSessionLabels(t *testing.T) {
	ctx := ledgerCtx(t)
	tx := &gorm.DB{}
	low := &agentDouble{sessions: []agent.SessionRecord{
		{ID: "s-eng", Kind: agent.KindEngineer, Owner: agent.Owner{Project: "pr-1", Item: "unit-1"}},
		{ID: "s-arch", Kind: agent.KindArchitect, Owner: agent.Owner{Project: "pr-1", Item: "task-1"}},
		{ID: "s-asst", Kind: agent.KindAssistant},
		{ID: "s-new", Kind: agent.SessionKind("planner"), Owner: agent.Owner{Project: "pr-1", Item: "wi-1"}},
	}}
	unit := dashboard.ItemLabel{ID: "unit-1", Kind: dashboard.ItemUnit, Project: "pr-1", Title: "Add the reader"}
	task := dashboard.ItemLabel{ID: "task-1", Kind: dashboard.ItemTask, Project: "pr-1", Title: "The task"}
	items := &lookupDouble{labels: []dashboard.ItemLabel{unit, task}}

	got, err := newSessionLabels(low, items).Labels(ctx, tx, []ids.SessionID{"s-eng", "s-arch", "s-asst", "s-new", "s-gone"})
	if err != nil {
		t.Fatalf("Labels: %v", err)
	}
	want := map[ids.SessionID]dashboard.SessionLabel{
		"s-eng":  {ID: "s-eng", Kind: dashboard.SessionEngineer, Item: &unit},
		"s-arch": {ID: "s-arch", Kind: dashboard.SessionArchitect, Item: &task},
		"s-asst": {ID: "s-asst", Kind: dashboard.SessionAssistant},
		"s-new":  {ID: "s-new", Kind: dashboard.SessionOther},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Labels = %+v, want %+v", got, want)
	}
	if _, ok := got["s-gone"]; ok {
		t.Errorf("an unknown session is in the result")
	}
	if len(low.txs) == 0 || low.txs[0] != tx {
		t.Errorf("the transaction was not passed unchanged")
	}

	empty, err := newSessionLabels(low, items).Labels(ctx, tx, nil)
	if err != nil || len(empty) != 0 || len(low.sessionQueries) != 1 {
		t.Errorf("no sessions: got %v, %v after %d queries", empty, err, len(low.sessionQueries))
	}
}

func TestAgentSessionLabelsFailures(t *testing.T) {
	ctx := ledgerCtx(t)
	record := []agent.SessionRecord{{ID: "s-1", Kind: agent.KindEngineer, Owner: agent.Owner{Item: "unit-1"}}}
	low := &agentDouble{sessions: record, sessionsErr: errors.New(rawLedgerFailure)}
	_, err := newSessionLabels(low, &lookupDouble{}).Labels(ctx, nil, []ids.SessionID{"s-1"})
	wantFailure(t, err, "dashboard: agent: read sessions")

	cause := fmt.Errorf("lower: %w", tenant.ErrNoTenantInContext)
	_, err = newSessionLabels(&agentDouble{sessions: record}, &lookupDouble{err: cause}).Labels(ctx, nil, []ids.SessionID{"s-1"})
	if !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("Labels error %v does not reach the item lookup's cause", err)
	}
}

func TestAgentRunSessions(t *testing.T) {
	ctx := ledgerCtx(t)
	tx := &gorm.DB{}
	low := &agentDouble{runs: []agent.RunRecord{
		{ID: "run-1", Session: "s-1"},
		{ID: "run-2", Session: "s-2", Outcome: &agent.Outcome{}, EndedAt: time.Unix(10, 0)},
	}}
	port := newRunSessions(low)
	got, err := port.RunSessions(ctx, tx, []ids.RunID{"run-1", "run-2", "run-gone"})
	if err != nil {
		t.Fatalf("RunSessions: %v", err)
	}
	want := map[ids.RunID]ids.SessionID{"run-1": "s-1", "run-2": "s-2"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("RunSessions = %v, want %v", got, want)
	}
	if len(low.runQueries) == 0 || !low.runQueries[0].Running || !low.runQueries[0].Ended {
		t.Errorf("queries %+v do not ask for running and ended runs", low.runQueries)
	}
	if len(low.txs) == 0 || low.txs[0] != tx {
		t.Errorf("the transaction was not passed unchanged")
	}

	empty, err := port.RunSessions(ctx, tx, nil)
	if err != nil || len(empty) != 0 || len(low.runQueries) != 1 {
		t.Errorf("no runs: got %v, %v after %d queries", empty, err, len(low.runQueries))
	}

	low.runsErr = errors.New(rawLedgerFailure)
	_, err = port.RunSessions(ctx, tx, []ids.RunID{"run-1"})
	wantFailure(t, err, "dashboard: agent: read runs")
}

func TestAgentSessionKindsMapped(t *testing.T) {
	for _, k := range agent.SessionKinds() {
		if got := sessionKindOf(k); got == dashboard.SessionOther {
			t.Errorf("agent kind %q maps to the escape value", k)
		}
	}
	if got := sessionKindOf("planner"); got != dashboard.SessionOther {
		t.Errorf("an unknown kind maps to %q", got)
	}
}

func unitLine(id ids.ItemID, runs, input int64) stats.UnitLine {
	return stats.UnitLine{ID: id, Total: stats.Usage{Runs: runs, Tokens: stats.TokenCounts{Input: input, Output: 2 * input}}}
}

func projectResult(units ...stats.UnitLine) stats.Result {
	return stats.Result{Project: &stats.ProjectDetail{Tasks: []stats.TaskDetail{{ID: "task-1", Units: units}}}}
}

func TestAgentUnitActivity(t *testing.T) {
	ctx := ledgerCtx(t)
	tx := &gorm.DB{}
	asked := time.Unix(1000, 0).UTC()
	low := &agentDouble{
		runs: []agent.RunRecord{
			{ID: "run-1", Session: "s-1", Owner: agent.Owner{Project: "pr-1", Item: "unit-1"}},
			{ID: "run-2", Session: "s-2", Owner: agent.Owner{Project: "pr-1", Item: "unit-2"}, Outcome: &agent.Outcome{}},
			{ID: "run-3", Session: "s-9", Owner: agent.Owner{Project: "pr-2", Item: "unit-9"}},
		},
		sessions: []agent.SessionRecord{
			{ID: "s-1", Kind: agent.KindEngineer, State: agent.SessionRunning, Owner: agent.Owner{Project: "pr-1", Item: "unit-1"}},
			{ID: "s-3", Kind: agent.KindEngineer, State: agent.SessionIdle, Owner: agent.Owner{Project: "pr-1", Item: "unit-3"}},
			{ID: "s-4", Kind: agent.KindEngineer, State: agent.SessionEnded, Owner: agent.Owner{Project: "pr-1", Item: "unit-4"}},
		},
		questions: []agent.UnansweredQuestion{
			{ID: "q-1", Session: "s-3", Item: "unit-3", AskedAt: asked},
			{ID: "q-2", Session: "s-4", Item: "unit-4", AskedAt: asked},
		},
	}
	st := &statstest.Fake{}
	st.Set(stats.ProjectScope("pr-1"), nil, projectResult(unitLine("unit-1", 0, 5), unitLine("unit-2", 2, 100)))
	port := newUnitsAgent(low, st, &listingProjects{})

	got, err := port.Activity(ctx, tx, "pr-1")
	if err != nil {
		t.Fatalf("Activity: %v", err)
	}
	want := []dashboard.UnitActivity{
		{Unit: "unit-1", Running: true},
		{Unit: "unit-2", Tokens: &dashboard.TokenCounts{Input: 100, Output: 200}},
		{Unit: "unit-3", Questions: []dashboard.UnitQuestionFact{{AskedAt: asked, By: &dashboard.WorkSessionRef{ID: "s-3"}}}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Activity = %+v, want %+v", got, want)
	}
	if !reflect.DeepEqual(low.questionQueries, [][]ids.ItemID{{"unit-1", "unit-3"}}) {
		t.Errorf("questions were asked for %v", low.questionQueries)
	}
	for i, seen := range low.txs {
		if seen != tx {
			t.Errorf("call %d did not get the caller's transaction", i)
		}
	}
	if calls := st.Calls(); len(calls) != 1 || calls[0].Dates != nil || calls[0].Tx != tx {
		t.Errorf("stats calls = %+v, want one project call without dates in tx", calls)
	}
}

func TestAgentUnitActivityNoUnits(t *testing.T) {
	ctx := ledgerCtx(t)
	low := &agentDouble{}
	st := &statstest.Fake{}
	st.Set(stats.ProjectScope("pr-1"), nil, projectResult())

	got, err := newUnitsAgent(low, st, &listingProjects{}).Activity(ctx, nil, "pr-1")
	if err != nil || len(got) != 0 {
		t.Errorf("Activity = %+v, %v, want none", got, err)
	}
	if len(low.questionQueries) != 0 {
		t.Errorf("questions were asked for no item: %v", low.questionQueries)
	}

	unknown := &statstest.Fake{}
	got, err = newUnitsAgent(low, unknown, &listingProjects{}).Activity(ctx, nil, "pr-1")
	if err != nil || len(got) != 0 {
		t.Errorf("a project stats does not know: %+v, %v", got, err)
	}
}

func TestAgentUnitActivityFansOutToProjects(t *testing.T) {
	ctx := ledgerCtx(t)
	tx := &gorm.DB{}
	low := &agentDouble{runs: []agent.RunRecord{
		{ID: "run-1", Session: "s-1", Owner: agent.Owner{Project: "pr-1", Item: "unit-1"}},
		{ID: "run-2", Session: "s-2", Owner: agent.Owner{Project: "pr-2", Item: "unit-2"}},
	}}
	st := &statstest.Fake{}
	st.Set(stats.ProjectScope("pr-1"), nil, projectResult(unitLine("unit-1", 1, 1)))
	st.Set(stats.ProjectScope("pr-2"), nil, projectResult(unitLine("unit-2", 1, 2)))
	projects := &listingProjects{list: []external.Project{{ID: "pr-2", Name: "beta"}, {ID: "pr-1", Name: "alpha"}}}

	got, err := newUnitsAgent(low, st, projects).Activity(ctx, tx, "")
	if err != nil {
		t.Fatalf("Activity: %v", err)
	}
	want := []dashboard.UnitActivity{
		{Unit: "unit-1", Running: true, Tokens: &dashboard.TokenCounts{Input: 1, Output: 2}},
		{Unit: "unit-2", Running: true, Tokens: &dashboard.TokenCounts{Input: 2, Output: 4}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Activity = %+v, want %+v", got, want)
	}
	if !projects.sawTx || projects.tx != tx {
		t.Errorf("projects were not listed in the caller's transaction")
	}
	if calls := st.Calls(); len(calls) != 2 {
		t.Errorf("stats was called %d times, want once per project", len(calls))
	}
}

func TestAgentUnitActivityFailures(t *testing.T) {
	ctx := ledgerCtx(t)
	raw := errors.New(rawLedgerFailure)
	okStats := func() *statstest.Fake {
		st := &statstest.Fake{}
		st.Set(stats.ProjectScope("pr-1"), nil, projectResult())
		return st
	}
	live := []agent.SessionRecord{{ID: "s-1", State: agent.SessionIdle, Owner: agent.Owner{Project: "pr-1", Item: "unit-1"}}}
	for _, tc := range []struct {
		name     string
		low      *agentDouble
		st       *statstest.Fake
		projects *listingProjects
		project  ids.ProjectID
		text     string
	}{
		{"runs", &agentDouble{runsErr: raw}, okStats(), &listingProjects{}, "pr-1", "dashboard: agent: read runs"},
		{"stats", &agentDouble{}, func() *statstest.Fake { s := okStats(); s.Fail(raw); return s }(), &listingProjects{}, "pr-1", "dashboard: stats: read usage"},
		{"sessions", &agentDouble{sessionsErr: raw}, okStats(), &listingProjects{}, "pr-1", "dashboard: agent: read sessions"},
		{"questions", &agentDouble{sessions: live, questionsErr: raw}, okStats(), &listingProjects{}, "pr-1", "dashboard: agent: read questions"},
		{"projects", &agentDouble{}, okStats(), &listingProjects{err: raw}, "", "dashboard: external: list projects"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := newUnitsAgent(tc.low, tc.st, tc.projects).Activity(ctx, nil, tc.project)
			wantFailure(t, err, tc.text)
			if !errors.Is(err, raw) {
				t.Errorf("%q does not reach its cause", err)
			}
		})
	}
}
