package assembly

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/stats"
)

var sessionKinds = map[agent.SessionKind]dashboard.SessionKind{
	agent.KindArchitect:  dashboard.SessionArchitect,
	agent.KindEngineer:   dashboard.SessionEngineer,
	agent.KindReviewer:   dashboard.SessionReviewer,
	agent.KindTriager:    dashboard.SessionTriager,
	agent.KindDispatcher: dashboard.SessionDispatcher,
	agent.KindAssistant:  dashboard.SessionAssistant,
}

func sessionKindOf(k agent.SessionKind) dashboard.SessionKind {
	if kind, ok := sessionKinds[k]; ok {
		return kind
	}
	return dashboard.SessionOther
}

type sessionLabels struct {
	reads agent.RecordReads
	items dashboard.ItemLookup
}

func newSessionLabels(r agent.RecordReads, items dashboard.ItemLookup) dashboard.SessionLabels {
	return sessionLabels{reads: r, items: items}
}

// Labels labels the sessions among list that agent knows. The item a session
// belongs to is labelled through the item lookup and is nil for one the lookup
// leaves out.
func (a sessionLabels) Labels(ctx context.Context, tx *gorm.DB, list []ids.SessionID) (map[ids.SessionID]dashboard.SessionLabel, error) {
	out := make(map[ids.SessionID]dashboard.SessionLabel, len(list))
	if len(list) == 0 {
		return out, nil
	}
	records, err := a.reads.Sessions(ctx, tx, agent.SessionQuery{Sessions: list})
	if err != nil {
		return nil, failure("agent", "read sessions", err)
	}
	var owners []ids.ItemID
	for _, s := range records {
		if s.Owner.Item != "" {
			owners = append(owners, s.Owner.Item)
		}
	}
	labels := make(map[ids.ItemID]dashboard.ItemLabel, len(owners))
	if len(owners) > 0 {
		found, err := a.items.Items(ctx, tx, owners)
		if err != nil {
			return nil, err
		}
		for _, l := range found {
			labels[l.ID] = l
		}
	}
	for _, s := range records {
		label := dashboard.SessionLabel{ID: s.ID, Kind: sessionKindOf(s.Kind)}
		if item, ok := labels[s.Owner.Item]; ok {
			label.Item = &item
		}
		out[s.ID] = label
	}
	return out, nil
}

type runSessions struct{ reads agent.RecordReads }

func newRunSessions(r agent.RecordReads) dashboard.RunSessions { return runSessions{reads: r} }

// RunSessions returns the session of each run among list, running or ended.
func (a runSessions) RunSessions(ctx context.Context, tx *gorm.DB, list []ids.RunID) (map[ids.RunID]ids.SessionID, error) {
	out := make(map[ids.RunID]ids.SessionID, len(list))
	if len(list) == 0 {
		return out, nil
	}
	runs, err := a.reads.Runs(ctx, tx, agent.RunQuery{Runs: list, Running: true, Ended: true})
	if err != nil {
		return nil, failure("agent", "read runs", err)
	}
	for _, r := range runs {
		out[r.ID] = r.Session
	}
	return out, nil
}

type unitsAgent struct {
	reads    agent.RecordReads
	stats    stats.Service
	projects dashboard.ProjectsPort
}

func newUnitsAgent(r agent.RecordReads, s stats.Service, p external.Projects) dashboard.UnitsAgent {
	return unitsAgent{reads: r, stats: s, projects: newProjects(p)}
}

// Activity returns, for each unit of project that has any, whether a session
// of it runs, the tokens of its runs that have a total and its unanswered
// questions. Without a project it asks once per project, as stats answers one
// project a call.
func (a unitsAgent) Activity(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]dashboard.UnitActivity, error) {
	list := []ids.ProjectID{project}
	if project == "" {
		all, err := a.projects.Projects(ctx, tx)
		if err != nil {
			return nil, err
		}
		list = list[:0]
		for _, p := range all {
			list = append(list, p.ID)
		}
	}
	acts := make(map[ids.ItemID]*dashboard.UnitActivity)
	for _, p := range list {
		if err := a.collect(ctx, tx, p, acts); err != nil {
			return nil, err
		}
	}
	out := make([]dashboard.UnitActivity, 0, len(acts))
	for _, act := range acts {
		out = append(out, *act)
	}
	slices.SortFunc(out, func(x, y dashboard.UnitActivity) int { return cmp.Compare(x.Unit, y.Unit) })
	return out, nil
}

func (a unitsAgent) collect(ctx context.Context, tx *gorm.DB, project ids.ProjectID, acts map[ids.ItemID]*dashboard.UnitActivity) error {
	of := func(unit ids.ItemID) *dashboard.UnitActivity {
		if acts[unit] == nil {
			acts[unit] = &dashboard.UnitActivity{Unit: unit}
		}
		return acts[unit]
	}
	running, err := a.reads.Runs(ctx, tx, agent.RunQuery{Projects: []ids.ProjectID{project}, Running: true})
	if err != nil {
		return failure("agent", "read runs", err)
	}
	for _, r := range running {
		if r.Owner.Item != "" {
			of(r.Owner.Item).Running = true
		}
	}
	res, err := a.stats.Usage(ctx, tx, stats.ProjectScope(project), nil)
	if err != nil && !errors.Is(err, stats.ErrNotFound) {
		return failure("stats", "read usage", err)
	}
	if res.Project != nil {
		for _, t := range res.Project.Tasks {
			for _, u := range t.Units {
				if u.Total.Runs > 0 {
					tokens := tokensOf(u.Total.Tokens)
					of(u.ID).Tokens = &tokens
				}
			}
		}
	}
	live, err := a.reads.Sessions(ctx, tx, agent.SessionQuery{
		Projects: []ids.ProjectID{project},
		States:   []agent.SessionState{agent.SessionIdle, agent.SessionRunning},
	})
	if err != nil {
		return failure("agent", "read sessions", err)
	}
	var asked []ids.ItemID
	for _, s := range live {
		if s.Owner.Item != "" {
			asked = append(asked, s.Owner.Item)
		}
	}
	slices.Sort(asked)
	asked = slices.Compact(asked)
	if len(asked) == 0 {
		return nil
	}
	questions, err := a.reads.UnansweredQuestions(ctx, tx, asked)
	if err != nil {
		return failure("agent", "read questions", err)
	}
	for _, q := range questions {
		act := of(q.Item)
		act.Questions = append(act.Questions, dashboard.UnitQuestionFact{AskedAt: q.AskedAt, By: &dashboard.WorkSessionRef{ID: q.Session}})
	}
	return nil
}
