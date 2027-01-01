package assembly

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// agentPageSize is the number of agent changes read per page.
const agentPageSize = 500

var _ reconcile.AgentSource = (*agentSource)(nil)

// agentSource is reconcile's AgentSource over agent's record reads.
type agentSource struct {
	projects *projectLister
	agent    agent.RecordReads
	pageSize int
}

func newAgentSource(l *projectLister, r agent.RecordReads) *agentSource {
	return &agentSource{projects: l, agent: r, pageSize: agentPageSize}
}

func agentRefused(format string, args ...any) error {
	return fmt.Errorf("reconcile agent adapter: "+format, args...)
}

// Facts reads in tx the sessions that have not ended, the ended sessions
// whose sandbox is one of sandboxes, and the runs in progress. A failing
// query's error is returned unchanged; a record that cannot be converted
// fails the read with an error naming it.
func (s *agentSource) Facts(ctx context.Context, tx *gorm.DB, sandboxes []ids.SandboxID) (reconcile.AgentFacts, error) {
	sessions, err := s.sessions(ctx, tx, sandboxes)
	if err != nil {
		return reconcile.AgentFacts{}, err
	}
	runs, err := s.agent.Runs(ctx, tx, agent.RunQuery{Running: true})
	if err != nil {
		return reconcile.AgentFacts{}, err
	}
	var f reconcile.AgentFacts
	if f.Sessions, err = convertAll(sessions, sessionFact); err != nil {
		return reconcile.AgentFacts{}, err
	}
	if f.Runs, err = convertAll(runs, runFact); err != nil {
		return reconcile.AgentFacts{}, err
	}
	return f, nil
}

func (s *agentSource) sessions(ctx context.Context, tx *gorm.DB, sandboxes []ids.SandboxID) ([]agent.SessionRecord, error) {
	open, err := s.agent.Sessions(ctx, tx, agent.SessionQuery{States: []agent.SessionState{agent.SessionIdle, agent.SessionRunning}})
	// An empty Sandboxes list would not restrict the query.
	if err != nil || len(sandboxes) == 0 {
		return open, err
	}
	ended, err := s.agent.Sessions(ctx, tx, agent.SessionQuery{States: []agent.SessionState{agent.SessionEnded}, Sandboxes: sandboxes})
	if err != nil {
		return nil, err
	}
	return append(open, ended...), nil
}

func sessionFact(r agent.SessionRecord) (reconcile.SessionFact, error) {
	owner, ok := ownerObject(r.Kind, r.Owner)
	if !ok {
		return reconcile.SessionFact{}, agentRefused("session %s: unknown kind %q", r.ID, r.Kind)
	}
	f := reconcile.SessionFact{
		Object: reconcile.Object{Project: r.Owner.Project, Kind: reconcile.ObjectSession, ID: string(r.ID)},
		Kind:   string(r.Kind), Owner: owner, State: string(r.State), Sandbox: r.SandboxID,
	}
	// A session resumed after it ended may still hold its old end.
	if r.State == agent.SessionEnded {
		f.EndedAt = instant(r.EndedAt)
	}
	return f, nil
}

func ownerObject(k agent.SessionKind, o agent.Owner) (reconcile.Object, bool) {
	switch k {
	case agent.KindArchitect, agent.KindEngineer, agent.KindReviewer:
		return itemObject(o.Project, o.Item), true
	case agent.KindTriager:
		return reconcile.Object{Project: o.Project, Kind: reconcile.ObjectReport, ID: string(o.Report)}, true
	case agent.KindDispatcher:
		return reconcile.Object{Project: o.Project, Kind: reconcile.ObjectProject}, true
	case agent.KindAssistant:
		if o.Project == "" {
			return reconcile.Object{Kind: reconcile.ObjectService}, true
		}
		return reconcile.Object{Project: o.Project, Kind: reconcile.ObjectProject}, true
	}
	return reconcile.Object{}, false
}

func runFact(r agent.RunRecord) (reconcile.RunFact, error) {
	if r.StartedAt.IsZero() {
		return reconcile.RunFact{}, agentRefused("run %s: no time it started", r.ID)
	}
	return reconcile.RunFact{
		ID: r.ID, Project: r.Owner.Project, Session: r.Session, StartedAt: r.StartedAt,
		LastOutputAt: instant(r.LastOutputAt), StopSentAt: instant(r.StopRequestedAt),
	}, nil
}

func instant(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

// Unprocessed reads in tx, for each confirmed project, agent's changes of the
// project's stream after its position, and lists, each once, the owner item
// of each change's session; for a question answered, the owner item of the
// session that asked. A session owned by no item lists nothing. A failing
// query's error is returned unchanged; a page that does not advance fails the
// read naming the project.
func (s *agentSource) Unprocessed(ctx context.Context, tx *gorm.DB, positions reconcile.Positions) ([]reconcile.Object, error) {
	projects, err := s.projects.list(ctx, tx)
	if err != nil {
		return nil, err
	}
	r := changeReader{agentSource: s, owners: map[ids.SessionID]*reconcile.Object{}, seen: map[reconcile.Object]bool{}}
	for _, p := range projects {
		if err := r.project(ctx, tx, p, positions[p]); err != nil {
			return nil, err
		}
	}
	return r.out, nil
}

type changeReader struct {
	*agentSource
	// owners holds nil for a session owned by no item.
	owners map[ids.SessionID]*reconcile.Object
	seen   map[reconcile.Object]bool
	out    []reconcile.Object
}

func (r *changeReader) project(ctx context.Context, tx *gorm.DB, p ids.ProjectID, after uint64) error {
	stream := agent.ProjectStream(p)
	for {
		page, err := r.agent.RunChanges(ctx, tx, stream, after, r.pageSize)
		if err != nil {
			return err
		}
		for _, c := range page {
			if err := r.change(ctx, tx, c); err != nil {
				return err
			}
		}
		if len(page) < r.pageSize {
			return nil
		}
		if last := page[len(page)-1].Seq; last > after {
			after = last
			continue
		}
		return agentRefused("a page of the changes of project %s did not advance", p)
	}
}

func (r *changeReader) change(ctx context.Context, tx *gorm.DB, c agent.RunChange) error {
	session := c.Session
	if c.Kind == agent.ChangeQuestionAnswered {
		q, err := r.agent.Question(ctx, tx, c.Question)
		if err != nil {
			return err
		}
		session = q.Session
	}
	owner, ok := r.owners[session]
	if !ok {
		rec, err := r.agent.Session(ctx, tx, session)
		if err != nil {
			return err
		}
		if rec.Owner.Item != "" {
			item := itemObject(rec.Owner.Project, rec.Owner.Item)
			owner = &item
		}
		r.owners[session] = owner
	}
	if owner != nil && !r.seen[*owner] {
		r.seen[*owner] = true
		r.out = append(r.out, *owner)
	}
	return nil
}
