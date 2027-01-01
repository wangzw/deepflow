package assembly

import (
	"context"
	"fmt"
	"math"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/reconcile"
)

var _ reconcile.ExternalSource = (*externalSource)(nil)

// externalSource is reconcile's ExternalSource over external's observation of
// each confirmed project.
type externalSource struct {
	projects *projectLister
	obs      external.Observations
}

func newExternalSource(l *projectLister, o external.Observations) *externalSource {
	return &externalSource{projects: l, obs: o}
}

// Facts reads in tx the latest observation of each confirmed project and
// whether external holds a change of it after its position in changesAfter.
// A failing query's error is returned unchanged; a position above external's
// change numbers fails the read naming the project.
func (s *externalSource) Facts(ctx context.Context, tx *gorm.DB, changesAfter reconcile.Positions) (reconcile.ExternalFacts, error) {
	projects, err := s.projects.list(ctx, tx)
	if err != nil {
		return reconcile.ExternalFacts{}, err
	}
	facts := reconcile.ExternalFacts{Projects: make([]reconcile.ExternalProjectFact, 0, len(projects))}
	for _, p := range projects {
		f, err := s.project(ctx, tx, p, changesAfter[p])
		if err != nil {
			return reconcile.ExternalFacts{}, err
		}
		facts.Projects = append(facts.Projects, f)
	}
	return facts, nil
}

func (s *externalSource) project(ctx context.Context, tx *gorm.DB, p ids.ProjectID, after uint64) (reconcile.ExternalProjectFact, error) {
	if after > math.MaxInt64 {
		return reconcile.ExternalProjectFact{}, fmt.Errorf("reconcile external adapter: position %d of project %s is above external's change numbers", after, p)
	}
	st, err := s.obs.State(ctx, tx, p)
	if err != nil {
		return reconcile.ExternalProjectFact{}, err
	}
	changes, err := s.obs.Changes(ctx, tx, p, int64(after), 1)
	if err != nil {
		return reconcile.ExternalProjectFact{}, err
	}
	f := observed(p, st)
	f.ChangesPending = len(changes) > 0
	return f, nil
}

// observed counts a project with no round yet as succeeding: it has not failed
// one.
func observed(p ids.ProjectID, st external.State) reconcile.ExternalProjectFact {
	f := reconcile.ExternalProjectFact{Project: p, LastRoundOK: true}
	if !st.LastSuccess.IsZero() {
		last := st.LastSuccess
		f.LastSuccessAt = &last
	}
	r := st.LastRound
	if r.Succeeded || (r.Started.IsZero() && r.Failure == nil) {
		return f
	}
	f.LastRoundOK = false
	f.Failure = reconcile.PlatformUnreadable
	if r.Failure != nil {
		switch r.Failure.Cause {
		case external.CauseTokenInvalid:
			f.Failure = reconcile.PlatformTokenInvalid
		case external.CauseRateLimited:
			f.Failure = reconcile.PlatformRateLimit
		}
	}
	return f
}
