// Package assembly builds the stats module: the adapters that read external,
// ledger, agent and telemetry through the ports of internal/stats/port, and
// the module descriptor that wires them to the service and the query kind.
package assembly

import (
	"context"
	"errors"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/stats/port"
	"github.com/wangzw/deepflow/internal/stats/tally"
)

var _ port.Projects = (*projectsAdapter)(nil)

// projectsAdapter reads confirmed projects from external.
type projectsAdapter struct{ src external.Projects }

func newProjects(src external.Projects) *projectsAdapter { return &projectsAdapter{src: src} }

func (a *projectsAdapter) Project(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (tally.ProjectFact, error) {
	p, err := a.src.Project(ctx, tx, id)
	if errors.Is(err, external.ErrProjectNotFound) {
		return tally.ProjectFact{}, fmt.Errorf("project %s: %w", id, port.ErrNotFound)
	}
	if err != nil {
		return tally.ProjectFact{}, fmt.Errorf("stats: read project %s: %w", id, err)
	}
	if p.Pending {
		return tally.ProjectFact{}, fmt.Errorf("project %s is not confirmed: %w", id, port.ErrNotFound)
	}
	return projectFact(p), nil
}

func (a *projectsAdapter) Projects(ctx context.Context, tx *gorm.DB) ([]tally.ProjectFact, error) {
	ps, err := a.src.ListProjects(ctx, tx)
	if err != nil {
		return nil, fmt.Errorf("stats: list projects: %w", err)
	}
	out := make([]tally.ProjectFact, 0, len(ps))
	for _, p := range ps {
		out = append(out, projectFact(p))
	}
	return out, nil
}

func projectFact(p external.Project) tally.ProjectFact {
	return tally.ProjectFact{ID: p.ID, Name: p.Name}
}
