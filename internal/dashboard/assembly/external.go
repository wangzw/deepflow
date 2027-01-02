package assembly

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/external"
)

type projects struct{ external external.Projects }

func newProjects(p external.Projects) dashboard.ProjectsPort { return projects{external: p} }

// Projects keeps the identifier and the name of each project: the root and
// the memory directory are paths on the host.
func (a projects) Projects(ctx context.Context, tx *gorm.DB) ([]dashboard.Project, error) {
	list, err := a.external.ListProjects(ctx, tx)
	if err != nil {
		return nil, failure("external", "list projects", err)
	}
	out := make([]dashboard.Project, 0, len(list))
	for _, p := range list {
		out = append(out, dashboard.Project{ID: p.ID, Name: p.Name})
	}
	return out, nil
}
