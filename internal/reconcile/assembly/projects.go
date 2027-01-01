package assembly

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
)

// projectLister lists the tenant's confirmed projects for the adapters that
// read a lower module one project at a time.
type projectLister struct {
	projects external.Projects
}

func newProjectLister(p external.Projects) *projectLister {
	return &projectLister{projects: p}
}

// list returns the ids of the confirmed projects in tx, in the order external
// lists them, or external's error unchanged.
func (l *projectLister) list(ctx context.Context, tx *gorm.DB) ([]ids.ProjectID, error) {
	projects, err := l.projects.ListProjects(ctx, tx)
	if err != nil {
		return nil, err
	}
	out := make([]ids.ProjectID, 0, len(projects))
	for _, p := range projects {
		out = append(out, p.ID)
	}
	return out, nil
}
