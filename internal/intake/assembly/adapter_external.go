package assembly

import (
	"context"
	"errors"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/intake"
)

type registeredProjects struct{ projects external.Projects }

func newRegisteredProjects(p external.Projects) intake.RegisteredProjects {
	return registeredProjects{projects: p}
}

func (a registeredProjects) ProjectRegistered(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (bool, error) {
	p, err := a.projects.Project(ctx, tx, project)
	switch {
	case errors.Is(err, external.ErrProjectNotFound):
		return false, nil
	case err != nil:
		return false, failure("external", "read project", err)
	}
	return !p.Pending, nil
}
