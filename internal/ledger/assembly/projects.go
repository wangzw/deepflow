package assembly

import (
	"context"
	"errors"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// ProjectSource looks a project up in the tenant of ctx; external.Projects
// satisfies it.
type ProjectSource interface {
	Project(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (external.Project, error)
}

type projects struct{ src ProjectSource }

// NewProjects returns the ledger's project port over src. A project is
// registered when src knows it and its registration is confirmed; an unknown
// project and a first registration still pending are not.
func NewProjects(src ProjectSource) model.Projects { return projects{src: src} }

func (p projects) Registered(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (bool, error) {
	got, err := p.src.Project(ctx, tx, project)
	if errors.Is(err, external.ErrProjectNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return !got.Pending, nil
}
