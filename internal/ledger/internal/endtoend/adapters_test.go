package endtoend

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

const (
	projectP ids.ProjectID = "project-p"
	projectQ ids.ProjectID = "project-q"
)

// projects registers projectP and projectQ in every tenant.
type projects struct{}

var _ model.Projects = projects{}

func (projects) Registered(_ context.Context, _ *gorm.DB, project ids.ProjectID) (bool, error) {
	return project == projectP || project == projectQ, nil
}
