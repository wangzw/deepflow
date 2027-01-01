package query

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// Params returns the project's train params as train.Reader.Params does.
func (q *Queries) Params(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (train.Params, error) {
	p, err := q.store.Project(ctx, tx, project)
	if err != nil {
		return train.Params{}, err
	}
	return p.Params, nil
}
