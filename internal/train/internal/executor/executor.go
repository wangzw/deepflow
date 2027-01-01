package executor

import (
	"context"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// Executor records, executes and settles train's action records. It is safe
// for concurrent use.
type Executor struct {
	repo store.Repository
	wake func(ctx context.Context, project ids.ProjectID)
}
