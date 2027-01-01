package stats

import (
	"context"
	"errors"

	"gorm.io/gorm"
)

// ErrNotFound reports that the project, task or unit of the scope does not
// exist. An existing object with no runs gives an all-zero result instead.
var ErrNotFound = errors.New("stats: not found")

// ErrInvalid reports a scope or date range that fails validation. It is
// returned before anything is read; the errors of Scope.Validate and
// DateRange.Validate wrap it.
var ErrInvalid = errors.New("stats: invalid argument")

// Service is the usage read interface (design-stats, "外部接口契约").
//
// ctx carries the tenant; a context without one is an error. tx is the
// caller's transaction and may be nil, in which case the implementation opens
// a read-only one. dates nil means every run of the scope; otherwise only runs
// that ended inside the range count. The call writes nothing and can be
// repeated. Any error other than ErrNotFound and ErrInvalid is a failed read:
// the whole call failed and no partial result is returned.
type Service interface {
	Usage(ctx context.Context, tx *gorm.DB, scope Scope, dates *DateRange) (Result, error)
}
