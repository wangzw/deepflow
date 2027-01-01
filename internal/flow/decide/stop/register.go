package stop

import (
	"fmt"

	"github.com/wangzw/deepflow/internal/flow/core"
)

// Register adds the package's rules to r: the precondition of the advancing
// actions. An error wraps core.ErrDuplicate or core.ErrInvalid.
func Register(r *core.Rules) error {
	if err := r.SetPrecondition(Precondition); err != nil {
		return fmt.Errorf("stop: %w", err)
	}
	return nil
}
