package sessions

import "github.com/wangzw/deepflow/internal/flow/core"

// Register adds the rules of this package to r. An error is what a registry
// returns, wrapping core.ErrDuplicate or core.ErrInvalid.
func Register(r *core.Rules) error {
	if err := registerUnits(r); err != nil {
		return err
	}
	return registerResults(r)
}
