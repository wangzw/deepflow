package decide

import "github.com/wangzw/deepflow/internal/flow/core"

// Rules returns a new rule set holding the rules of every decision table of
// design-flow, which the processing line runs and the service's assembly
// gives it. Each decision unit exports one function that registers its rules
// and adds one call to it here. An error is what such a function returns,
// wrapping core.ErrDuplicate or core.ErrInvalid when a registry refuses a
// rule.
func Rules() (*core.Rules, error) {
	return &core.Rules{}, nil
}
