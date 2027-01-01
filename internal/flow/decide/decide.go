package decide

import (
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/plans"
	"github.com/wangzw/deepflow/internal/flow/decide/projects"
	"github.com/wangzw/deepflow/internal/flow/decide/review"
	"github.com/wangzw/deepflow/internal/flow/decide/sessions"
	"github.com/wangzw/deepflow/internal/flow/decide/stop"
	"github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/decide/unitwork"
)

// Rules returns a new rule set holding the rules of every decision table of
// design-flow, which the processing line runs and the service's assembly
// gives it. Each decision unit exports one function that registers its rules
// and adds it to the list here. An error is what such a function returns,
// wrapping core.ErrDuplicate or core.ErrInvalid when a registry refuses a
// rule.
func Rules() (*core.Rules, error) {
	r := &core.Rules{}
	for _, register := range []func(*core.Rules) error{
		sessions.Register,
		stop.Register,
		review.Register,
		projects.Register,
		plans.Register,
		unitwork.Register,
		task.Register,
	} {
		if err := register(r); err != nil {
			return nil, err
		}
	}
	return r, nil
}
