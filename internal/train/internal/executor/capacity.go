package executor

import "github.com/wangzw/deepflow/internal/train"

// capacityHandlers returns the handlers of the reading of the check capacity by action kind.
func (e *Executor) capacityHandlers() map[train.ActionKind]handler {
	return map[train.ActionKind]handler{}
}
