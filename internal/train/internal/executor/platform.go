package executor

import "github.com/wangzw/deepflow/internal/train"

// platformHandlers returns the handlers of the actions on the code hosting platform by action kind.
func (e *Executor) platformHandlers() map[train.ActionKind]handler {
	return map[train.ActionKind]handler{}
}
