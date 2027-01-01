package executor

import "github.com/wangzw/deepflow/internal/train"

// stepHandlers returns the handlers of the script steps and ref steps by action kind.
func (e *Executor) stepHandlers() map[train.ActionKind]handler {
	return map[train.ActionKind]handler{}
}
