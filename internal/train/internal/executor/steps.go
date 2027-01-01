package executor

import "github.com/wangzw/deepflow/internal/train"

// stepHandlers returns the handlers of the script steps, the ref steps and the two sandbox actions of a yield
// preparation by action kind.
func (e *Executor) stepHandlers() map[train.ActionKind]handler {
	handlers := map[train.ActionKind]handler{
		train.ActionResumeSandbox: e.resumeSandbox, train.ActionCheckCredentials: e.checkCredentials,
	}
	for kind := range stepNames {
		handlers[kind] = e.runStep
	}
	return handlers
}
