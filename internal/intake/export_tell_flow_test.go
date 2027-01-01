package intake

import (
	"context"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Exports of tellFlowTarget and tellRunWords for the external test package.
type TellFlowTargetRequest = tellFlowRequest

var (
	TellFlowTarget    = tellFlowTarget
	TellRunWords      = tellRunWords
	ErrTellFlowFailed = errTellFlowFailed
)

// TellFlowDouble is tellFakeFlow for the external test package. OnTell, when
// set, runs before a Tell call is answered.
type TellFlowDouble struct {
	tellFakeFlow
	OnTell func(req TellFlowRequest)
}

// Script, MarkUnknown and Fail set what Tell answers.
func (f *TellFlowDouble) Script(key ids.IdempotencyKey, res TellFlowResult) { f.script(key, res) }
func (f *TellFlowDouble) MarkUnknown(s ids.SessionID)                       { f.markUnknown(s) }
func (f *TellFlowDouble) Fail(err error)                                    { f.fail(err) }

// TellCalls returns the Tell calls recorded so far.
func (f *TellFlowDouble) TellCalls() []TellFlowRequest { return f.tellCalls() }

func (f *TellFlowDouble) Tell(ctx context.Context, req TellFlowRequest) (TellFlowResult, error) {
	if f.OnTell != nil {
		f.OnTell(req)
	}
	return f.tellFakeFlow.Tell(ctx, req)
}
