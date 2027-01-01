package intake

import (
	"context"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Exports of the control runner and its doubles for the external test
// package.
type (
	ControlCall      = controlCall
	ControlOrigin    = controlOrigin
	ControlReply     = controlReply
	ControlRecord    = controlRecord
	ControlWordsFunc = controlWordsFunc
	ControlSeq       = fakeSeq
	ControlFlow      = fakeFlowControls
	ControlFlowCall  = flowControlsCall
)

var NewControlRunner = newControlRunner

// RunControl calls r's run.
func RunControl(ctx context.Context, r controlRunner, c Caller, call ControlCall) (ControlRecord, error) {
	return r.run(ctx, c, call)
}

// ControlBumps returns how often s was bumped.
func ControlBumps(s *ControlSeq) int { return s.bumpCount() }

// NewControlFlow returns a flow double whose registerProject answers reply
// with project and remote.
func NewControlFlow(reply ControlReply, project ids.ProjectID, remote string) *ControlFlow {
	return &fakeFlowControls{registered: projectRegistration{controlReply: reply, Project: project, Remote: remote}}
}

// ControlFlowCalls returns the calls f received.
func ControlFlowCalls(f *ControlFlow) []ControlFlowCall { return f.flowCalls() }

// RegisterProjectControl builds control_register_project from a guard that
// admits c, the runner r and the flow double f.
func RegisterProjectControl(c Caller, r controlRunner, f *ControlFlow) tool {
	return registerProjectTool(controlDeps{Guard: &fakeGuard{caller: c}, Runner: r, Flow: f})
}
