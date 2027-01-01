package core_test

import (
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	nmProject ids.ProjectID      = "0190a0b2-0000-7000-8000-000000000d01"
	nmSession ids.SessionID      = "0190a0b2-0000-7000-8000-000000000d02"
	nmRun     ids.RunID          = "0190a0b2-0000-7000-8000-000000000d03"
	nmKey     ids.IdempotencyKey = "start-engineer/unit-1/3"
)

// TestNames checks the records each input kind names, and that an input
// naming nothing gives the empty scope.
func TestNames(t *testing.T) {
	at := cdNow
	control := func(c flow.Control) core.Input { return coretest.Control(nmProject, at, "control-1", c) }
	sessionRef := core.ObjectRef{Kind: core.ObjectSession, ID: string(nmSession)}
	unitRef := core.ObjectRef{Kind: core.ObjectUnit, ID: "unit-1"}

	tests := []struct {
		name string
		in   core.Input
		want core.Scope
	}{
		{"tell", control(flow.TellSession{Session: nmSession, Text: "hi"}), core.Scope{Sessions: []ids.SessionID{nmSession}}},
		{"discard session", control(flow.DiscardSession{Session: nmSession}), core.Scope{Sessions: []ids.SessionID{nmSession}}},
		{
			"discard conversation", coretest.Control(nmProject, at, "control-2", flow.DiscardConversation{Conversation: coretest.Conversation, Session: nmSession}),
			core.Scope{Sessions: []ids.SessionID{nmSession}},
		},
		{"retry a session", control(flow.Retry{Target: flow.RetryTarget{Session: nmSession}}), core.Scope{Sessions: []ids.SessionID{nmSession}}},
		{"retry an action", control(flow.Retry{Target: flow.RetryTarget{Action: nmKey}}), core.Scope{Actions: []ids.IdempotencyKey{nmKey}}},
		{"retry a dispatch", control(flow.Retry{Target: flow.RetryTarget{Dispatch: nmProject}}), core.Scope{}},
		{"interrupt", control(flow.InterruptRun{Run: nmRun}), core.Scope{Runs: []ids.RunID{nmRun}}},
		{"terminate", control(flow.TerminateRun{Run: nmRun}), core.Scope{Runs: []ids.RunID{nmRun}}},
		{"other control", control(flow.PauseProject{}), core.Scope{}},
		{
			"situation", coretest.Situation(core.InputSituationNoOutput, nmProject, at, nmRun, nmSession),
			core.Scope{Sessions: []ids.SessionID{nmSession}, Runs: []ids.RunID{nmRun}},
		},
		{
			"assistant run ended", coretest.AssistantRunEnded(at, nmRun, nmSession),
			core.Scope{Sessions: []ids.SessionID{nmSession}, Runs: []ids.RunID{nmRun}},
		},
		{
			"run outcome", coretest.Run(nmProject, at, nmRun, nmSession, "", nil),
			core.Scope{Sessions: []ids.SessionID{nmSession}, Runs: []ids.RunID{nmRun}},
		},
		{
			"result of an action on a unit", coretest.ActionResult(nmProject, at,
				core.ActionRef{Kind: core.ActionStartEngineer, Key: nmKey, Object: unitRef}, core.ActionOutcome{Status: core.StatusDone}),
			core.Scope{Actions: []ids.IdempotencyKey{nmKey}},
		},
		{
			"result of an action on a session", coretest.ActionResult(nmProject, at,
				core.ActionRef{Kind: core.ActionInterruptRun, Key: nmKey, Object: sessionRef}, core.ActionOutcome{Status: core.StatusDone}),
			core.Scope{Sessions: []ids.SessionID{nmSession}, Actions: []ids.IdempotencyKey{nmKey}},
		},
		{"timer", coretest.Timer(core.InputTimerRevisit, nmProject, at, "look", unitRef), core.Scope{}},
		{"ledger change", coretest.Ledger(nmProject, at, port.LedgerChange{Kind: port.LedgerChangeHoldReleased, Number: 1}), core.Scope{}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := core.Names(tc.in)
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("names %+v, want %+v", got, tc.want)
			}
		})
	}
}
