package records_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
)

// TestControlTarget checks that every control kind names the object it acts
// on by that object's identifier text.
func TestControlTarget(t *testing.T) {
	cases := []struct {
		control flow.Control
		want    string
	}{
		{flow.RegisterProject{Directory: "/work/repo"}, "/work/repo"},
		{flow.SubmitRequirement{Project: "project-a", Statement: "s"}, "project-a"},
		{flow.WithdrawRequirement{Requirement: "req-a"}, "req-a"},
		{flow.AnswerPending{Pending: "pending-a", Choice: "yes"}, "pending-a"},
		{flow.GiveGrant{Project: "project-b"}, "project-b"},
		{flow.RevokeGrant{Grant: "grant-a"}, "grant-a"},
		{flow.AddInstruction{Project: "project-c", Words: "w"}, "project-c"},
		{flow.DeleteInstruction{Instruction: "instruction-a"}, "instruction-a"},
		{flow.TellSession{Session: "session-a", Text: "t"}, "session-a"},
		{flow.HoldItem{Item: "item-a"}, "item-a"},
		{flow.ReleaseHold{Item: "item-b"}, "item-b"},
		{flow.PauseProject{Project: "project-d"}, "project-d"},
		{flow.ResumeProject{Project: "project-e"}, "project-e"},
		{flow.HaltUnit{Unit: "unit-a"}, "unit-a"},
		{flow.AlightUnit{Unit: "unit-b"}, "unit-b"},
		{flow.SetPriority{Unit: "unit-c", Priority: flow.PriorityHigh}, "unit-c"},
		{flow.ChangeDependency{Unit: "unit-d"}, "unit-d"},
		{flow.CancelUnit{Unit: "unit-e"}, "unit-e"},
		{flow.ReopenTask{Task: "task-a"}, "task-a"},
		{flow.Retry{Target: flow.RetryTarget{Action: "key-a"}}, "key-a"},
		{flow.Retry{Target: flow.RetryTarget{Session: "session-b"}}, "session-b"},
		{flow.Retry{Target: flow.RetryTarget{Dispatch: "project-f"}}, "project-f"},
		{flow.DiscardSession{Session: "session-c"}, "session-c"},
		{flow.InterruptRun{Run: "run-a"}, "run-a"},
		{flow.TerminateRun{Run: "run-b"}, "run-b"},
		{flow.DiscardConversation{Conversation: "conv-a", Session: "session-d"}, "session-d"},
		{flow.SetPolicy{Project: "project-g"}, "project-g"},
		{flow.CorrectLedger{Event: "event-a"}, "event-a"},
		{flow.CorrectLedger{Decision: "decision-a"}, "decision-a"},
		{flow.DeleteEvent{Event: "event-b"}, "event-b"},
	}
	kinds := map[flow.ControlKind]bool{}
	for _, c := range cases {
		kinds[c.control.Kind()] = true
		if got := records.ControlTarget(c.control); got != c.want {
			t.Errorf("ControlTarget(%#v) = %q, want %q", c.control, got, c.want)
		}
	}
	if len(kinds) != 27 {
		t.Errorf("the cases cover %d control kinds, want all 27", len(kinds))
	}
}
