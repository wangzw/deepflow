package records

import "github.com/wangzw/deepflow/internal/flow"

// ControlTarget returns the identifier text of the object c acts on: the
// directory of a registration, the project, requirement, pending item, grant,
// instruction, session, item, unit, task, run, action, event or decision the
// payload names. A retry names the action, the session or the project whose
// dispatch stopped, and the discard of a conversation the session it ends.
func ControlTarget(c flow.Control) string {
	switch c := c.(type) {
	case flow.RegisterProject:
		return c.Directory
	case flow.SubmitRequirement:
		return string(c.Project)
	case flow.WithdrawRequirement:
		return string(c.Requirement)
	case flow.AnswerPending:
		return string(c.Pending)
	case flow.GiveGrant:
		return string(c.Project)
	case flow.RevokeGrant:
		return string(c.Grant)
	case flow.AddInstruction:
		return string(c.Project)
	case flow.DeleteInstruction:
		return string(c.Instruction)
	case flow.TellSession:
		return string(c.Session)
	case flow.HoldItem:
		return string(c.Item)
	case flow.ReleaseHold:
		return string(c.Item)
	case flow.PauseProject:
		return string(c.Project)
	case flow.ResumeProject:
		return string(c.Project)
	case flow.HaltUnit:
		return string(c.Unit)
	case flow.AlightUnit:
		return string(c.Unit)
	case flow.SetPriority:
		return string(c.Unit)
	case flow.ChangeDependency:
		return string(c.Unit)
	case flow.CancelUnit:
		return string(c.Unit)
	case flow.ReopenTask:
		return string(c.Task)
	case flow.Retry:
		return retryTarget(c.Target)
	case flow.DiscardSession:
		return string(c.Session)
	case flow.InterruptRun:
		return string(c.Run)
	case flow.TerminateRun:
		return string(c.Run)
	case flow.DiscardConversation:
		return string(c.Session)
	case flow.SetPolicy:
		return string(c.Project)
	case flow.CorrectLedger:
		if c.Event != "" {
			return string(c.Event)
		}
		return string(c.Decision)
	case flow.DeleteEvent:
		return string(c.Event)
	}
	return ""
}

func retryTarget(t flow.RetryTarget) string {
	switch {
	case t.Action != "":
		return string(t.Action)
	case t.Session != "":
		return string(t.Session)
	}
	return string(t.Dispatch)
}
