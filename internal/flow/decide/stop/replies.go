package stop

import (
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The reasons a control is not applied, as design-flow says them in the
// rows that refuse it.
const (
	ReasonUnitEnded            = "the unit has ended"
	ReasonRequirementWithdrawn = "the requirement was withdrawn"
	ReasonTaskEnded            = "the task has ended"
)

// applied returns the write of the result of a control that took effect or
// found the item as asked, and nothing for an input that is not a control.
func applied(in core.Input) []core.FlowWrite {
	return reply(in, flow.ControlReply{Outcome: flow.OutcomeApplied})
}

// notApplied returns the write of the result of a control that changes
// nothing for reason, and nothing for an input that is not a control.
func notApplied(in core.Input, reason string) []core.FlowWrite {
	return reply(in, flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: reason})
}

func reply(in core.Input, r flow.ControlReply) []core.FlowWrite {
	c, ok := in.Payload.(core.ControlInput)
	if !ok {
		return nil
	}
	return []core.FlowWrite{core.ControlResultWrite{Control: c.Request.ID, Reply: r}}
}

// byOf returns who registers the ledger writes a rule makes for in: the
// control, the run whose result it is, or the engine.
func byOf(in core.Input, reason string) port.By {
	switch p := in.Payload.(type) {
	case core.ControlInput:
		id := string(p.Request.ID)
		return port.By{
			Registrant: port.Registrant{Kind: port.RegistrantKindControl, Control: id},
			Cause:      port.Cause{Kind: port.CauseKindControl, Control: id},
			Reason:     reason,
		}
	case core.RunInput:
		return port.By{
			Registrant: port.Registrant{Kind: port.RegistrantKindRun, Run: p.Run},
			Cause:      port.Cause{Kind: port.CauseKindRun, Run: p.Run},
			Reason:     reason,
		}
	}
	return port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: reason}
}
