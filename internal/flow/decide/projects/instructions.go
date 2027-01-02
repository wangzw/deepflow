package projects

import (
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

func instructions(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	if req, c, ok := request[flow.AddInstruction](in); ok {
		id := InstructionID(req.ID)
		return decided(nameInstructions,
			core.InstructionWrite{Instruction: id, Words: c.Words, Control: req.ID},
			applied(req, flow.AddInstructionDetail{Instruction: id}))
	}
	req, c, ok := request[flow.DeleteInstruction](in)
	if !ok {
		return unexpected(nameInstructions, in)
	}
	i := slices.IndexFunc(s.ProjectView.Instructions, func(r core.InstructionRecord) bool { return r.ID == c.Instruction })
	switch {
	case i < 0:
		return decided(nameInstructions, notApplied(req, fmt.Sprintf("instruction %s is not an instruction of this project", c.Instruction)))
	case s.ProjectView.Instructions[i].Deleted:
		return decided(nameInstructions, applied(req, nil))
	}
	return decided(nameInstructions, core.InstructionWrite{Instruction: c.Instruction, Deleted: true, Control: req.ID}, applied(req, nil))
}
