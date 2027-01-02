package projects_test

import (
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/projects"
)

// TestInstructions checks that adding an instruction stores the user's words
// the control carries under the control's instruction id and applies with
// that id; that deleting one of the project's marks it deleted; that deleting
// one already deleted applies with no write; and that deleting one the project
// lacks is refused.
func TestInstructions(t *testing.T) {
	s := coretest.NewSnapshot(project, now,
		coretest.WithInstruction(core.InstructionRecord{ID: instructionA}),
		coretest.WithInstruction(core.InstructionRecord{ID: instructionB, Deleted: true}))
	remove := func(i flow.InstructionID) core.Input {
		return control(call, "删掉这条指示", flow.DeleteInstruction{Instruction: i})
	}

	t.Run("add", func(t *testing.T) {
		in := control(call, "以后记住：对照计划时留意接口兼容", flow.AddInstruction{Project: project, Words: "对照计划时留意接口兼容"})
		id := projects.InstructionID(call)
		checkFlow(t, decide(t, s, nameInstructions, in),
			core.InstructionWrite{Instruction: id, Words: "对照计划时留意接口兼容", Control: call},
			result(call, flow.OutcomeApplied, "", flow.AddInstructionDetail{Instruction: id}))
	})
	t.Run("delete", func(t *testing.T) {
		checkFlow(t, decide(t, s, nameInstructions, remove(instructionA)),
			core.InstructionWrite{Instruction: instructionA, Deleted: true, Control: call},
			result(call, flow.OutcomeApplied, "", nil))
	})
	t.Run("already deleted", func(t *testing.T) {
		checkFlow(t, decide(t, s, nameInstructions, remove(instructionB)), result(call, flow.OutcomeApplied, "", nil))
	})
	t.Run("unknown", func(t *testing.T) {
		if reason := refusal(t, decide(t, s, nameInstructions, remove(instructionC)), call); !strings.Contains(reason, string(instructionC)) {
			t.Errorf("reason %q does not name the instruction", reason)
		}
	})
}
