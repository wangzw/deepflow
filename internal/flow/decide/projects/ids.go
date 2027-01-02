package projects

import (
	"github.com/google/uuid"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
)

// The namespaces of the name-based ids; changing one changes every id handed
// out before.
var (
	grantSpace       = uuid.MustParse("5b0c2f8e-6d1a-4c3e-9f57-1d2a8e4b7c60")
	instructionSpace = uuid.MustParse("a3e9d4b2-7f16-4b8a-8c05-6e1f9d2b3a47")
)

// GrantID returns the identifier of the grant the control control stores:
// canonical UUID text derived from control alone, the same every time.
func GrantID(control ids.IdempotencyKey) flow.GrantID {
	return flow.GrantID(uuid.NewSHA1(grantSpace, []byte(control)).String())
}

// InstructionID returns the identifier of the instruction the control
// control adds: canonical UUID text derived from control alone, the same
// every time and never a GrantID.
func InstructionID(control ids.IdempotencyKey) flow.InstructionID {
	return flow.InstructionID(uuid.NewSHA1(instructionSpace, []byte(control)).String())
}
