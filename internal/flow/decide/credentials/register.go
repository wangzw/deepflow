package credentials

import (
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// The names of the inputs this package registers, as design-flow "输入的清单"
// writes them and the router routes them, and the row of the unit table.
const (
	nameNotStarted core.TableInput = "凭证取不到而没有启动"
	nameRestart    core.TableInput = "服务重启后重发启动之前取不到凭证，按凭证取不到而没有启动处理"
	nameReread     core.TableInput = "用户答复凭证已经放好之后再读一次凭证目录"

	rowUnit = "design-flow#各状态通用的规定|凭证取不到而没有启动"
)

func rowOf(name core.TableInput) string { return "design-flow#输入的清单|" + string(name) }

// startedStates are the states of a unit whose engineer can be started or
// resumed, the cells of the row 凭证取不到而没有启动 that the general rules
// handle.
var startedStates = []flow.UnitState{
	flow.UnitImplementing, flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport,
}

// Register adds the rules of the inputs about credentials that cannot be
// obtained to r: the row 凭证取不到而没有启动 of the unit table in the five
// states an engineer runs in, the same input for a session of another kind,
// and the result of reading the credential directory again. It returns what
// the registries return.
func Register(r *core.Rules) error {
	for _, st := range startedStates {
		if err := r.Units.Add(nameNotStarted, st, core.WhereGeneral, rowUnit, missingUnit); err != nil {
			return err
		}
	}
	if err := r.Other.Add(nameRestart, rowOf(nameRestart), missingOther); err != nil {
		return err
	}
	return r.Other.Add(nameReread, rowOf(nameReread), checkResult)
}
