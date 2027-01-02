package sessions

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var (
	running = []flow.UnitState{
		flow.UnitImplementing, flow.UnitInReview, flow.UnitApproved,
		flow.UnitOnTrain, flow.UnitHandlingTrainReport,
	}
	notStarted = []flow.UnitState{flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart}
	lateInputs = []core.TableInput{
		"可以送审或报告", "需要 worktree", "到点再看", "工作分支不在了", "送审核对的结果",
		"做不下去", "等答复", "机械修正或实质问题", "修正导出", "机械修正核对的结论",
		"重审的结论", "已经停下", "没有合法的结果", "凭证取不到而没有启动",
	}
	impossibleInputs = []core.TableInput{
		"可以送审或报告", "需要 worktree", "到点再看", "到点恢复", "做不下去", "等答复",
		"已经停下", "没有合法的结果", "凭证取不到而没有启动", "engineer 的提问",
		"对 engineer 提问的答复", "engineer 的待定事项和用户的答复", "运行没有输出或不肯停下",
	}
)

const (
	inputStopped core.TableInput = "已经停下"
	inputInvalid core.TableInput = "没有合法的结果"
	rowStopped                   = "design-flow#各状态通用的规定|已经停下"
	rowInvalid                   = "design-flow#各状态通用的规定|没有合法的结果"
)

var (
	rowLate       = row("迟到或重复的输入", lateInputs)
	rowImpossible = row("不会出现的输入", impossibleInputs)
)

func row(heading string, inputs []core.TableInput) string {
	texts := make([]string, len(inputs))
	for i, in := range inputs {
		texts[i] = string(in)
	}
	return "design-flow#" + heading + "|" + strings.Join(texts, "、")
}

func registerUnits(r *core.Rules) error {
	for _, c := range []struct {
		inputs []core.TableInput
		states []flow.UnitState
		where  core.Where
		row    string
		rule   core.RegisterRule
	}{
		{[]core.TableInput{inputStopped}, running, core.WhereGeneral, rowStopped, stopped},
		{[]core.TableInput{inputInvalid}, running, core.WhereGeneral, rowInvalid, invalid},
		{lateInputs, []flow.UnitState{flow.UnitEnded}, core.WhereLate, rowLate, late},
		{impossibleInputs, notStarted, core.WhereImpossible, rowImpossible, nil},
	} {
		for _, in := range c.inputs {
			for _, st := range c.states {
				if err := r.Units.Add(in, st, c.where, c.row, c.rule); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// stopped registers a stop. A run that stopped carrying a valid result, which
// the rows of its items handle, leaves no work and has concluded, so only its
// stalls are cleared. Either way the run ended, which lifts the dispatch
// stops whose retry dispatched its unit.
func stopped(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	run, v, problem := unitRun(s, in)
	if problem != "" {
		return stall(rowStopped, problem)
	}
	p := core.Plan{Row: rowStopped, Verdict: core.VerdictApply}
	switch {
	case run.Result != nil:
	case v.Role == port.SessionKindEngineer:
		p.Flow = workLeft(s, o)
	case !v.Ended:
		p.Actions = []core.Action{core.EndSessionAction(s.Project, run.Session)}
	}
	p.Flow = append(p.Flow, core.RunStallsCleared(o, run.Run)...)
	p.Flow = append(p.Flow, dispatch.Succeeded(s, o, false)...)
	return p
}

func invalid(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	run, v, problem := unitRun(s, in)
	if problem != "" {
		return stall(rowInvalid, problem)
	}
	p := core.Plan{Row: rowInvalid, Verdict: core.VerdictApply}
	engineer := v.Role == port.SessionKindEngineer
	switch {
	case run.Outcome.Kind == port.OutcomeLoginExpired || run.Outcome.Kind == port.OutcomeRateLimited:
		if engineer {
			p.Flow = workLeft(s, o)
		}
		return p
	// InvalidRuns already counts this run.
	case counts(run, in.At) && v.InvalidRuns >= s.ProjectView.Policy.Loops.InvalidResults:
		p.Flow = []core.FlowWrite{core.StallWrite{
			Kind: flow.StallNoValidResult, Object: o, Run: run.Run,
			Detail: fmt.Sprintf("%d runs in a row without a valid result", v.InvalidRuns),
		}}
	case engineer:
		p.Flow = workLeft(s, o)
	}
	p.Flow = append(p.Flow, core.RunStallsCleared(o, run.Run)...)
	p.Flow = append(p.Flow, dispatch.Succeeded(s, o, false)...)
	return p
}

func late(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	run, ok := in.Payload.(core.RunInput)
	if !ok {
		return core.Plan{Row: rowLate, Verdict: core.VerdictDiscard}
	}
	p := core.Plan{Row: rowLate, Verdict: core.VerdictApply, Flow: core.RunStallsCleared(o, run.Run)}
	if v := s.Sessions[run.Session]; v != nil && v.Role == port.SessionKindReviewer && !v.Ended {
		p.Actions = []core.Action{core.EndSessionAction(s.Project, run.Session)}
	}
	return p
}

// unitRun returns the run outcome in carries and its session, or a detail
// saying why in is not the outcome of a run of an engineer or review session
// the snapshot holds.
func unitRun(s *core.Snapshot, in core.Input) (core.RunInput, *core.SessionView, string) {
	run, ok := in.Payload.(core.RunInput)
	if !ok {
		return run, nil, fmt.Sprintf("input %s is not a run outcome", in.Kind)
	}
	v := s.Sessions[run.Session]
	switch {
	case v == nil:
		return run, nil, fmt.Sprintf("session %s of run %s is not in the snapshot", run.Session, run.Run)
	case v.Role != port.SessionKindEngineer && v.Role != port.SessionKindReviewer:
		return run, nil, fmt.Sprintf("run %s is of a %s session", run.Run, v.Role)
	}
	return run, v, ""
}

func counts(run core.RunInput, at time.Time) bool {
	info := port.RunInfo{ID: run.Run, Session: run.Session, EndedAt: at, Outcome: &run.Outcome}
	return core.CountInvalidRuns([]port.RunInfo{info}, time.Time{}, nil) == 1
}

func workLeft(s *core.Snapshot, o core.ObjectRef) []core.FlowWrite {
	id := ids.ItemID(o.ID)
	if u := s.Units[id]; u != nil && slices.ContainsFunc(u.Flow.ForEngineer, func(e core.EngineerItem) bool {
		return e.Kind == flow.EngineerItemWorkUnfinished
	}) {
		return nil
	}
	return []core.FlowWrite{core.EngineerItemWrite{
		Unit: id,
		Item: core.EngineerItem{Kind: flow.EngineerItemWorkUnfinished, Since: s.Now},
	}}
}

func stall(row, detail string) core.Plan {
	return core.Plan{Row: row, Verdict: core.VerdictStall, Stall: &core.StallNote{Detail: detail}}
}
