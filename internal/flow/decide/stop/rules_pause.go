package stop

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

const (
	rowPauseUnit     = "design-flow#各状态通用的规定|暂停和恢复项目"
	rowPauseTask     = "design-flow#任务的判定表|暂停和恢复项目"
	rowPauseProject  = "design-flow#停下来的办法|暂停项目"
	rowResumeProject = "design-flow#停下来的办法|恢复项目"
	rowProjectTrain  = "design-flow#与合并列车交界的判定表|暂停、恢复一个项目"
)

var projectRef = core.ObjectRef{Kind: core.ObjectProject}

// controlOf returns the kind and the identifier of the control in, and false
// for an input that is not a control.
func controlOf(in core.Input) (flow.ControlKind, ids.IdempotencyKey, bool) {
	c, ok := in.Payload.(core.ControlInput)
	if !ok || c.Request.Control == nil {
		return "", "", false
	}
	return c.Request.Control.Kind(), c.Request.ID, true
}

// stopsOnPause returns the stop-run actions for object's runs when in pauses
// the project, and nothing for a resume.
func stopsOnPause(s *core.Snapshot, in core.Input, object core.ObjectRef) []core.Action {
	if kind, _, _ := controlOf(in); kind != flow.ControlPauseProject {
		return nil
	}
	return StopRuns(s, object)
}

// pauseUnit is the row 暂停和恢复项目 of the general table: a pause stops the
// runs of a unit that has not ended. A resume changes nothing, and nor does
// any input for an ended unit, whose close-out is decided again once the
// project resumes. The project's rules write the control's result.
func pauseUnit(live bool) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
		p := core.Plan{Row: rowPauseUnit, Verdict: core.VerdictApply}
		if live {
			p.Actions = stopsOnPause(s, in, object)
		}
		return p
	}
}

// pauseTask is the row 暂停和恢复项目 of the task table: a pause stops the
// architect's runs, those that only answer in an ended task included.
func pauseTask(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	return core.Plan{Row: rowPauseTask, Verdict: core.VerdictApply, Actions: stopsOnPause(s, in, object)}
}

// projectTrainAction asks train to pause or resume the project. The kinds do
// not advance the project, so the key comes from the control that asks: a
// replayed control keeps one key and another control gets another.
func projectTrainAction(s *core.Snapshot, kind core.ActionKind, control ids.IdempotencyKey) core.Action {
	return core.Action{Kind: kind, Project: s.Project, Object: projectRef, Key: ids.IdempotencyKey(string(kind) + "/" + string(control))}
}

// pauseProject is the input 暂停项目: the pause begins unless the project is
// paused, train is asked to pause, and the dispatcher's runs are stopped.
// A repeated pause is applied without change.
func pauseProject(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	p := core.Plan{Row: rowPauseProject, Verdict: core.VerdictApply}
	_, id, _ := controlOf(in)
	if s.ProjectView.PausedSince == nil {
		p.Flow = append(p.Flow, core.PauseWrite{At: in.At, Control: id})
		p.Actions = append(p.Actions, projectTrainAction(s, core.ActionPauseProjectOnTrain, id))
	}
	p.Actions = append(p.Actions, StopRuns(s, projectRef)...)
	p.Flow = append(p.Flow, applied(in)...)
	return p
}

// resumeProject is the input 恢复项目: the pause ends and train is asked to
// resume. Holds and stops of dispatch stay as they are. A repeated resume
// is applied without change.
func resumeProject(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	p := core.Plan{Row: rowResumeProject, Verdict: core.VerdictApply}
	_, id, _ := controlOf(in)
	if s.ProjectView.PausedSince != nil {
		p.Flow = append(p.Flow, core.PauseWrite{At: in.At, Resumed: true, Control: id})
		p.Actions = append(p.Actions, projectTrainAction(s, core.ActionResumeProjectOnTrain, id))
	}
	p.Flow = append(p.Flow, applied(in)...)
	return p
}

// projectTrainResult is the input 暂停和恢复, the result of asking train to
// pause or resume the project: a done action changes nothing and one that
// reached its retry limit records a stall.
func projectTrainResult(_ *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	return core.Plan{Row: rowProjectTrain, Verdict: core.VerdictApply, Flow: core.RetryLimitStall(in)}
}
