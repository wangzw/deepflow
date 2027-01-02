package task

import (
	"encoding/json"
	"fmt"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch"
	"github.com/wangzw/deepflow/internal/flow/decide/loops"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The rows of the table of inputs in design-flow "任务的判定表", by their first
// cell.
const (
	inRegisterTask core.TableInput = "登记任务"
	inNoMoreUnits  core.TableInput = "“没有后续”的声明"
	inVerified     core.TableInput = "验收通过"
	inVerifyFailed core.TableInput = "验收不通过"
	inUnitEnded    core.TableInput = "名下一个单元结束"
	inPlanDepMet   core.TableInput = "名下单元限制写计划的依赖满足"
	inQuestion     core.TableInput = "engineer 或别的 architect 的提问"
	inAnswer       core.TableInput = "对 architect 提问的答复"
	inStopped      core.TableInput = "architect 已经停下"
	inLimit        core.TableInput = "迭代到上限"
	inInvalid      core.TableInput = "architect 没有合法的结果"
)

// The inputs outside the tables this package decides, by their names in
// design-flow "输入的清单".
const (
	inScope        core.TableInput = "改本任务的范围和完成标准"
	inEngineAnswer core.TableInput = "由引擎答复提问"
	rowOther                       = "design-flow#输入的清单|"
)

// AnswerRequirementWithdrawn is the text the engine answers a question of a
// task whose requirement was withdrawn with.
const AnswerRequirementWithdrawn = "The requirement was withdrawn."

// registerInputs adds the cells of the table of inputs. The cells of a row
// are in the order decomposing, awaiting units, verifying, withdrawing and
// ended; a nil rule is a cell that says the input does not occur.
func registerInputs(r *core.Rules) error {
	states := []flow.TaskState{flow.TaskDecomposing, flow.TaskAwaitingUnits, flow.TaskVerifying, flow.TaskWithdrawing, flow.TaskEnded}
	live := func(rule core.RegisterRule, dropped core.RegisterRule) [5]core.RegisterRule {
		return [5]core.RegisterRule{rule, rule, rule, dropped, dropped}
	}
	every := func(rule core.RegisterRule) [5]core.RegisterRule {
		return [5]core.RegisterRule{rule, rule, rule, rule, rule}
	}
	for _, row := range []struct {
		input core.TableInput
		rules [5]core.RegisterRule
	}{
		{inRegisterTask, live(registerTasks, discard(inRegisterTask))},
		{inNoMoreUnits, live(noMoreUnits, discard(inNoMoreUnits))},
		{inVerified, [5]core.RegisterRule{nil, nil, verifyPassed, discard(inVerified), discard(inVerified)}},
		{inVerifyFailed, [5]core.RegisterRule{nil, nil, verifyFailed, discard(inVerifyFailed), discard(inVerifyFailed)}},
		{inUnitEnded, every(func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan { return plan(inUnitEnded) })},
		{inPlanDepMet, [5]core.RegisterRule{unchanged, planDependencyMet, unchanged, unchanged, unchanged}},
		{inQuestion, [5]core.RegisterRule{queueQuestion, queueQuestion, queueQuestion, answerWithdrawn, recordQuestion}},
		{inAnswer, live(releaseAnswered, discard(inAnswer))},
		{inStopped, [5]core.RegisterRule{runEnded(inStopped, false), runEnded(inStopped, false), runEnded(inStopped, false), runEnded(inStopped, false), givenBack(runEnded(inStopped, false))}},
		{inLimit, [5]core.RegisterRule{nil, limitReached, limitReached, nil, nil}},
		{inInvalid, [5]core.RegisterRule{runEnded(inInvalid, true), runEnded(inInvalid, true), runEnded(inInvalid, true), runEnded(inInvalid, false), givenBack(runEnded(inInvalid, true))}},
	} {
		for i, st := range states {
			where := core.WhereOwn
			if row.rules[i] == nil {
				where = core.WhereImpossible
			}
			if err := r.Tasks.Add(row.input, st, where, rowTask+string(row.input), row.rules[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

// registerOther adds the rules of the inputs outside the tables this package
// decides: the change of the task's scope and done criteria its architect
// returns, and the result of the engine's answer to a question.
func registerOther(r *core.Rules) error {
	if err := r.Other.Add(inScope, rowOther+string(inScope), updateScope); err != nil {
		return err
	}
	return r.Other.Add(inEngineAnswer, rowOther+string(inEngineAnswer), engineAnswered)
}

// updateScope is 改本任务的范围和完成标准: the ledger's task takes the scope
// and the done criteria the result gives; a task that has ended or whose
// requirement is withdrawn does not take them (design-flow "输入的清单").
func updateScope(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	p := core.Plan{Row: rowOther + string(inScope), Verdict: core.VerdictApply}
	r, a, ok := architectResult(in)
	if !ok {
		p.Verdict, p.Stall = core.VerdictStall, &core.StallNote{Detail: fmt.Sprintf("input %s carries no architect result", in.Kind)}
		return p
	}
	task := taskOf(object)
	if st, err := s.TaskState(task); err != nil || st == flow.TaskEnded || st == flow.TaskWithdrawing {
		p.Verdict = core.VerdictDiscard
		return p
	}
	p.Flow = dispatch.Returned(s, in)
	u := port.UpdateItem{Item: task, By: byRun(r.Run, "architect changed the task's scope and done criteria")}
	if a.Task != nil && a.Task.Scope != "" {
		scope := a.Task.Scope
		u.Scope = &scope
	}
	if a.Task != nil && a.Task.DoneCriteria != "" {
		criteria := a.Task.DoneCriteria
		u.DoneCriteria = &criteria
	}
	if u.Scope != nil || u.DoneCriteria != nil {
		p.Ledger = []port.LedgerWrite{u}
	}
	return p
}

// engineAnswered is the result of 由引擎答复提问: done, it only finishes the
// action; a failure is tried again; at the retry limit the stall of the limit
// is recorded (design-flow "输入的清单", "错误与失败语义").
func engineAnswered(_ *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	return core.Plan{Row: rowOther + string(inEngineAnswer), Verdict: core.VerdictApply, Flow: core.RetryLimitStall(in)}
}

func plan(input core.TableInput) core.Plan {
	return core.Plan{Row: rowTask + string(input), Verdict: core.VerdictApply}
}

func discard(input core.TableInput) core.RegisterRule {
	return func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
		p := plan(input)
		p.Verdict = core.VerdictDiscard
		return p
	}
}

// badInput is the plan of an input whose payload is not the kind its row is
// registered for, which the router does not produce.
func badInput(input core.TableInput, in core.Input) core.Plan {
	p := plan(input)
	p.Verdict = core.VerdictStall
	p.Stall = &core.StallNote{Detail: fmt.Sprintf("input %s carries a payload the row cannot read", in.Kind)}
	return p
}

func byRun(run ids.RunID, reason string) port.By {
	return port.By{Registrant: port.Registrant{Kind: port.RegistrantKindRun, Run: run}, Reason: reason}
}

// architectResult returns the run that ended and the architect's result it
// carries.
func architectResult(in core.Input) (core.RunInput, *kinds.ArchitectResult, bool) {
	r, ok := in.Payload.(core.RunInput)
	if !ok {
		return r, nil, false
	}
	a, ok := r.Result.(*kinds.ArchitectResult)
	return r, a, ok
}

// registerTasks is row 登记任务: each task the result names is created with
// the origin and the target branch of the task whose architect returned it.
// Its architect is started by the new task's own next step.
func registerTasks(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	r, a, ok := architectResult(in)
	if !ok {
		return badInput(inRegisterTask, in)
	}
	p := plan(inRegisterTask)
	p.Flow = dispatch.Returned(s, in)
	parent := s.Tasks[taskOf(object)]
	if parent == nil || len(a.AddTasks) == 0 {
		return p
	}
	c := port.CreateItems{Project: s.Project, By: byRun(r.Run, "architect registered a task")}
	for i, t := range a.AddTasks {
		ref := string(t.Ref)
		if ref == "" {
			ref = fmt.Sprint("task-", i+1)
		}
		c.Tasks = append(c.Tasks, port.NewTask{
			Ref: ref, Title: t.Title, Origin: parent.Ledger.Origin, Scope: t.Scope,
			DoneCriteria: t.DoneCriteria, TargetBranch: parent.Ledger.TargetBranch, Interfaces: t.Interfaces,
		})
	}
	p.Ledger = []port.LedgerWrite{c}
	return p
}

// noMoreUnits is row “没有后续”的声明: the statement is recorded; the end of
// a verifying task is the next step's.
func noMoreUnits(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	r, _, ok := architectResult(in)
	if !ok {
		return badInput(inNoMoreUnits, in)
	}
	p := plan(inNoMoreUnits)
	p.Flow = dispatch.Returned(s, in)
	p.Ledger = []port.LedgerWrite{port.RecordEvent{Item: taskOf(object), Payload: port.NoMoreUnits{}, By: byRun(r.Run, "architect declared no more units")}}
	return p
}

// verifyPassed is row 验收通过: the conclusion is recorded; the end waits for
// the queue to be empty, which the next step reads.
func verifyPassed(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	r, a, ok := architectResult(in)
	if !ok || a.Verification == nil {
		return badInput(inVerified, in)
	}
	p := plan(inVerified)
	p.Flow = dispatch.Returned(s, in)
	p.Ledger = []port.LedgerWrite{port.RecordEvent{
		Item: taskOf(object), Payload: port.VerificationPassed{Grounds: a.Verification.Text}, By: byRun(r.Run, "architect verified the task"),
	}}
	return p
}

// verifyFailed is row 验收不通过: a failure with new units is recorded and
// counts a round, and the round that reaches the limit holds the task; a
// failure without new units is no conclusion, which the matter's rule
// handles, so nothing is written.
func verifyFailed(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	r, a, ok := architectResult(in)
	if !ok || a.Verification == nil {
		return badInput(inVerifyFailed, in)
	}
	p := plan(inVerifyFailed)
	p.Flow = dispatch.Returned(s, in)
	task := taskOf(object)
	t := s.Tasks[task]
	if len(a.AddUnits) == 0 || t == nil {
		return p
	}
	by := byRun(r.Run, "architect's verification failed")
	p.Ledger = []port.LedgerWrite{port.RecordEvent{Item: task, Payload: port.VerificationFailed{Grounds: a.Verification.Text}, By: by}}
	rounds := 1
	since := loops.Since(s, task, core.LoopVerificationFailures)
	for _, v := range t.Ledger.Verifications {
		if !v.Passed && v.At.After(since) {
			rounds++
		}
	}
	if limit := s.ProjectView.Policy.Loops.VerificationFailures; limit > 0 && rounds >= limit {
		loops.OnLimit(s, task, core.LoopVerificationFailures, core.HoldMark{}, in.At, by).AppendTo(&p)
	}
	return p
}

// limitReached is row 迭代到上限: the task is held and the judgement queued,
// as the verification loop does when it reaches its limit. No input is this
// row; the loop of the task that reaches it here is the verification's.
func limitReached(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	p := plan(inLimit)
	task := taskOf(object)
	if s.Tasks[task] == nil {
		return p
	}
	by := port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: "iteration limit reached"}
	loops.OnLimit(s, task, core.LoopVerificationFailures, core.HoldMark{}, in.At, by).AppendTo(&p)
	return p
}

// unchanged is the plan of a cell whose input changes nothing: the state is
// derived again from the ledger.
func unchanged(*core.Snapshot, core.Input, core.ObjectRef) core.Plan { return plan(inPlanDepMet) }

// planDependencyMet is row 名下单元限制写计划的依赖满足 for a task awaiting
// its units: writing the plan of the unit that waited goes into the queue,
// when the unit still waits for its plan and no dependency limits it.
func planDependencyMet(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	c, ok := in.Payload.(core.LedgerInput)
	if !ok {
		return badInput(inPlanDepMet, in)
	}
	p := plan(inPlanDepMet)
	waiting := c.Change.Item
	if d := c.Change.Detail.Constraint; d != nil {
		waiting = d.Waiting
	}
	task := taskOf(object)
	u := s.Units[waiting]
	if u == nil || u.Ledger.Task != task || planDependencyUnmet(u) {
		return p
	}
	if st, err := s.UnitState(waiting); err != nil || st != flow.UnitAwaitingPlan {
		return p
	}
	e := core.QueueEntry{Origin: flow.OriginWritePlan, Units: []ids.ItemID{waiting}, Since: in.At}
	if w, ok := Enqueue(s, task, e); ok {
		p.Flow = append(p.Flow, w)
	}
	return p
}

func questionOf(in core.Input) (port.QuestionRecord, bool) {
	q, ok := in.Payload.(core.QuestionInput)
	return q.Question, ok
}

// queueQuestion is row engineer 或别的 architect 的提问 for a task that
// takes its architect's questions: the question goes into the queue, with the
// unit of the engineer who asked.
func queueQuestion(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	q, ok := questionOf(in)
	if !ok {
		return badInput(inQuestion, in)
	}
	p := plan(inQuestion)
	e := core.QueueEntry{Origin: flow.OriginQuestion, Ref: string(q.ID), Since: in.At}
	if sv := s.Sessions[q.Session]; sv != nil && sv.Role == port.SessionKindEngineer && sv.Object.Kind == core.ObjectUnit {
		e.Units = []ids.ItemID{ids.ItemID(sv.Object.ID)}
	}
	if w, ok := Enqueue(s, taskOf(object), e); ok {
		p.Flow = append(p.Flow, w)
	}
	return p
}

// recordQuestion is the same row for an ended task: the question is recorded
// as not delivered, and the next step resumes the architect only to answer.
func recordQuestion(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	q, ok := questionOf(in)
	if !ok {
		return badInput(inQuestion, in)
	}
	p := plan(inQuestion)
	task := taskOf(object)
	session, _ := lastArchitectSession(s, task)
	p.Flow = append(p.Flow, core.DeliveryWrite{State: core.Delivery{Kind: core.DeliveryQuestion, Ref: string(q.ID), Session: session}, Item: task})
	return p
}

// AnswerPayload is the payload of core.ActionAnswerQuestion: the question the
// engine answers and the text it answers with, which is the engine's own.
type AnswerPayload struct {
	Question port.QuestionID `json:"question"`
	Text     string          `json:"text"`
}

// EncodeAnswer returns the payload of the action that answers p.Question.
func EncodeAnswer(p AnswerPayload) (json.RawMessage, error) { return json.Marshal(p) }

// DecodeAnswer returns the payload of a core.ActionAnswerQuestion action. It
// returns an error when the payload is missing, is not the payload or names
// no question.
func DecodeAnswer(a core.Action) (AnswerPayload, error) {
	var p AnswerPayload
	if err := json.Unmarshal(a.Payload, &p); err != nil {
		return AnswerPayload{}, fmt.Errorf("payload of action %s: %w", a.Kind, err)
	}
	if p.Question == "" {
		return AnswerPayload{}, fmt.Errorf("payload of action %s names no question", a.Kind)
	}
	return p, nil
}

// answerWithdrawn is the same row for a task whose requirement was
// withdrawn: the engine answers the question itself, after the commit.
func answerWithdrawn(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	q, ok := questionOf(in)
	if !ok {
		return badInput(inQuestion, in)
	}
	payload, err := EncodeAnswer(AnswerPayload{Question: q.ID, Text: AnswerRequirementWithdrawn})
	if err != nil {
		return badInput(inQuestion, in)
	}
	p := plan(inQuestion)
	p.Actions = []core.Action{{
		Kind: core.ActionAnswerQuestion, Project: s.Project, Object: object,
		Key: ids.IdempotencyKey("answer-question/" + string(q.ID)), For: "requirement-withdrawn", Payload: payload,
	}}
	return p
}

// releaseAnswered is row 对 architect 提问的答复 for a live task: the entry
// held back for a question of the asking run is let go, and the answer is
// recorded to go with the next resume of the asking session.
func releaseAnswered(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
	q, ok := questionOf(in)
	if !ok {
		return badInput(inAnswer, in)
	}
	p := plan(inAnswer)
	task := taskOf(object)
	if t := s.Tasks[task]; t != nil {
		for _, e := range t.Queue {
			if h := e.HeldBack; h != nil && h.Kind == flow.HeldBackQuestion && h.Ref == string(q.Run) {
				e.HeldBack = nil
				p.Flow = append(p.Flow, core.QueueWrite{Task: task, Entry: e})
			}
		}
	}
	p.Flow = append(p.Flow, core.DeliveryWrite{State: core.Delivery{Kind: core.DeliveryAnswer, Ref: string(q.ID), Session: q.Session}, Item: task})
	return p
}

// givenBack adds to rule, for a run of an ended task's architect, which only
// answers, that the questions and the user's words delivered to that run
// and not answered go back to not delivered, so the next step of the ended
// task hands them again (design-flow "任务的判定表", rows architect 已经停下
// and architect 没有合法的结果, column 已结束).
func givenBack(rule core.RegisterRule) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
		p := rule(s, in, object)
		r, ok := in.Payload.(core.RunInput)
		t := s.Tasks[taskOf(object)]
		if !ok || t == nil || p.Verdict != core.VerdictApply {
			return p
		}
		for _, d := range t.Deliveries {
			if (d.Kind == core.DeliveryQuestion || d.Kind == core.DeliveryWords) && d.Delivered && !d.Answered && d.DeliveredRun == r.Run {
				d.Delivered, d.DeliveredRun = false, ""
				p.Flow = append(p.Flow, core.DeliveryWrite{State: d, Item: taskOf(object)})
			}
		}
		return p
	}
}

// runEnded is the rule of the rows architect 已经停下 and architect 没有合法
// 的结果: the run ended, so its stall records of silence and of not stopping
// go; what the run was doing stays in the queue for the next resume, whose
// brief says how the run ended. Counted, an invalid result that brings the
// session to the limit of runs without a valid result records the stall that
// stops resuming it.
func runEnded(input core.TableInput, counted bool) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, object core.ObjectRef) core.Plan {
		r, ok := in.Payload.(core.RunInput)
		if !ok {
			return badInput(input, in)
		}
		p := plan(input)
		p.Flow = core.RunStallsCleared(object, r.Run)
		if sv := s.Sessions[r.Session]; counted && sv != nil {
			limit := s.ProjectView.Policy.Loops.InvalidResults
			if limit > 0 && sv.InvalidRuns >= limit && !core.SessionAtLimit(s, object, sv.Role) {
				p.Flow = append(p.Flow, core.StallWrite{Kind: flow.StallNoValidResult, Object: object, Run: r.Run})
			}
		}
		return p
	}
}
