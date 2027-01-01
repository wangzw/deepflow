package coretest

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Conversation is the conversation every control built by Control comes from.
const Conversation = ids.ConversationID("0190a0b2-0000-7000-8000-0000000000b1")

func input(kind core.InputKind, project ids.ProjectID, at time.Time, p core.Payload) core.Input {
	return core.Input{Kind: kind, Identity: p.Identity(), Project: project, At: at, Payload: p}
}

// Control returns the input of the control c called with the identifier id.
func Control(project ids.ProjectID, at time.Time, id ids.IdempotencyKey, c flow.Control) core.Input {
	req := flow.ControlRequest{ID: id, Conversation: Conversation, Control: c}
	if c.Kind() == flow.ControlDiscardConversation {
		req.Conversation = ""
	}
	return input(core.ControlInputKind(c.Kind()), project, at, core.ControlInput{Request: req})
}

// Run returns the input of a run that ended with the result; a nil result
// stands for a run that was stopped without one. submission is the
// submission a review session's run judged, empty for every other run.
func Run(project ids.ProjectID, at time.Time, run ids.RunID, session ids.SessionID, submission ids.SubmissionID, result kinds.Result) core.Input {
	p := core.RunInput{Run: run, Session: session, Submission: submission, Outcome: port.Outcome{Kind: port.OutcomeStopped}}
	if result != nil {
		raw, err := json.Marshal(result)
		if err != nil {
			panic(fmt.Sprintf("coretest: result of kind %s: %v", result.ResultKind(), err))
		}
		p.Result = result
		p.Outcome = port.Outcome{
			Kind:   port.OutcomeValidResult,
			Result: &port.Result{Kind: string(result.ResultKind()), Raw: raw},
		}
	}
	return input(core.InputRunOutcome, project, at, p)
}

// Question returns the input of a question of a run: the asking when q has no
// answer, the answer when it has one.
func Question(project ids.ProjectID, at time.Time, q port.QuestionRecord) core.Input {
	kind := core.InputQuestionAsked
	if q.Answer != nil {
		kind = core.InputQuestionAnswered
	}
	return input(kind, project, at, core.QuestionInput{Question: q})
}

// ActionResult returns the input of the first recorded execution of the
// action, which ended with the outcome.
func ActionResult(project ids.ProjectID, at time.Time, a core.ActionRef, out core.ActionOutcome) core.Input {
	return input(core.InputActionResult, project, at, core.ActionResultInput{Action: a, Outcome: out, Try: 1})
}

// Train returns the input of the train event; its project is the input's when
// the event has none.
func Train(project ids.ProjectID, at time.Time, e port.TrainEvent) core.Input {
	if e.Project == "" {
		e.Project = project
	}
	return input(core.TrainInputKind(e.Kind), project, at, core.TrainInput{Event: e})
}

// Ledger returns the input of the ledger change; its project is the input's
// when the change has none.
func Ledger(project ids.ProjectID, at time.Time, c port.LedgerChange) core.Input {
	if c.Project == "" {
		c.Project = project
	}
	return input(core.LedgerInputKind(c.Kind), project, at, core.LedgerInput{Change: c})
}

// External returns the input of the external change; its project is the
// input's when the change has none.
func External(project ids.ProjectID, at time.Time, c port.ExternalChange) core.Input {
	if c.Project == "" {
		c.Project = project
	}
	return input(core.ExternalInputKind(c.Kind), project, at, core.ExternalInput{Change: c})
}

// Situation returns the input of the situation kind (a core.InputSituation…
// value) about the run. An empty project gives the input the service-level
// line handles, as the situation of an assistant session is.
func Situation(kind core.InputKind, project ids.ProjectID, at time.Time, run ids.RunID, session ids.SessionID) core.Input {
	return input(kind, project, at, core.SituationInput{Run: run, Session: session})
}

// AssistantRunEnded returns the input of the end of an assistant session's
// run, which the service-level line handles.
func AssistantRunEnded(at time.Time, run ids.RunID, session ids.SessionID) core.Input {
	return input(core.InputAssistantRunEnded, "", at, core.AssistantInput{Run: run, Session: session})
}

// Delivery returns the input of the delivery kind (a core.InputDelivery…
// value) with the content d.
func Delivery(kind core.InputKind, project ids.ProjectID, at time.Time, d core.DeliveryInput) core.Input {
	return input(kind, project, at, d)
}

// Timer returns the input of the timer kind (a core.InputTimer… value) whose
// entry with the key and no payload fell due for the object at the input's
// time.
func Timer(kind core.InputKind, project ids.ProjectID, at time.Time, key string, object core.ObjectRef) core.Input {
	return input(kind, project, at, core.TimerInput{Key: key, Object: object, Due: at})
}
