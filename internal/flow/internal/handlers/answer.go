package handlers

import (
	"context"
	"fmt"

	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/port"
)

type answerQuestion struct{ agent port.Agent }

// NewAnswerQuestion returns the handler of answer-question actions
// (design-flow "输入的清单", 由引擎答复提问): it records the action's text
// with agent as the engine's answer to the question. A question that already
// has an answer keeps it, and agent returns that one, so the action is done
// either way.
func NewAnswerQuestion(a port.Agent) core.Handler { return &answerQuestion{agent: a} }

// Kind returns core.ActionAnswerQuestion.
func (*answerQuestion) Kind() core.ActionKind { return core.ActionAnswerQuestion }

// Recheck returns true: an answer starts no session.
func (*answerQuestion) Recheck(*core.Snapshot, core.Action) (bool, error) { return true, nil }

// Execute records the answer a carries. An error of agent, an unknown
// question included, is a failed outcome whose detail is the error's class;
// an action that carries no answer is a defect and is returned.
func (h *answerQuestion) Execute(ctx context.Context, a core.Action, _ core.Execution) (core.ActionOutcome, error) {
	p, err := task.DecodeAnswer(a)
	if err != nil {
		return core.ActionOutcome{}, fmt.Errorf("flow handlers: %s payload: %w", a.Kind, err)
	}
	if _, err := h.agent.AnswerQuestion(ctx, p.Question, p.Text, port.AnswerSourceEngine); err != nil {
		return core.ActionOutcome{Status: core.StatusFailed, Detail: "answering the question: " +
			errclass.Of(err, errclass.Named{Err: port.ErrUnknownQuestion, Name: "unknown-question"})}, nil
	}
	return core.ActionOutcome{Status: core.StatusDone}, nil
}
