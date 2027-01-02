package handlers_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/internal/handlers"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

type answerCall struct {
	question port.QuestionID
	text     string
	source   port.AnswerSource
}

func answerAction(t *testing.T) core.Action {
	t.Helper()
	payload, err := task.EncodeAnswer(task.AnswerPayload{Question: "q-1", Text: task.AnswerRequirementWithdrawn})
	if err != nil {
		t.Fatal(err)
	}
	return core.Action{
		Kind: core.ActionAnswerQuestion, Project: project, Object: core.ObjectRef{Kind: core.ObjectTask, ID: "0190a0b2-0000-7000-8000-000000000e01"},
		Key: "answer-question/q-1", For: "requirement-withdrawn", Payload: payload,
	}
}

// TestAnswerQuestion checks that the handler records the action's text as
// the engine's answer to its question, that an answer agent already held
// and returns is done too, that agent's errors are counted failures whose
// detail is their class, and that an action carrying no answer is a defect.
func TestAnswerQuestion(t *testing.T) {
	ctx := tenanttest.Enter(t, context.Background(), "tenant-a")
	a := answerAction(t)
	for _, tc := range []struct {
		name   string
		answer port.Answer
		err    error
		status core.ActionStatus
		detail string
	}{
		{"answered", port.Answer{Text: task.AnswerRequirementWithdrawn, Source: port.AnswerSourceEngine}, nil, core.StatusDone, ""},
		{"answered before", port.Answer{Text: "an earlier answer", Source: port.AnswerSourceUser}, nil, core.StatusDone, ""},
		{"unknown question", port.Answer{}, fmt.Errorf("agent: %w", port.ErrUnknownQuestion), core.StatusFailed, "answering the question: unknown-question"},
		{"agent failing", port.Answer{}, errors.New(requirementLeak), core.StatusFailed, "answering the question: failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls []answerCall
			agent := &porttest.Agent{AnswerQuestionFunc: func(_ context.Context, q port.QuestionID, text string, source port.AnswerSource) (port.Answer, error) {
				calls = append(calls, answerCall{q, text, source})
				return tc.answer, tc.err
			}}
			h := handlers.NewAnswerQuestion(agent)
			if h.Kind() != core.ActionAnswerQuestion {
				t.Errorf("kind %s", h.Kind())
			}
			if ok, err := h.Recheck(&core.Snapshot{}, a); !ok || err != nil {
				t.Errorf("Recheck = %v, %v, want true", ok, err)
			}
			out, err := h.Execute(ctx, a, core.Execution{Key: "exec-1"})
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if want := (answerCall{"q-1", task.AnswerRequirementWithdrawn, port.AnswerSourceEngine}); len(calls) != 1 || calls[0] != want {
				t.Errorf("calls %+v, want one %+v", calls, want)
			}
			if out.Status != tc.status || out.Detail != tc.detail || out.Uncounted || out.NothingStarted || out.Cause != "" || len(out.Data) != 0 {
				t.Errorf("outcome %+v, want status %s detail %q", out, tc.status, tc.detail)
			}
			if strings.Contains(out.Detail, "token") || strings.Contains(out.Detail, "/home") {
				t.Errorf("detail %q carries the error's text", out.Detail)
			}
		})
	}

	var hs core.Handlers
	for _, h := range []core.Handler{handlers.NewAnswerQuestion(&porttest.Agent{}), handlers.NewCheckRequirement(&requirementRunner{}, &requirementProjects{})} {
		if err := hs.Add(h); err != nil {
			t.Errorf("Add(%s): %v", h.Kind(), err)
		}
	}

	for name, payload := range map[string]json.RawMessage{"not json": json.RawMessage(`{`), "no question": json.RawMessage(`{"text":"x"}`)} {
		bad := a
		bad.Payload = payload
		agent := &porttest.Agent{}
		if _, err := handlers.NewAnswerQuestion(agent).Execute(ctx, bad, core.Execution{Key: "exec-1"}); err == nil {
			t.Errorf("%s: executed", name)
		}
		if n := len(agent.Calls()); n != 0 {
			t.Errorf("%s: %d calls to agent, want none", name, n)
		}
	}
}
