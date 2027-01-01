package runner

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// End ends the idle session, then destroys its sandbox at the session's
// sandbox turn; a failed destruction is only logged. An ended session is left
// as it is.
func (r *Runner) End(ctx context.Context, session ids.SessionID) error {
	// Read the sandbox before ending: an ended architect resumed meanwhile
	// gets a new sandbox, which is not End's to destroy.
	s, err := r.cfg.Store.Session(ctx, nil, session)
	if err != nil {
		return stepFailed(fmt.Sprintf("read session %s", session), err, agent.ErrUnknownSession)
	}
	already, err := r.cfg.Store.EndSession(ctx, session, r.cfg.Clock.Now())
	if err != nil {
		return stepFailed(fmt.Sprintf("end session %s", session), err, agent.ErrUnknownSession, agent.ErrSessionRunning)
	}
	if !already && s.SandboxID != "" {
		r.destroySandbox(ctx, session, s.SandboxID)
	}
	return nil
}

// AnswerQuestion records text, non-blank valid UTF-8, as the answer of
// source, the engine or the user, to q at the clock's time; an existing
// answer is kept and returned.
func (r *Runner) AnswerQuestion(ctx context.Context, q agent.QuestionID, text string, source agent.AnswerSource) (agent.Answer, error) {
	if source != agent.AnswerFromEngine && source != agent.AnswerFromUser {
		return agent.Answer{}, fmt.Errorf("%w: answer source %q is not engine or user", agent.ErrInvalidRequest, source)
	}
	if strings.TrimSpace(text) == "" || !utf8.ValidString(text) {
		return agent.Answer{}, fmt.Errorf("%w: answer text is blank or not valid UTF-8", agent.ErrInvalidRequest)
	}
	a, _, err := r.cfg.Store.AnswerQuestion(ctx, q, agent.Answer{Text: text, Source: source, At: r.cfg.Clock.Now()})
	if err != nil {
		return agent.Answer{}, stepFailed(fmt.Sprintf("answer question %s", q), err, agent.ErrUnknownQuestion, agent.ErrInvalidRequest)
	}
	return a, nil
}

// stepFailed returns the failure err of step under a fixed text: the first of
// sentinels that err matches, else a *stepError.
func stepFailed(step string, err error, sentinels ...error) error {
	for _, s := range sentinels {
		if errors.Is(err, s) {
			return fmt.Errorf("runner: %s: %w", step, s)
		}
	}
	return &stepError{step, err}
}

// stepError names a failed step and the class of its error; the error stays
// in the chain.
type stepError struct {
	step  string
	cause error
}

func (e *stepError) Error() string { return "runner: " + e.step + ": " + errorClass(e.cause) }

func (e *stepError) Unwrap() error { return e.cause }
