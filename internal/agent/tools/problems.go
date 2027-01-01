package tools

import (
	"errors"
	"net/http"

	speedhttp "github.com/vislake/speed/pkg/http"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/agent/runtoken"
)

const (
	problemKindNotAllowed   = "agent.kind-not-allowed"
	problemNotOwnDecision   = "agent.not-own-decision"
	problemNotFound         = "agent.not-found"
	problemQuestionConflict = "agent.question-conflict"
	problemInvalidRequest   = "agent.invalid-request"
)

var (
	errQuestionConflict = errors.New("question conflict")
	errNotOwnDecision   = errors.New("not the session's own decision")
)

// commonProblems returns the problems every tool declares: 401, 403 and 422.
func commonProblems() []speedhttp.Response {
	return []speedhttp.Response{
		speedhttp.ProblemResponseOf(http.StatusUnauthorized, "The request carries no recognised run.", runtoken.ProblemNoCaller),
		speedhttp.ProblemResponseOf(http.StatusForbidden, "The caller's session kind may not call this tool.", problemKindNotAllowed),
		speedhttp.ProblemResponseOf(http.StatusUnprocessableEntity, "The request is invalid; the detail names every problem.", problemInvalidRequest),
	}
}

func notFoundProblem(description string) speedhttp.Response {
	return speedhttp.ProblemResponseOf(http.StatusNotFound, description, problemNotFound)
}

// failure maps the errors of a tool call to problems, each as a
// speedhttp.Fault whose detail is the error text: agent.ErrNoCaller 401,
// agent.ErrKindNotAllowed and errNotOwnDecision 403, port.ErrUnknownItem and
// port.ErrUnknownDecision 404, errQuestionConflict 409,
// agent.ErrInvalidRequest and *port.TextFormatError 422. Any other error is
// returned unchanged and nil stays nil.
func failure(err error) error {
	var status int
	var typ string
	var text *port.TextFormatError
	switch {
	case err == nil:
		return nil
	case errors.Is(err, agent.ErrNoCaller):
		status, typ = http.StatusUnauthorized, runtoken.ProblemNoCaller
	case errors.Is(err, agent.ErrKindNotAllowed):
		status, typ = http.StatusForbidden, problemKindNotAllowed
	case errors.Is(err, errNotOwnDecision):
		status, typ = http.StatusForbidden, problemNotOwnDecision
	case errors.Is(err, port.ErrUnknownItem), errors.Is(err, port.ErrUnknownDecision):
		status, typ = http.StatusNotFound, problemNotFound
	case errors.Is(err, errQuestionConflict):
		status, typ = http.StatusConflict, problemQuestionConflict
	case errors.Is(err, agent.ErrInvalidRequest), errors.As(err, &text):
		status, typ = http.StatusUnprocessableEntity, problemInvalidRequest
	default:
		return err
	}
	return speedhttp.Fault{Status: status, Type: typ, Detail: err.Error()}
}
