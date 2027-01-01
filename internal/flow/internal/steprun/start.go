package steprun

import (
	"context"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/steps"
)

// resumeRounds bounds the rounds of resuming the project sandbox and starting the step
// while exec finds the sandbox suspended (design-flow "执行和结局").
const resumeRounds = 3

var errNoCommand = errors.New("steprun: exec answered a start without a command id")

// resumeEndings map the failures to resume the project sandbox to endings, matched in
// order; every other failure is EndNotStarted.
var resumeEndings = []struct {
	err    error
	ending Ending
	what   string
}{
	// First: exec reports a preparation failure only when the backend is reachable,
	// whatever its cause wraps.
	{port.ErrPrepareFailed, EndNotStarted, "preparing the project sandbox did not finish"},
	{port.ErrNoQuota, EndNoSandboxPlace, "no sandbox place to resume the project sandbox"},
	{port.ErrBackendUnavailable, EndBackendUnreachable, "the sandbox backend was unreachable while resuming the project sandbox"},
	{port.ErrMountRejected, EndSandboxUnusable, "the project sandbox refused its mounts"},
	{port.ErrImageUnusable, EndNotStarted, "the image of the project sandbox is unusable"},
	{port.ErrNoSuchSandbox, EndNotStarted, "the project has no sandbox"},
	{port.ErrSandboxDestroyed, EndNotStarted, "the project sandbox is destroyed"},
	{port.ErrNoSuchProject, EndNotStarted, "exec has no such project"},
}

// start resumes the project sandbox and starts req's step, which must be valid. It
// returns the command to wait for, in whatever state exec reports it, or the Result of
// a step that did not start or whose start is unknown. An error is an answer exec never
// gives for a flow step, or the end of ctx during a call.
func start(ctx context.Context, e port.Exec, req Request) (ids.CommandID, *Result, error) {
	args := req.Step.Args()
	step, _ := stepName(args)
	repo := repoArgs(args)[0]
	sreq := port.StepRequest{
		Project:   req.Project,
		Key:       execKey(req.Key, step),
		Origin:    req.Origin,
		Args:      args,
		Dir:       repo,
		Timeout:   req.Timeout,
		MainClone: repo,
	}
	end := func(ending Ending, cmd ids.CommandID, what string) (ids.CommandID, *Result, error) {
		r := Result{Project: req.Project, Step: step, Ending: ending, Command: cmd, Detail: endDetail(step, ending, what)}
		return "", &r, nil
	}
	for round := 1; ; round++ {
		if err := e.ResumeProjectSandbox(ctx, req.Project); err != nil {
			if ctx.Err() != nil {
				return "", nil, fmt.Errorf("steprun: %s: resuming the project sandbox: %w", step, ctx.Err())
			}
			ending, what := resumeEnding(err)
			return end(ending, "", what)
		}
		st, err := e.StartStep(ctx, sreq)
		switch {
		case err == nil && st.Command == "":
			return "", nil, fmt.Errorf("%w: %s", errNoCommand, step)
		case err == nil && st.Unknown:
			return end(EndStartUnknown, st.Command, "exec returned the command but whether it started is unknown")
		case err == nil:
			return st.Command, nil, nil
		case ctx.Err() != nil:
			return "", nil, fmt.Errorf("steprun: %s: starting the step: %w", step, ctx.Err())
		}
		var reason port.StepNotStartedReason
		if notStarted := (*port.StepNotStartedError)(nil); errors.As(err, &notStarted) {
			reason = notStarted.Reason
		}
		switch {
		case reason == port.StepNotStartedReasonSandboxSuspended && round < resumeRounds:
			continue
		case reason == port.StepNotStartedReasonSandboxSuspended:
			return end(EndNotStarted, "", fmt.Sprintf("the project sandbox was still suspended after %d rounds", resumeRounds))
		case reason == port.StepNotStartedReasonSandboxDestroyed:
			return end(EndNotStarted, "", "the project sandbox was destroyed")
		case reason == port.StepNotStartedReasonCredentialsMissing, errors.Is(err, port.ErrIdempotencyConflict):
			return "", nil, fmt.Errorf("steprun: %s: starting the step: %w", step, err)
		case errors.Is(err, port.ErrBackendUnavailable):
			return end(EndBackendUnreachable, "", "the sandbox backend was unreachable while starting the step")
		default:
			return end(EndNotStarted, "", "starting the step failed")
		}
	}
}

func resumeEnding(err error) (Ending, string) {
	for _, r := range resumeEndings {
		if errors.Is(err, r.err) {
			return r.ending, r.what
		}
	}
	return EndNotStarted, "resuming the project sandbox failed"
}

const maxDetail = 64 << 10

// endDetail is a Result's Detail: the step, the ending and what happened, never exec's
// error text, cut to maxDetail bytes without splitting a character.
func endDetail(step steps.Name, ending Ending, what string) string {
	d := fmt.Sprintf("script step %s: %s: %s", step, ending, what)
	if len(d) <= maxDetail {
		return d
	}
	cut := maxDetail
	for cut > 0 && !utf8.RuneStart(d[cut]) {
		cut--
	}
	return d[:cut]
}
