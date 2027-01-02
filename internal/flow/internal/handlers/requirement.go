package handlers

import (
	"context"
	"fmt"
	"strings"

	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/internal/steprun"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/steps"
)

// CheckTargetRun asks for one run of flow-check-target.
type CheckTargetRun struct {
	// Project is the project whose sandbox runs the step.
	Project ids.ProjectID
	// Key is the execution key of the action, under which the step runs at most
	// once.
	Key ids.IdempotencyKey
	// Origin identifies the action that runs the step.
	Origin string
	// Target is the branch checked.
	Target string
	// Path is a slash-separated path from the top of the target's tree whose
	// presence the step checks, empty for none.
	Path string
}

// StepRunner runs flow-check-target in a project's sandbox. The main clone, the
// registered remote address and the step timeout are the project's, so the
// implementation adds them to the steprun.Request it makes.
type StepRunner interface {
	CheckTarget(ctx context.Context, run CheckTargetRun) (steprun.Result, error)
}

// ProjectReader reads what the check of a requirement needs of a project.
type ProjectReader interface {
	// DefaultBranch returns the default branch of project as
	// port.External.Project gives it; an unknown project gives an error
	// wrapping port.ErrProjectNotFound.
	DefaultBranch(ctx context.Context, project ids.ProjectID) (string, error)
}

type checkRequirement struct {
	steps    StepRunner
	projects ProjectReader
}

// NewCheckRequirement returns the handler of check-requirement actions
// (design-flow "任务的推进"): it resolves the target branch, the spec's or
// else the project's default one, and with a design document runs
// flow-check-target for that branch and the document's path. It answers done
// with the task.CheckData of what it found; a target branch or a document
// path that flow-check-target would refuse is marked without running the
// step, and a requirement without a design document is done at once, its
// branch not looked up on the remote. Every other ending of the step is
// mapped as design-flow "执行和结局" maps it.
func NewCheckRequirement(steps StepRunner, projects ProjectReader) core.Handler {
	return &checkRequirement{steps: steps, projects: projects}
}

// Kind returns core.ActionCheckRequirement.
func (*checkRequirement) Kind() core.ActionKind { return core.ActionCheckRequirement }

// Recheck returns true: a check starts no session.
func (*checkRequirement) Recheck(*core.Snapshot, core.Action) (bool, error) { return true, nil }

// Execute checks the requirement a carries, running the step under ex.Key. A
// default branch that cannot be read is a failure that started nothing. An
// action that carries no check, a run the runner refuses and a context that
// ends are defects and are returned, without the runner's own text.
func (h *checkRequirement) Execute(ctx context.Context, a core.Action, ex core.Execution) (core.ActionOutcome, error) {
	req, err := task.DecodeCheck(a)
	if err != nil {
		return core.ActionOutcome{}, fmt.Errorf("flow handlers: %s payload: %w", a.Kind, err)
	}
	d := task.CheckData{Request: req, TargetBranch: req.Spec.TargetBranch}
	if d.TargetBranch == "" {
		if d.TargetBranch, err = h.projects.DefaultBranch(ctx, a.Project); err != nil {
			return nothingStarted("reading the project's default branch: " +
				errclass.Of(err, errclass.Named{Err: port.ErrProjectNotFound, Name: "project-not-found"})), nil
		}
		if strings.TrimSpace(d.TargetBranch) == "" {
			return nothingStarted("the project has no default branch"), nil
		}
	}
	doc := req.Spec.DesignDocument
	d.BranchMalformed = !steps.ValidBranchName(d.TargetBranch)
	d.PathMalformed = doc != "" && !steps.ValidTreePath(doc)
	if doc != "" && !d.BranchMalformed && !d.PathMalformed {
		var res steprun.Result
		if res, err = h.steps.CheckTarget(ctx, CheckTargetRun{
			Project: a.Project, Key: ids.IdempotencyKey(ex.Key), Origin: string(a.Key), Target: d.TargetBranch, Path: doc,
		}); err != nil {
			if cerr := ctx.Err(); cerr != nil {
				return core.ActionOutcome{}, fmt.Errorf("flow handlers: %s: %w", a.Kind, cerr)
			}
			return core.ActionOutcome{}, fmt.Errorf("flow handlers: %s: the step run was refused (%s)", a.Kind,
				errclass.Of(err, errclass.Named{Err: steprun.ErrInvalid, Name: "invalid"}))
		}
		if res.Ending != steprun.EndResult || res.Document == nil || res.Document.Outcome != steps.OutcomeOK || res.Document.CheckTarget == nil {
			return failure(res), nil
		}
		t := res.Document.CheckTarget
		d.BranchChecked, d.BranchExists, d.DocumentExists = true, t.Exists, t.PathExists
	}
	data, err := task.EncodeCheckData(d)
	if err != nil {
		return core.ActionOutcome{}, fmt.Errorf("flow handlers: %s data: %w", a.Kind, err)
	}
	return core.ActionOutcome{Status: core.StatusDone, Data: data}, nil
}

// nothingStarted is a counted failure with detail that ended before the step
// started, so the next execution keeps the key (design-flow "错误与失败语义").
func nothingStarted(detail string) core.ActionOutcome {
	return core.ActionOutcome{Status: core.StatusFailed, Detail: detail, NothingStarted: true}
}

// failure maps a run that gave no answer to an outcome whose detail names the
// ending and, for an error document, its reason, never the step's words; an
// unusable project sandbox and a step not started say that nothing started.
func failure(r steprun.Result) core.ActionOutcome {
	detail := string(steps.CheckTarget) + ": " + r.Ending.String()
	if r.Ending == steprun.EndResult && r.Document != nil {
		detail += " " + string(r.Document.Outcome)
		if r.Document.Reason != "" {
			detail += " " + string(r.Document.Reason)
		}
	}
	out := core.ActionOutcome{
		Status: core.StatusFailed, Detail: detail, Cause: r.Cause(),
		NothingStarted: r.Ending == steprun.EndSandboxUnusable || r.Ending == steprun.EndNotStarted,
	}
	switch r.Ending {
	case steprun.EndNoSandboxPlace:
		out.Status = core.StatusNoSandboxPlace
	case steprun.EndBackendUnreachable:
		out.Status = core.StatusSandboxBackendUnreachable
	case steprun.EndStartUnknown:
		out.Status = core.StatusStartUnknown
	default:
		out.Uncounted = r.Ending == steprun.EndLostNeverStarted
	}
	return out
}
