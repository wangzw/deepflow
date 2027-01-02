package assembly

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/stepkit"
)

var _ port.Exec = (*execAdapter)(nil)

// NewExec returns the port.Exec over exec's sandboxes, commands, files and
// credentials. defaultImage is the image of a project sandbox whose request
// names none.
func NewExec(s exec.Sandboxes, c exec.Commands, f exec.Files, cr exec.Credentials, defaultImage string) port.Exec {
	return &execAdapter{sandboxes: s, commands: c, files: f, credentials: cr, defaultImage: defaultImage}
}

type execAdapter struct {
	sandboxes    exec.Sandboxes
	commands     exec.Commands
	files        exec.Files
	credentials  exec.Credentials
	defaultImage string
}

type execEnum[P, E ~string] struct {
	name   string
	toExec map[P]E
	toPort map[E]P
}

func newExecEnum[P, E ~string](name string, m map[P]E) execEnum[P, E] {
	e := execEnum[P, E]{name: name, toExec: m, toPort: make(map[E]P, len(m))}
	for p, x := range m {
		e.toPort[x] = p
	}
	return e
}

var (
	execCommandStates = newExecEnum("command state", map[port.CommandState]exec.CommandState{
		port.CommandStateQueued:   exec.CommandQueued,
		port.CommandStateStarting: exec.CommandStarting,
		port.CommandStateRunning:  exec.CommandRunning,
		port.CommandStateFinished: exec.CommandFinished,
	})
	execEndReasons = newExecEnum("end reason", map[port.EndReason]exec.EndReason{
		port.EndReasonExited:           exec.EndExited,
		port.EndReasonTimeout:          exec.EndTimeout,
		port.EndReasonCancelled:        exec.EndCancelled,
		port.EndReasonSandboxDestroyed: exec.EndSandboxDestroyed,
		port.EndReasonLost:             exec.EndLost,
	})
	execStreams = newExecEnum("stream", map[port.Stream]exec.Stream{
		port.StreamStdout: exec.Stdout,
		port.StreamStderr: exec.Stderr,
	})
	execMissingReasons = newExecEnum("missing reason", map[port.MissingReason]exec.MissingReason{
		port.MissingReasonAbsent:      exec.MissingAbsent,
		port.MissingReasonUnreadable:  exec.MissingUnreadable,
		port.MissingReasonUnavailable: exec.MissingUnavailable,
	})
	execNotStartedReasons = newExecEnum("step not-started reason", map[port.StepNotStartedReason]exec.NotStartedReason{
		port.StepNotStartedReasonSandboxSuspended:   exec.NotStartedSuspended,
		port.StepNotStartedReasonSandboxDestroyed:   exec.NotStartedDestroyed,
		port.StepNotStartedReasonCredentialsMissing: exec.NotStartedCredentials,
	})
	execDirReasons = newExecEnum("directory reason", map[port.DirReason]exec.DirReason{
		port.DirReasonInvalid: exec.DirInvalid,
		port.DirReasonMissing: exec.DirMissing,
		port.DirReasonSymlink: exec.DirSymlink,
		port.DirReasonOutside: exec.DirOutside,
		port.DirReasonService: exec.DirService,
	})
	execBadNameReasons = newExecEnum("bad-name reason", map[port.BadNameReason]exec.BadNameReason{
		port.BadNameReasonSyntax:   exec.NameSyntax,
		port.BadNameReasonReserved: exec.NameReserved,
	})
	execPrepareSteps = newExecEnum("prepare step", map[port.PrepareStep]exec.PrepareStep{
		port.PrepareStepTools:    exec.StepTools,
		port.PrepareStepDelivery: exec.StepDelivery,
	})
)

func toExecValue[P, E ~string](e execEnum[P, E], p P) (E, error) {
	x, ok := e.toExec[p]
	if !ok {
		return "", fmt.Errorf("%w: %s", port.ErrInvalidRequest, e.name)
	}
	return x, nil
}

// execConv converts exec's values to the port's and keeps the first value
// the port has no counterpart for.
type execConv struct{ err error }

func (c *execConv) fail(name string) {
	if c.err == nil {
		c.err = errors.New("flow exec adapter: exec returned an unknown " + name)
	}
}

func toPortExecValue[P, E ~string](c *execConv, e execEnum[P, E], x E) P {
	p, ok := e.toPort[x]
	if !ok {
		c.fail(e.name)
	}
	return p
}

func execResult[V any](c *execConv, v V) (V, error) {
	if c.err != nil {
		var zero V
		return zero, c.err
	}
	return v, nil
}

var execErrors = []struct{ exec, port error }{
	{exec.ErrInvalidRequest, port.ErrInvalidRequest},
	{exec.ErrNoSuchSandbox, port.ErrNoSuchSandbox},
	{exec.ErrSandboxDestroyed, port.ErrSandboxDestroyed},
	{exec.ErrDedicatedExists, port.ErrDedicatedExists},
	{exec.ErrNoSuchCommand, port.ErrNoSuchCommand},
	{exec.ErrNoSuchProject, port.ErrNoSuchProject},
	{exec.ErrIdempotencyConflict, port.ErrIdempotencyConflict},
	{exec.ErrBackendUnavailable, port.ErrBackendUnavailable},
	{exec.ErrNoQuota, port.ErrNoQuota},
	{exec.ErrCommandsRunning, port.ErrCommandsRunning},
	{exec.ErrImageUnusable, port.ErrImageUnusable},
	{exec.ErrFileNotFound, port.ErrFileNotFound},
	{exec.ErrPathNotAllowed, port.ErrPathNotAllowed},
	{exec.ErrSymlink, port.ErrSymlink},
}

// execError has a text of its own, none of exec's, and matches each of errs
// with errors.Is and errors.As.
type execError struct {
	text string
	errs []error
}

func (e *execError) Error() string { return e.text }

func (e *execError) Unwrap() []error { return e.errs }

// execCause is the cause a port.PrepareError carries: a fixed text with
// exec's error behind it.
type execCause struct{ err error }

func (e *execCause) Error() string { return "the sandbox backend did not finish the step" }

func (e *execCause) Unwrap() error { return e.err }

// execErr returns the error err of exec's operation op as the port's error
// of the same meaning, or as a failure of op; err stays in the chain. Dir of
// a rejected mount is kept only when it is mount, the directory the caller
// asked to mount.
func execErr(op string, err error, mount string) error {
	if err == nil {
		return nil
	}
	if typed := execTypedErr(err, mount); typed != nil {
		return &execError{text: typed.Error(), errs: []error{typed, err}}
	}
	for _, m := range execErrors {
		if errors.Is(err, m.exec) {
			return &execError{text: "exec " + op + ": " + m.port.Error(), errs: []error{m.port, err}}
		}
	}
	return &execError{text: "exec " + op + " failed", errs: []error{err}}
}

// execTypedErr returns the port's error for one of exec's errors that carry
// fields, or nil when err is none of them or a field has no counterpart.
func execTypedErr(err error, mount string) error {
	var notStarted *exec.NotStartedError
	var mountRejected *exec.MountRejectedError
	var prepare *exec.PrepareError
	var dir *exec.DirNotAllowedError
	var badName *exec.BadNameError
	switch {
	case errors.As(err, &notStarted):
		reason, ok := execNotStartedReasons.toPort[notStarted.Reason]
		if !ok {
			return port.ErrStepNotStarted
		}
		e := &port.StepNotStartedError{Reason: reason}
		var c execConv
		e.Missing = portMissing(&c, notStarted.Missing)
		if c.err != nil {
			return port.ErrStepNotStarted
		}
		return e
	case errors.As(err, &mountRejected):
		e := &port.MountRejectedError{}
		if mountRejected.Dir == mount {
			e.Dir = mount
		}
		return e
	case errors.As(err, &prepare):
		step, ok := execPrepareSteps.toPort[prepare.Step]
		if !ok {
			return port.ErrPrepareFailed
		}
		return &port.PrepareError{Step: step, Err: &execCause{err: prepare}}
	case errors.As(err, &dir):
		reason, ok := execDirReasons.toPort[dir.Reason]
		if !ok {
			return port.ErrDirNotAllowed
		}
		return &port.DirNotAllowedError{Dir: dir.Dir, Reason: reason}
	case errors.As(err, &badName):
		reason, ok := execBadNameReasons.toPort[badName.Reason]
		if !ok {
			return port.ErrBadName
		}
		return &port.BadNameError{Name: badName.Name, Reason: reason, Module: badName.Module}
	}
	return nil
}

func portMissing(c *execConv, in []exec.MissingCredential) []port.MissingCredential {
	if in == nil {
		return nil
	}
	out := make([]port.MissingCredential, len(in))
	for i, m := range in {
		out[i] = port.MissingCredential{Name: m.Name, Reason: toPortExecValue(c, execMissingReasons, m.Reason)}
	}
	return out
}

func (a *execAdapter) CheckDirectory(ctx context.Context, dir string) error {
	return execErr("check directory", a.files.CheckDirectory(ctx, dir), "")
}

func (a *execAdapter) CheckCredentialName(ctx context.Context, name string) error {
	return execErr("check credential name", a.credentials.CheckName(ctx, name), "")
}

func (a *execAdapter) CheckCredentials(ctx context.Context, names []string) ([]port.MissingCredential, error) {
	missing, err := a.credentials.Check(ctx, names)
	if err != nil {
		return nil, execErr("check credentials", err, "")
	}
	var c execConv
	return execResult(&c, portMissing(&c, missing))
}

func (a *execAdapter) CreateProjectSandbox(ctx context.Context, req port.ProjectSandboxRequest) (ids.SandboxID, error) {
	image := req.Image
	if image == "" {
		image = a.defaultImage
	}
	id, err := a.sandboxes.Create(ctx, exec.CreateRequest{
		Key:     req.Key,
		Project: req.Project,
		Kind:    exec.KindDedicated,
		Declaration: exec.Declaration{
			Image:  image,
			Mounts: []exec.Mount{{HostPath: req.Root}},
			Env:    maps.Clone(req.Env),
		},
	})
	return id, execErr("create project sandbox", err, req.Root)
}

func (a *execAdapter) ResumeProjectSandbox(ctx context.Context, project ids.ProjectID) error {
	return execErr("resume project sandbox", a.sandboxes.Resume(ctx, exec.DedicatedOf(project)), "")
}

func (a *execAdapter) SuspendProjectSandbox(ctx context.Context, project ids.ProjectID) error {
	return execErr("suspend project sandbox", a.sandboxes.Suspend(ctx, exec.DedicatedOf(project)), "")
}

func (a *execAdapter) DestroySandbox(ctx context.Context, id ids.SandboxID) error {
	return execErr("destroy sandbox", a.sandboxes.Destroy(ctx, id), "")
}

// DestroyProjectSandbox destroys each dedicated sandbox of project that exec
// lists with a valid record.
func (a *execAdapter) DestroyProjectSandbox(ctx context.Context, project ids.ProjectID) error {
	listed, err := a.sandboxes.List(ctx, exec.ListQuery{Project: project})
	if err != nil {
		return execErr("list project sandboxes", err, "")
	}
	for _, s := range listed {
		if s.Record != exec.RecordValid || s.Kind != exec.KindDedicated || s.Project != project {
			continue
		}
		if err := a.sandboxes.Destroy(ctx, s.ID); err != nil {
			return execErr("destroy project sandbox", err, "")
		}
	}
	return nil
}

// unknownStartReason is the reason of a start whose outcome exec does not
// know; exec's own text is not passed on.
func unknownStartReason(cause error) string {
	if errors.Is(cause, exec.ErrBackendUnavailable) {
		return port.ErrBackendUnavailable.Error()
	}
	return "the outcome of the start is not known"
}

func (a *execAdapter) StartStep(ctx context.Context, req port.StepRequest) (port.StepStart, error) {
	if req.Timeout <= 0 {
		return port.StepStart{}, fmt.Errorf("%w: step timeout", port.ErrInvalidRequest)
	}
	res, err := a.commands.Start(ctx, exec.StartRequest{
		Sandbox:     exec.DedicatedOf(req.Project),
		Key:         req.Key,
		Origin:      exec.OriginID(req.Origin),
		Argv:        append([]string{exec.ProgramBinDir + "/" + stepkit.ProgramName}, req.Args...),
		Dir:         req.Dir,
		Credentials: slices.Clone(req.Credentials),
		Timeout:     req.Timeout,
		MainClone:   req.MainClone,
	})
	if err != nil {
		return port.StepStart{}, execErr("start step", err, "")
	}
	var c execConv
	out := port.StepStart{Command: res.ID, State: toPortExecValue(&c, execCommandStates, res.State), Unknown: res.Unknown}
	if res.Unknown {
		out.UnknownReason = unknownStartReason(res.Cause)
	}
	return execResult(&c, out)
}

func (a *execAdapter) Command(ctx context.Context, id ids.CommandID) (port.CommandStatus, error) {
	info, err := a.commands.Get(ctx, id)
	if err != nil {
		return port.CommandStatus{}, execErr("read command", err, "")
	}
	return portCommandStatus(info)
}

func portCommandStatus(info exec.CommandInfo) (port.CommandStatus, error) {
	var c execConv
	out := port.CommandStatus{
		State:            toPortExecValue(&c, execCommandStates, info.State),
		ExitCode:         cloneValue(info.ExitCode),
		ConfirmedStarted: info.ConfirmedStarted,
		BackendReachable: info.BackendReachable,
		StartedAt:        cloneValue(info.StartedAt),
		FinishedAt:       cloneValue(info.FinishedAt),
	}
	if info.Reason != "" {
		out.Reason = toPortExecValue(&c, execEndReasons, info.Reason)
	}
	return execResult(&c, out)
}

func cloneValue[T int | time.Time](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func (a *execAdapter) ReadOutput(ctx context.Context, req port.OutputRequest) (port.OutputChunk, error) {
	stream, err := toExecValue(execStreams, req.Stream)
	if err != nil {
		return port.OutputChunk{}, err
	}
	if req.Limit <= 0 {
		return port.OutputChunk{}, fmt.Errorf("%w: output limit", port.ErrInvalidRequest)
	}
	info, err := a.commands.Get(ctx, req.Command)
	if err != nil {
		return port.OutputChunk{}, execErr("read output", err, "")
	}
	r, err := a.commands.ReadOutput(ctx, req.Command, stream, req.Offset, false)
	if err != nil {
		return port.OutputChunk{}, execErr("read output", err, "")
	}
	defer func() { _ = r.Close() }()
	out := port.OutputChunk{Next: req.Offset}
	for len(out.Data) < req.Limit {
		item, err := r.Next(ctx)
		if errors.Is(err, io.EOF) {
			out.End = info.State == exec.CommandFinished
			return out, nil
		}
		if err != nil {
			return port.OutputChunk{}, execErr("read output", err, "")
		}
		if item.Gap != nil {
			out.Gaps = true
			out.Next = item.Gap.To
			continue
		}
		data := item.Chunk.Data
		if room := req.Limit - len(out.Data); len(data) > room {
			data = data[:room]
		}
		out.Data = append(out.Data, data...)
		out.Next = item.Chunk.Offset + int64(len(data))
	}
	return out, nil
}

func (a *execAdapter) ReadFile(ctx context.Context, ref port.FileRef) ([]byte, error) {
	if ref.Project == "" {
		return nil, fmt.Errorf("%w: file project", port.ErrInvalidRequest)
	}
	data, err := a.files.ReadFile(ctx, exec.FileRef{Project: ref.Project, Path: ref.Path})
	if err != nil {
		return nil, execErr("read file", err, "")
	}
	return data, nil
}

func (a *execAdapter) WriteFile(ctx context.Context, ref port.FileRef, data []byte) error {
	if ref.Project == "" {
		return fmt.Errorf("%w: file project", port.ErrInvalidRequest)
	}
	return execErr("write file", a.files.WriteFile(ctx, exec.FileRef{Project: ref.Project, Path: ref.Path}, data), "")
}
