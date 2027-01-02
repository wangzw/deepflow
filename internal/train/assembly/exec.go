package assembly

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/stepkit"
	"github.com/wangzw/deepflow/internal/train/port"
)

// execAdapter implements port.Exec over exec's sandboxes, commands and credentials.
type execAdapter struct {
	sandboxes   exec.Sandboxes
	commands    exec.Commands
	credentials exec.Credentials
}

var _ port.Exec = (*execAdapter)(nil)

func newExecAdapter(s exec.Sandboxes, c exec.Commands, cr exec.Credentials) *execAdapter {
	return &execAdapter{sandboxes: s, commands: c, credentials: cr}
}

func (a *execAdapter) ResumeProjectSandbox(ctx context.Context, project ids.ProjectID) error {
	if err := a.sandboxes.Resume(ctx, exec.DedicatedOf(project)); err != nil {
		return execError("resume the project sandbox", err)
	}
	return nil
}

func (a *execAdapter) CheckCredentials(ctx context.Context, names []string) ([]string, error) {
	missing, err := a.credentials.Check(ctx, names)
	if err != nil {
		return nil, execError("check credentials", err)
	}
	var out []string
	for _, m := range missing {
		out = append(out, m.Name)
	}
	return out, nil
}

func (a *execAdapter) StartStep(ctx context.Context, req port.StepRequest) (port.StepStart, error) {
	res, err := a.commands.Start(ctx, exec.StartRequest{
		Sandbox:     exec.DedicatedOf(req.Project),
		Key:         req.Key,
		Origin:      exec.OriginID(req.Source),
		Argv:        append([]string{exec.ProgramBinDir + "/" + stepkit.ProgramName}, req.Args...),
		Dir:         req.WorkDir,
		Credentials: req.Credentials,
		Timeout:     req.Timeout,
		MainClone:   req.MainClone,
	})
	var notStarted *exec.NotStartedError
	switch {
	case errors.As(err, &notStarted) && notStarted.Reason == exec.NotStartedCredentials:
		names := make([]string, len(notStarted.Missing))
		for i, m := range notStarted.Missing {
			names[i] = m.Name
		}
		return port.StepStart{MissingCredentials: names}, nil
	case errors.As(err, &notStarted) && notStarted.Reason == exec.NotStartedSuspended:
		return port.StepStart{}, port.ErrSandboxSuspended
	case err != nil:
		return port.StepStart{}, execError("start a step", err)
	case res.Unknown:
		return port.StepStart{Command: res.ID, Unknown: true, UnknownReason: unknownReason(res.Cause)}, nil
	}
	return port.StepStart{Command: res.ID}, nil
}

func unknownReason(cause error) string {
	if cause == nil {
		return "unspecified"
	}
	return errclass.Of(cause, errclass.Named{Err: exec.ErrBackendUnavailable, Name: "backend-unreachable"})
}

func (a *execAdapter) Command(ctx context.Context, id ids.CommandID) (port.CommandStatus, error) {
	info, err := a.commands.Get(ctx, id)
	if err != nil {
		return port.CommandStatus{}, execError("get a command", err)
	}
	st := port.CommandStatus{
		State:            port.CommandRunning,
		ConfirmedStarted: info.ConfirmedStarted,
		BackendReachable: info.BackendReachable,
		StartedAt:        timeOf(info.StartedAt),
		EndedAt:          timeOf(info.FinishedAt),
	}
	if info.State != exec.CommandFinished {
		return st, nil
	}
	st.State = port.CommandEnded
	switch info.Reason {
	case exec.EndExited:
		st.EndReason = port.EndExited
	case exec.EndTimeout:
		st.EndReason = port.EndTimeout
	default:
		st.EndReason = port.EndLost
	}
	if info.ExitCode != nil {
		st.ExitCode = *info.ExitCode
	}
	return st, nil
}

func timeOf(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return *t
}

// ReadOutput returns the bytes of one chunk of the stream from the request's offset, at most Limit of them. The
// first read follows the command when the request says so; it is the only one that waits, so the call returns as
// soon as it has bytes. A gap ends the chunk, Next being the end of the gap.
func (a *execAdapter) ReadOutput(ctx context.Context, req port.OutputRequest) (port.OutputChunk, error) {
	if req.Limit <= 0 {
		return port.OutputChunk{}, errors.New("train exec: read output: limit is not positive")
	}
	finished := false
	if !req.Follow {
		info, err := a.commands.Get(ctx, req.Command)
		if err != nil {
			return port.OutputChunk{}, execError("read output", err)
		}
		finished = info.State == exec.CommandFinished
	}
	out := port.OutputChunk{Next: req.Offset}
	follow := req.Follow
	for len(out.Data) < req.Limit {
		done, err := a.readItem(ctx, req, follow, &out)
		if err != nil {
			return port.OutputChunk{}, err
		}
		if done {
			out.Ended = follow || finished
			break
		}
		follow = false
		if out.Next > req.Offset+int64(len(out.Data)) {
			break
		}
	}
	return out, nil
}

// readItem reads one item at out.Next into out. It reports true at the end of the saved output.
func (a *execAdapter) readItem(ctx context.Context, req port.OutputRequest, follow bool, out *port.OutputChunk) (bool, error) {
	r, err := a.commands.ReadOutput(ctx, req.Command, exec.Stream(req.Stream), out.Next, follow)
	if err != nil {
		return false, execError("read output", err)
	}
	defer func() { _ = r.Close() }()
	it, err := r.Next(ctx)
	switch {
	case errors.Is(err, io.EOF):
		return true, nil
	case err != nil:
		return false, execError("read output", err)
	case it.Gap != nil:
		out.Next = it.Gap.To
		return false, nil
	}
	data := it.Chunk.Data
	if room := req.Limit - len(out.Data); len(data) > room {
		data = data[:room]
	}
	out.Data = append(out.Data, data...)
	out.Next += int64(len(data))
	return false, nil
}

// execError translates an error of exec into the port's. The error of any other kind names op and nothing else, so
// no text of exec, its backend or a host path reaches a record, and unwraps to err.
func execError(op string, err error) error {
	var mount *exec.MountRejectedError
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	case errors.Is(err, exec.ErrBackendUnavailable):
		return port.ErrBackendUnreachable
	case errors.Is(err, exec.ErrNoQuota):
		return port.ErrNoCapacity
	case errors.As(err, &mount):
		return &port.MountRejectedError{Directory: mount.Dir}
	case errors.Is(err, exec.ErrNoSuchCommand):
		return port.ErrCommandNotFound
	}
	return &opError{text: "train exec: " + op + ": " + errclass.Of(err), cause: err}
}
