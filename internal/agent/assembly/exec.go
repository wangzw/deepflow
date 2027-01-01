package assembly

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

const (
	labelSession = "session"
	labelProject = "project"
)

// execAdapter is port.Exec over exec. Its errors carry no text of exec's,
// which may name host paths.
type execAdapter struct {
	sandboxes exec.Sandboxes
	commands  exec.Commands
	files     exec.Files
	creds     exec.Credentials
}

var _ port.Exec = (*execAdapter)(nil)

func (a *execAdapter) DeclareEnv(ctx context.Context, names, prefixes []string) error {
	return execError("declare variables", a.creds.DeclareVariables(ctx, agent.ModuleName, names, prefixes))
}

func (a *execAdapter) CheckCredentials(ctx context.Context, names []string) ([]string, error) {
	missing, err := a.creds.Check(ctx, names)
	if err != nil {
		return nil, execError("check credentials", err)
	}
	return missingNames(missing), nil
}

func (a *execAdapter) CreateSandbox(ctx context.Context, spec port.SandboxSpec) (ids.SandboxID, error) {
	mounts := make([]exec.Mount, len(spec.Mounts))
	for i, m := range spec.Mounts {
		if m.Sandbox != "" && m.Sandbox != m.Host {
			return "", fmt.Errorf("%w: mount %d: exec mounts a directory at its host path", agent.ErrInvalidRequest, i)
		}
		mounts[i] = exec.Mount{HostPath: m.Host, ReadOnly: m.ReadOnly}
	}
	labels := map[string]string{labelSession: string(spec.Session)}
	if spec.Project != "" {
		labels[labelProject] = string(spec.Project)
	}
	id, err := a.sandboxes.Create(ctx, exec.CreateRequest{
		Key: spec.Key, Project: spec.Project, Kind: exec.KindSession, Labels: labels,
		Declaration: exec.Declaration{Image: spec.Image, Mounts: mounts, Env: spec.Env},
	})
	return id, sandboxError("create sandbox", err)
}

func (a *execAdapter) ResumeSandbox(ctx context.Context, id ids.SandboxID) error {
	return sandboxError("resume sandbox", a.sandboxes.Resume(ctx, exec.ByID(id)))
}

func (a *execAdapter) SuspendSandbox(ctx context.Context, id ids.SandboxID) error {
	err := a.sandboxes.Suspend(ctx, exec.ByID(id))
	if errors.Is(err, exec.ErrSandboxDestroyed) {
		return nil
	}
	return execError("suspend sandbox", err)
}

func (a *execAdapter) DestroySandbox(ctx context.Context, id ids.SandboxID) error {
	err := a.sandboxes.Destroy(ctx, id)
	if errors.Is(err, exec.ErrNoSuchSandbox) {
		return nil
	}
	return execError("destroy sandbox", err)
}

func (a *execAdapter) StartCommand(ctx context.Context, spec port.CommandSpec) (port.CommandStart, error) {
	res, err := a.commands.Start(ctx, exec.StartRequest{
		Sandbox: exec.ByID(spec.Sandbox), Key: spec.Key, Origin: exec.OriginID(spec.Run), Argv: spec.Args,
		Dir: spec.WorkDir, Env: spec.Env, Credentials: spec.Credentials, KeepStdin: spec.KeepStdinOpen,
	})
	notStarted, isNotStarted := errors.AsType[*exec.NotStartedError](err)
	switch {
	case isNotStarted && notStarted.Reason == exec.NotStartedCredentials:
		return port.CommandStart{}, &port.StartRefusedError{Reason: agent.NotStartedCredentialsMissing, Missing: missingNames(notStarted.Missing)}
	case isNotStarted, errors.Is(err, exec.ErrNoSuchSandbox):
		return port.CommandStart{}, &port.StartRefusedError{Reason: agent.NotStartedSandboxUnavailable}
	case err != nil:
		return port.CommandStart{}, execError("start command", err)
	case res.Unknown:
		return port.CommandStart{ID: res.ID, Unknown: true, Reason: "start outcome unknown: " + execClass(res.Cause)}, nil
	}
	return port.CommandStart{ID: res.ID}, nil
}

func (a *execAdapter) Command(ctx context.Context, id ids.CommandID) (port.CommandStatus, error) {
	info, err := a.commands.Get(ctx, id)
	if err != nil {
		return port.CommandStatus{}, execError("read command", err)
	}
	st := port.CommandStatus{State: port.CommandRunning, ExitCode: info.ExitCode, BackendReachable: info.BackendReachable}
	if info.LastOutputAt != nil {
		st.LastOutputAt = *info.LastOutputAt
	}
	if info.State != exec.CommandFinished {
		return st, nil
	}
	st.State = port.CommandEnded
	switch info.Reason {
	case exec.EndExited, exec.EndTimeout:
		st.EndReason = port.EndExited
	case exec.EndCancelled:
		st.EndReason = port.EndCancelled
	case exec.EndSandboxDestroyed:
		st.EndReason = port.EndSandboxDestroyed
	case exec.EndLost:
		st.EndReason, st.NeverConfirmedStarted = port.EndLost, !info.ConfirmedStarted
	default:
		return port.CommandStatus{}, errors.New("read command: unknown end reason")
	}
	return st, nil
}

// CommandActivity reads exec outside tx: exec has no read in the caller's
// transaction.
func (a *execAdapter) CommandActivity(ctx context.Context, _ *gorm.DB, cmds []ids.CommandID) (map[ids.CommandID]time.Time, error) {
	out := make(map[ids.CommandID]time.Time, len(cmds))
	for _, id := range cmds {
		info, err := a.commands.Get(ctx, id)
		switch {
		case errors.Is(err, exec.ErrNoSuchCommand):
		case err != nil:
			return nil, execError("read command activity", err)
		case info.LastOutputAt != nil:
			out[id] = *info.LastOutputAt
		}
	}
	return out, nil
}

func (a *execAdapter) OpenOutput(ctx context.Context, id ids.CommandID, stream agent.OutputStream, from int64, follow bool) (port.OutputReader, error) {
	rd, err := a.commands.ReadOutput(ctx, id, exec.Stream(stream), from, follow)
	if err != nil {
		return nil, execError("open output", err)
	}
	return outputReader{rd: rd}, nil
}

type outputReader struct{ rd exec.OutputReader }

func (r outputReader) Next(ctx context.Context) (agent.OutputItem, error) {
	it, err := r.rd.Next(ctx)
	switch {
	case errors.Is(err, io.EOF):
		return agent.OutputItem{}, io.EOF
	case err != nil:
		return agent.OutputItem{}, execError("read output", err)
	case it.Gap != nil:
		return agent.OutputItem{Gap: &agent.Gap{From: it.Gap.From, To: it.Gap.To}}, nil
	}
	return agent.OutputItem{Offset: it.Chunk.Offset, Data: it.Chunk.Data}, nil
}

func (r outputReader) Close() error { return execError("close output", r.rd.Close()) }

func (a *execAdapter) WriteInput(ctx context.Context, id ids.CommandID, data []byte) (port.InputResult, error) {
	outcome, err := a.commands.WriteStdin(ctx, id, data)
	res := port.InputUnknown
	switch outcome {
	case exec.Written:
		res = port.InputWritten
	case exec.NotWritten:
		res = port.InputNotWritten
	}
	return res, execError("write stdin", err)
}

func (a *execAdapter) CloseInput(ctx context.Context, id ids.CommandID) (port.InputResult, error) {
	err := a.commands.CloseStdin(ctx, id)
	switch {
	case err == nil:
		return port.InputWritten, nil
	case errors.Is(err, exec.ErrNotRunning), errors.Is(err, exec.ErrBackendUnavailable):
		return port.InputNotWritten, nil
	}
	return port.InputUnknown, execError("close stdin", err)
}

func (a *execAdapter) Cancel(ctx context.Context, id ids.CommandID) error {
	_, err := a.commands.Cancel(ctx, id)
	return execError("cancel command", err)
}

func (a *execAdapter) WriteFile(ctx context.Context, f port.FileRef, data []byte) error {
	return execError("write file", a.files.WriteFile(ctx, exec.FileRef(f), data))
}

func (a *execAdapter) ReadFile(ctx context.Context, f port.FileRef) ([]byte, error) {
	data, err := a.files.ReadFile(ctx, exec.FileRef(f))
	if err != nil {
		return nil, execError("read file", err)
	}
	return data, nil
}

func (a *execAdapter) ListDir(ctx context.Context, f port.FileRef) ([]port.DirEntry, error) {
	entries, err := a.files.ListDir(ctx, exec.FileRef(f))
	if err != nil {
		return nil, execError("list directory", err)
	}
	out := make([]port.DirEntry, len(entries))
	for i, e := range entries {
		out[i] = dirEntry(e)
	}
	return out, nil
}

func dirEntry(e exec.DirEntry) port.DirEntry {
	return port.DirEntry{Name: e.Name, Dir: e.Dir, Size: e.Size, ModTime: e.ModTime}
}

func missingNames(missing []exec.MissingCredential) []string {
	var names []string
	for _, m := range missing {
		names = append(names, m.Name)
	}
	return names
}

func sandboxError(op string, err error) error {
	mount, isMount := errors.AsType[*exec.MountRejectedError](err)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, exec.ErrNoQuota):
		return &port.StartRefusedError{Reason: agent.NotStartedNoCapacity}
	case errors.Is(err, exec.ErrImageUnusable):
		return &port.StartRefusedError{Reason: agent.NotStartedImageUnusable}
	case errors.Is(err, exec.ErrSandboxDestroyed), errors.Is(err, exec.ErrNoSuchProject):
		return &port.StartRefusedError{Reason: agent.NotStartedSandboxUnavailable}
	case isMount:
		return &port.MountRejectedError{Dir: mount.Dir}
	case errors.Is(err, exec.ErrPrepareFailed):
		return port.ErrBackendUnreachable
	}
	return execError(op, err)
}

func execError(op string, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, exec.ErrNoSuchCommand):
		return port.ErrUnknownCommand
	case errors.Is(err, exec.ErrNoSuchSandbox):
		return port.ErrUnknownSandbox
	case errors.Is(err, exec.ErrNoSuchProject):
		return port.ErrUnknownProject
	case errors.Is(err, exec.ErrFileNotFound):
		return port.ErrFileNotFound
	case errors.Is(err, exec.ErrBackendUnavailable):
		return port.ErrBackendUnreachable
	case errors.Is(err, exec.ErrInvalidRequest):
		return fmt.Errorf("%w: %s: exec refused the request", agent.ErrInvalidRequest, op)
	}
	return classed(op+": "+execClass(err), err)
}

var execClasses = []struct {
	err  error
	name string
}{
	{context.Canceled, "canceled"},
	{context.DeadlineExceeded, "deadline exceeded"},
	{tenant.ErrNoTenantInContext, "no tenant"},
	{exec.ErrBackendUnavailable, "backend unreachable"},
	{exec.ErrIdempotencyConflict, "idempotency key conflict"},
	{exec.ErrNotRunning, "command not running"},
	{exec.ErrStdinClosed, "stdin closed"},
	{exec.ErrCommandsRunning, "commands running"},
	{exec.ErrSandboxDestroyed, "sandbox destroyed"},
	{exec.ErrDedicatedExists, "dedicated sandbox exists"},
	{exec.ErrPathNotAllowed, "path not allowed"},
	{exec.ErrSymlink, "symbolic link in the path"},
	{exec.ErrPrepareFailed, "preparation failed"},
}

func execClass(err error) string {
	for _, c := range execClasses {
		if errors.Is(err, c.err) {
			return c.name
		}
	}
	return "unexpected error"
}

// classError shows a lower module's error as a fixed text, since sessions
// read agent's errors and the lower text may carry host paths or raw exec,
// ledger or database text; it still unwraps to the error.
type classError struct {
	text  string
	cause error
}

func (e *classError) Error() string { return e.text }

func (e *classError) Unwrap() error { return e.cause }

func classed(text string, err error) error {
	return &classError{text: text, cause: err}
}
