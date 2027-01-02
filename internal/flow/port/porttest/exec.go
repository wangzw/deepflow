package porttest

import (
	"context"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Exec is a programmable port.Exec. CheckCredentialName is called without a
// tenant check.
type Exec struct {
	CheckDirectoryFunc        func(ctx context.Context, dir string) error
	CheckCredentialNameFunc   func(ctx context.Context, name string) error
	CheckCredentialsFunc      func(ctx context.Context, names []string) ([]port.MissingCredential, error)
	CreateProjectSandboxFunc  func(ctx context.Context, req port.ProjectSandboxRequest) (ids.SandboxID, error)
	ResumeProjectSandboxFunc  func(ctx context.Context, project ids.ProjectID) error
	SuspendProjectSandboxFunc func(ctx context.Context, project ids.ProjectID) error
	DestroySandboxFunc        func(ctx context.Context, id ids.SandboxID) error
	DestroyProjectSandboxFunc func(ctx context.Context, project ids.ProjectID) error
	StartStepFunc             func(ctx context.Context, req port.StepRequest) (port.StepStart, error)
	CommandFunc               func(ctx context.Context, id ids.CommandID) (port.CommandStatus, error)
	ReadOutputFunc            func(ctx context.Context, req port.OutputRequest) (port.OutputChunk, error)
	ReadFileFunc              func(ctx context.Context, ref port.FileRef) ([]byte, error)
	WriteFileFunc             func(ctx context.Context, ref port.FileRef, data []byte) error

	rec recorder
}

var _ port.Exec = (*Exec)(nil)

// Calls returns every call so far in order, failed ones included.
func (e *Exec) Calls() []Call { return e.rec.snapshot() }

// CheckDirectory implements port.Exec.
func (e *Exec) CheckDirectory(ctx context.Context, dir string) error {
	f := e.CheckDirectoryFunc
	if err := e.rec.enter(ctx, "CheckDirectory", nil, f != nil, dir); err != nil {
		return err
	}
	return f(ctx, dir)
}

// CheckCredentialName implements port.Exec.
func (e *Exec) CheckCredentialName(ctx context.Context, name string) error {
	f := e.CheckCredentialNameFunc
	if err := e.rec.enterAnyTenant("CheckCredentialName", f != nil, name); err != nil {
		return err
	}
	return f(ctx, name)
}

// CheckCredentials implements port.Exec.
func (e *Exec) CheckCredentials(ctx context.Context, names []string) ([]port.MissingCredential, error) {
	f := e.CheckCredentialsFunc
	if err := e.rec.enter(ctx, "CheckCredentials", nil, f != nil, names); err != nil {
		return nil, err
	}
	return f(ctx, names)
}

// CreateProjectSandbox implements port.Exec.
func (e *Exec) CreateProjectSandbox(ctx context.Context, req port.ProjectSandboxRequest) (ids.SandboxID, error) {
	f := e.CreateProjectSandboxFunc
	if err := e.rec.enter(ctx, "CreateProjectSandbox", nil, f != nil, req); err != nil {
		return "", err
	}
	return f(ctx, req)
}

// ResumeProjectSandbox implements port.Exec.
func (e *Exec) ResumeProjectSandbox(ctx context.Context, project ids.ProjectID) error {
	f := e.ResumeProjectSandboxFunc
	if err := e.rec.enter(ctx, "ResumeProjectSandbox", nil, f != nil, project); err != nil {
		return err
	}
	return f(ctx, project)
}

// SuspendProjectSandbox implements port.Exec.
func (e *Exec) SuspendProjectSandbox(ctx context.Context, project ids.ProjectID) error {
	f := e.SuspendProjectSandboxFunc
	if err := e.rec.enter(ctx, "SuspendProjectSandbox", nil, f != nil, project); err != nil {
		return err
	}
	return f(ctx, project)
}

// DestroySandbox implements port.Exec.
func (e *Exec) DestroySandbox(ctx context.Context, id ids.SandboxID) error {
	f := e.DestroySandboxFunc
	if err := e.rec.enter(ctx, "DestroySandbox", nil, f != nil, id); err != nil {
		return err
	}
	return f(ctx, id)
}

// StartStep implements port.Exec.
func (e *Exec) StartStep(ctx context.Context, req port.StepRequest) (port.StepStart, error) {
	f := e.StartStepFunc
	if err := e.rec.enter(ctx, "StartStep", nil, f != nil, req); err != nil {
		return port.StepStart{}, err
	}
	return f(ctx, req)
}

// Command implements port.Exec.
func (e *Exec) Command(ctx context.Context, id ids.CommandID) (port.CommandStatus, error) {
	f := e.CommandFunc
	if err := e.rec.enter(ctx, "Command", nil, f != nil, id); err != nil {
		return port.CommandStatus{}, err
	}
	return f(ctx, id)
}

// ReadOutput implements port.Exec.
func (e *Exec) ReadOutput(ctx context.Context, req port.OutputRequest) (port.OutputChunk, error) {
	f := e.ReadOutputFunc
	if err := e.rec.enter(ctx, "ReadOutput", nil, f != nil, req); err != nil {
		return port.OutputChunk{}, err
	}
	return f(ctx, req)
}

// ReadFile implements port.Exec.
func (e *Exec) ReadFile(ctx context.Context, ref port.FileRef) ([]byte, error) {
	f := e.ReadFileFunc
	if err := e.rec.enter(ctx, "ReadFile", nil, f != nil, ref); err != nil {
		return nil, err
	}
	return f(ctx, ref)
}

// WriteFile implements port.Exec.
func (e *Exec) WriteFile(ctx context.Context, ref port.FileRef, data []byte) error {
	f := e.WriteFileFunc
	if err := e.rec.enter(ctx, "WriteFile", nil, f != nil, ref, data); err != nil {
		return err
	}
	return f(ctx, ref, data)
}

// DestroyProjectSandbox implements port.Exec.
func (e *Exec) DestroyProjectSandbox(ctx context.Context, project ids.ProjectID) error {
	f := e.DestroyProjectSandboxFunc
	if err := e.rec.enter(ctx, "DestroyProjectSandbox", nil, f != nil, project); err != nil {
		return err
	}
	return f(ctx, project)
}
