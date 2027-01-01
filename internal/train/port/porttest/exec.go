// Package porttest provides programmable fakes of the train's ports. A fake
// has one function field per method; a method whose field is unset returns
// zero values and an error wrapping ErrNotScripted. Every call is recorded.
package porttest

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train/port"
)

// ErrNotScripted is returned, wrapped, by a method whose function field is
// unset.
var ErrNotScripted = errors.New("porttest: method not scripted")

// Call is one recorded call; Args are the arguments after ctx and, for
// methods that take one, after tx.
type Call struct {
	Method string
	Args   []any
}

type recorder struct {
	mu    sync.Mutex
	calls []Call
}

func (r *recorder) record(method string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, Call{Method: method, Args: args})
}

func (r *recorder) snapshot() []Call {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Call(nil), r.calls...)
}

func notScripted(method string) error {
	return fmt.Errorf("%w: %s", ErrNotScripted, method)
}

// Exec is a fake port.Exec. It is safe for concurrent use.
type Exec struct {
	ResumeProjectSandboxFunc func(ctx context.Context, project ids.ProjectID) error
	CheckCredentialsFunc     func(ctx context.Context, names []string) ([]string, error)
	StartStepFunc            func(ctx context.Context, req port.StepRequest) (port.StepStart, error)
	CommandFunc              func(ctx context.Context, id ids.CommandID) (port.CommandStatus, error)
	ReadOutputFunc           func(ctx context.Context, req port.OutputRequest) (port.OutputChunk, error)

	rec recorder
}

var _ port.Exec = (*Exec)(nil)

// Calls returns every call so far, in order.
func (e *Exec) Calls() []Call { return e.rec.snapshot() }

// ResumeProjectSandbox implements port.Exec.
func (e *Exec) ResumeProjectSandbox(ctx context.Context, project ids.ProjectID) error {
	e.rec.record("ResumeProjectSandbox", project)
	if e.ResumeProjectSandboxFunc == nil {
		return notScripted("ResumeProjectSandbox")
	}
	return e.ResumeProjectSandboxFunc(ctx, project)
}

// CheckCredentials implements port.Exec.
func (e *Exec) CheckCredentials(ctx context.Context, names []string) ([]string, error) {
	e.rec.record("CheckCredentials", names)
	if e.CheckCredentialsFunc == nil {
		return nil, notScripted("CheckCredentials")
	}
	return e.CheckCredentialsFunc(ctx, names)
}

// StartStep implements port.Exec.
func (e *Exec) StartStep(ctx context.Context, req port.StepRequest) (port.StepStart, error) {
	e.rec.record("StartStep", req)
	if e.StartStepFunc == nil {
		return port.StepStart{}, notScripted("StartStep")
	}
	return e.StartStepFunc(ctx, req)
}

// Command implements port.Exec.
func (e *Exec) Command(ctx context.Context, id ids.CommandID) (port.CommandStatus, error) {
	e.rec.record("Command", id)
	if e.CommandFunc == nil {
		return port.CommandStatus{}, notScripted("Command")
	}
	return e.CommandFunc(ctx, id)
}

// ReadOutput implements port.Exec.
func (e *Exec) ReadOutput(ctx context.Context, req port.OutputRequest) (port.OutputChunk, error) {
	e.rec.record("ReadOutput", req)
	if e.ReadOutputFunc == nil {
		return port.OutputChunk{}, notScripted("ReadOutput")
	}
	return e.ReadOutputFunc(ctx, req)
}
