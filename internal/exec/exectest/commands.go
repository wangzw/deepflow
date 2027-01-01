package exectest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

type commandRec struct {
	req  exec.StartRequest
	info exec.CommandInfo
	// unknown is true while the outcome of the start request is not known.
	unknown bool
	streams map[exec.Stream]*stream

	stdin       [][]byte
	stdinClosed bool
	closes      int
	cancels     int
}

// CommandRecord is what the Fake holds about a command, for inspection.
type CommandRecord struct {
	Request exec.StartRequest
	Info    exec.CommandInfo
	// Unknown is true while the outcome of the start request is not known.
	Unknown bool
}

func cloneStart(r exec.StartRequest) exec.StartRequest {
	r.Argv = slices.Clone(r.Argv)
	r.Env = cloneMap(r.Env)
	r.Credentials = slices.Clone(r.Credentials)
	return r
}

func sameStart(a, b exec.StartRequest) bool {
	return a.Sandbox == b.Sandbox && a.Key == b.Key && a.Origin == b.Origin &&
		slices.Equal(a.Argv, b.Argv) && a.Dir == b.Dir && maps.Equal(a.Env, b.Env) &&
		slices.Equal(a.Credentials, b.Credentials) && a.KeepStdin == b.KeepStdin &&
		a.Timeout == b.Timeout && a.MainClone == b.MainClone
}

func (f *Fake) commandByID(id ids.CommandID) *commandRec {
	for _, c := range f.commands {
		if c.info.ID == id {
			return c
		}
	}
	return nil
}

// snapshot returns a copy of the command's info; the caller holds f.mu.
func (f *Fake) snapshot(c *commandRec) exec.CommandInfo {
	i := c.info
	i.Argv = slices.Clone(i.Argv)
	i.Env = cloneMap(i.Env)
	i.Credentials = slices.Clone(i.Credentials)
	i.StartedAt = cloneTime(i.StartedAt)
	i.FinishedAt = cloneTime(i.FinishedAt)
	i.ExitCode = cloneInt(i.ExitCode)
	i.LastOutputAt = cloneTime(i.LastOutputAt)
	i.Stdout = c.streams[exec.Stdout].info()
	i.Stderr = c.streams[exec.Stderr].info()
	i.Fetches = slices.Clone(i.Fetches)
	for k := range i.Fetches {
		i.Fetches[k].Names = slices.Clone(i.Fetches[k].Names)
		i.Fetches[k].Missing = slices.Clone(i.Fetches[k].Missing)
	}
	i.BackendReachable = !f.unreachable
	return i
}

func (f *Fake) result(c *commandRec) exec.StartResult {
	r := exec.StartResult{ID: c.info.ID, State: c.info.State, Unknown: c.unknown}
	if c.unknown {
		r.Cause = fmt.Errorf("%w: outcome of the start is not known", exec.ErrBackendUnavailable)
	}
	return r
}

// mainCloneBusy reports whether a command of the main clone is starting or running.
func (f *Fake) mainCloneBusy(clone string) bool {
	for _, c := range f.commands {
		if c.req.MainClone == clone && (c.info.State == exec.CommandStarting || c.info.State == exec.CommandRunning) {
			return true
		}
	}
	return false
}

func (f *Fake) markRunning(c *commandRec) {
	now := f.now()
	c.info.State = exec.CommandRunning
	c.info.ConfirmedStarted = true
	c.info.StartedAt = &now
	c.unknown = false
}

// finish ends a command and starts the next one queued behind it; the caller holds f.mu.
func (f *Fake) finish(c *commandRec, reason exec.EndReason, exit *int) {
	now := f.now()
	c.info.State = exec.CommandFinished
	c.info.Reason = reason
	c.info.ExitCode = exit
	c.info.FinishedAt = &now
	c.unknown = false
	if clone := c.req.MainClone; clone != "" && !f.mainCloneBusy(clone) {
		for _, n := range f.commands {
			if n.req.MainClone == clone && n.info.State == exec.CommandQueued {
				f.markRunning(n)
				break
			}
		}
	}
	f.notify()
}

// missing returns the named credentials that cannot be given, in the order given.
func (f *Fake) missing(names []string) []exec.MissingCredential {
	var out []exec.MissingCredential
	for _, n := range names {
		if r, ok := f.credentialReasons[n]; ok {
			out = append(out, exec.MissingCredential{Name: n, Reason: r})
		}
	}
	return out
}

type commandsView struct{ f *Fake }

func (v commandsView) Start(_ context.Context, r exec.StartRequest) (exec.StartResult, error) {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := r.Validate(); err != nil {
		f.calls = append(f.calls, MethodStart)
		return exec.StartResult{}, err
	}
	if err := f.enter(MethodStart); err != nil {
		return exec.StartResult{}, err
	}
	for _, c := range f.commands {
		if c.req.Key != r.Key {
			continue
		}
		if !sameStart(c.req, r) {
			return exec.StartResult{}, fmt.Errorf("%w: command key %s", exec.ErrIdempotencyConflict, r.Key)
		}
		return f.result(c), nil
	}
	s, err := f.resolve(r.Sandbox)
	if err != nil {
		return exec.StartResult{}, err
	}
	switch s.state {
	case exec.SandboxDestroyed:
		return exec.StartResult{}, &exec.NotStartedError{Reason: exec.NotStartedDestroyed}
	case exec.SandboxSuspended:
		return exec.StartResult{}, &exec.NotStartedError{Reason: exec.NotStartedSuspended}
	}
	if m := f.missing(r.Credentials); len(m) > 0 {
		return exec.StartResult{}, &exec.NotStartedError{Reason: exec.NotStartedCredentials, Missing: m}
	}
	c := &commandRec{
		req: cloneStart(r),
		info: exec.CommandInfo{
			ID:          ids.New[ids.CommandID](),
			Sandbox:     s.id,
			Project:     s.req.Project,
			Key:         r.Key,
			Origin:      r.Origin,
			Argv:        slices.Clone(r.Argv),
			Dir:         r.Dir,
			Env:         cloneMap(r.Env),
			Credentials: slices.Clone(r.Credentials),
			KeepStdin:   r.KeepStdin,
			Timeout:     r.Timeout,
			MainClone:   r.MainClone,
			CreatedAt:   f.now(),
		},
		streams: map[exec.Stream]*stream{exec.Stdout: {}, exec.Stderr: {}},
	}
	if len(r.Credentials) > 0 {
		c.info.Fetches = []exec.CredentialFetch{{At: f.now(), Names: slices.Clone(r.Credentials), OK: true}}
	}
	switch {
	case r.MainClone != "" && f.mainCloneBusy(r.MainClone):
		c.info.State = exec.CommandQueued
	case f.nextStartUnkn > 0:
		f.nextStartUnkn--
		c.info.State = exec.CommandStarting
		c.unknown = true
	default:
		f.markRunning(c)
	}
	f.commands = append(f.commands, c)
	f.notify()
	return f.result(c), nil
}

func (v commandsView) Get(_ context.Context, id ids.CommandID) (exec.CommandInfo, error) {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodGet); err != nil {
		return exec.CommandInfo{}, err
	}
	c := f.commandByID(id)
	if c == nil {
		return exec.CommandInfo{}, fmt.Errorf("%w: %s", exec.ErrNoSuchCommand, id)
	}
	return f.snapshot(c), nil
}

func (v commandsView) List(_ context.Context, sandbox exec.SandboxRef, q exec.CommandQuery) ([]exec.CommandInfo, error) {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := errors.Join(sandbox.Validate(), q.Validate()); err != nil {
		f.calls = append(f.calls, MethodListCommands)
		return nil, fmt.Errorf("%w: %w", exec.ErrInvalidRequest, err)
	}
	if err := f.enter(MethodListCommands); err != nil {
		return nil, err
	}
	s, err := f.resolve(sandbox)
	if err != nil {
		return nil, err
	}
	afterSeen := q.After == ""
	var out []exec.CommandInfo
	for _, c := range f.commands {
		if c.info.Sandbox != s.id {
			continue
		}
		if !afterSeen {
			afterSeen = c.info.ID == q.After
			continue
		}
		if q.State != "" && c.info.State != q.State {
			continue
		}
		if q.Limit > 0 && len(out) == q.Limit {
			break
		}
		out = append(out, f.snapshot(c))
	}
	if !afterSeen {
		return nil, fmt.Errorf("%w: After %s is not a command of the sandbox", exec.ErrInvalidRequest, q.After)
	}
	return out, nil
}

func (v commandsView) WriteStdin(_ context.Context, id ids.CommandID, data []byte) (exec.WriteOutcome, error) {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodWriteStdin); err != nil {
		for _, known := range []error{exec.ErrNoSuchCommand, exec.ErrNotRunning, exec.ErrStdinClosed, exec.ErrBackendUnavailable, exec.ErrInvalidRequest} {
			if errors.Is(err, known) {
				return exec.NotWritten, err
			}
		}
		return exec.WriteUnknown, err
	}
	if len(data) == 0 {
		return exec.NotWritten, fmt.Errorf("%w: empty data", exec.ErrInvalidRequest)
	}
	c := f.commandByID(id)
	switch {
	case c == nil:
		return exec.NotWritten, fmt.Errorf("%w: %s", exec.ErrNoSuchCommand, id)
	case c.info.State != exec.CommandRunning:
		return exec.NotWritten, fmt.Errorf("%w: %s is %s", exec.ErrNotRunning, id, c.info.State)
	case f.unreachable:
		return exec.NotWritten, exec.ErrBackendUnavailable
	case !c.req.KeepStdin || c.stdinClosed:
		return exec.NotWritten, fmt.Errorf("%w: %s", exec.ErrStdinClosed, id)
	}
	c.stdin = append(c.stdin, bytes.Clone(data))
	return exec.Written, nil
}

func (v commandsView) CloseStdin(_ context.Context, id ids.CommandID) error {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodCloseStdin); err != nil {
		return err
	}
	c := f.commandByID(id)
	switch {
	case c == nil:
		return fmt.Errorf("%w: %s", exec.ErrNoSuchCommand, id)
	case c.info.State == exec.CommandFinished:
		return nil
	case c.info.State != exec.CommandRunning:
		return fmt.Errorf("%w: %s is %s", exec.ErrNotRunning, id, c.info.State)
	case f.unreachable:
		return exec.ErrBackendUnavailable
	}
	if c.req.KeepStdin && !c.stdinClosed {
		c.stdinClosed = true
		c.closes++
	}
	return nil
}

func (v commandsView) Cancel(_ context.Context, id ids.CommandID) (exec.EndReason, error) {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodCancel); err != nil {
		return "", err
	}
	c := f.commandByID(id)
	switch {
	case c == nil:
		return "", fmt.Errorf("%w: %s", exec.ErrNoSuchCommand, id)
	case c.info.State == exec.CommandFinished:
		return c.info.Reason, nil
	case c.info.State == exec.CommandQueued:
		f.finish(c, exec.EndCancelled, nil)
		return exec.EndCancelled, nil
	case f.unreachable:
		return "", exec.ErrBackendUnavailable
	}
	c.cancels++
	return "", nil
}

// Finish ends a starting or running command as exited with the exit code.
func (f *Fake) Finish(id ids.CommandID, exitCode int) error {
	return f.end(id, exec.EndExited, &exitCode)
}

// End ends a starting or running command with the reason and no exit code.
func (f *Fake) End(id ids.CommandID, reason exec.EndReason) error {
	return f.end(id, reason, nil)
}

// EndWithCode ends a starting or running command with the reason and the exit code the backend gave.
func (f *Fake) EndWithCode(id ids.CommandID, reason exec.EndReason, exitCode int) error {
	return f.end(id, reason, &exitCode)
}

func (f *Fake) end(id ids.CommandID, reason exec.EndReason, exit *int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.commandByID(id)
	if c == nil {
		return fmt.Errorf("%w: %s", errUnknownID, id)
	}
	if c.info.State != exec.CommandStarting && c.info.State != exec.CommandRunning {
		return fmt.Errorf("exectest: command %s is %s", id, c.info.State)
	}
	f.finish(c, reason, exit)
	return nil
}

// ResolveUnknown settles a start whose outcome was unknown: started confirms it, otherwise the command
// ends lost and stays marked as never started.
func (f *Fake) ResolveUnknown(id ids.CommandID, started bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.commandByID(id)
	if c == nil {
		return fmt.Errorf("%w: %s", errUnknownID, id)
	}
	if !c.unknown {
		return fmt.Errorf("exectest: the start of command %s is not unknown", id)
	}
	if started {
		f.markRunning(c)
		f.notify()
		return nil
	}
	f.finish(c, exec.EndLost, nil)
	return nil
}

// CommandRecord returns what the Fake holds about a command.
func (f *Fake) CommandRecord(id ids.CommandID) (CommandRecord, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.commandByID(id)
	if c == nil {
		return CommandRecord{}, false
	}
	return f.commandRecord(c), true
}

// CommandRecords returns every command in creation order.
func (f *Fake) CommandRecords() []CommandRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]CommandRecord, len(f.commands))
	for i, c := range f.commands {
		out[i] = f.commandRecord(c)
	}
	return out
}

func (f *Fake) commandRecord(c *commandRec) CommandRecord {
	return CommandRecord{Request: cloneStart(c.req), Info: f.snapshot(c), Unknown: c.unknown}
}

// StdinWrites returns the data written to the command's standard input, in order.
func (f *Fake) StdinWrites(id ids.CommandID) [][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.commandByID(id)
	if c == nil {
		return nil
	}
	out := make([][]byte, len(c.stdin))
	for i, d := range c.stdin {
		out[i] = bytes.Clone(d)
	}
	return out
}

// StdinCloses returns how often the command's standard input was closed by CloseStdin (zero or one).
func (f *Fake) StdinCloses(id ids.CommandID) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c := f.commandByID(id); c != nil {
		return c.closes
	}
	return 0
}

// CancelRequests returns how many Cancel calls asked a starting or running command to terminate.
func (f *Fake) CancelRequests(id ids.CommandID) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c := f.commandByID(id); c != nil {
		return c.cancels
	}
	return 0
}
