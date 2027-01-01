package sandboxfake

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"slices"
	"strconv"

	"github.com/vislake/speed/pkg/sandbox"
)

type command struct {
	cmd         sandbox.Command
	sandbox     *box
	started     bool
	noTimeout   bool
	stdin       bytes.Buffer
	stdinClosed bool
	streams     map[sandbox.Stream]*stream
}

func (c *command) hasTTY() bool { return c.cmd.TTY != nil }

func cloneCommand(c sandbox.Command) sandbox.Command {
	c.Argv = slices.Clone(c.Argv)
	if c.TTY != nil {
		t := *c.TTY
		c.TTY = &t
	}
	if c.FinishedAt != nil {
		t := *c.FinishedAt
		c.FinishedAt = &t
	}
	return c
}

// visible returns the command the caller can see: one whose sandbox is
// destroyed does not exist. The caller holds f.mu.
func (f *Fake) visible(id string) *command {
	c, ok := f.commands[id]
	if !ok || c.sandbox.destroyed {
		return nil
	}
	return c
}

// finish ends a running command. The caller holds f.mu.
func (f *Fake) finish(c *command, reason sandbox.Reason, exit int) {
	if c.cmd.State == sandbox.CommandFinished {
		return
	}
	now := f.now()
	c.cmd.State = sandbox.CommandFinished
	c.cmd.Reason = reason
	c.cmd.ExitCode = exit
	c.cmd.FinishedAt = &now
	c.stdinClosed = true
	f.broadcast()
}

func sameSpec(c *command, s sandbox.CommandSpec) bool {
	if c.noTimeout != s.NoTimeout || c.cmd.Dir != s.Dir || c.cmd.Timeout != s.Timeout || c.cmd.Stdin != s.Stdin || c.cmd.NoOutput != s.NoOutput {
		return false
	}
	if !slices.Equal(c.cmd.Argv, s.Argv) {
		return false
	}
	if (c.cmd.TTY == nil) != (s.TTY == nil) {
		return false
	}
	return c.cmd.TTY == nil || *c.cmd.TTY == *s.TTY
}

// Run starts a command in a running sandbox. NoTimeout together with a
// non-zero Timeout is an ErrInvalidRequest; under NoTimeout the command's
// Timeout is 0. A command under the same key with the same Argv, Dir,
// Timeout, NoTimeout, Stdin, TTY and NoOutput is returned again (no timeout
// and NoTimeout are different commands); any other content is an
// ErrIdempotencyConflict (Env is not compared). While the backend is unreachable the command is recorded but not
// started, and it is returned with an error wrapping ErrRuntimeUnavailable.
// NoTimeout together with a non-zero Timeout is an ErrInvalidRequest.
func (f *Fake) Run(_ context.Context, id string, spec sandbox.CommandSpec) (sandbox.Command, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodRun); err != nil {
		return sandbox.Command{}, err
	}
	if spec.NoTimeout && spec.Timeout != 0 {
		return sandbox.Command{}, fmt.Errorf("sandboxfake: NoTimeout with a timeout: %w", sandbox.ErrInvalidRequest)
	}
	b := f.live(id)
	if b == nil {
		return sandbox.Command{}, sandbox.ErrSandboxNotFound
	}
	if b.sb.State != sandbox.StateRunning {
		return sandbox.Command{}, fmt.Errorf("sandboxfake: sandbox %s is %s: %w", id, b.sb.State, sandbox.ErrStateConflict)
	}
	if spec.NoTimeout && spec.Timeout != 0 {
		return sandbox.Command{}, fmt.Errorf("sandboxfake: timeout %s is given together with no-timeout: %w", spec.Timeout, sandbox.ErrInvalidRequest)
	}
	if spec.IdempotencyKey != "" {
		for _, cid := range b.cmdIDs {
			c := f.commands[cid]
			if c.cmd.IdempotencyKey != spec.IdempotencyKey {
				continue
			}
			if !sameSpec(c, spec) {
				return sandbox.Command{}, fmt.Errorf("sandboxfake: key %q: %w", spec.IdempotencyKey, sandbox.ErrIdempotencyConflict)
			}
			if err := f.backendErr(); err != nil {
				return cloneCommand(c.cmd), err
			}
			c.started = true
			return cloneCommand(c.cmd), nil
		}
	}
	if len(spec.Argv) == 0 {
		return sandbox.Command{}, fmt.Errorf("sandboxfake: argv is empty: %w", sandbox.ErrInvalidRequest)
	}
	f.nextID++
	c := &command{
		sandbox:   b,
		noTimeout: spec.NoTimeout,
		streams:   map[sandbox.Stream]*stream{sandbox.Stdout: {}, sandbox.Stderr: {}},
		cmd: sandbox.Command{
			ID:             "cmd-" + strconv.Itoa(f.nextID),
			SandboxID:      id,
			IdempotencyKey: spec.IdempotencyKey,
			Argv:           slices.Clone(spec.Argv),
			Dir:            spec.Dir,
			Timeout:        spec.Timeout,
			Stdin:          spec.Stdin,
			State:          sandbox.CommandRunning,
			NoOutput:       spec.NoOutput,
			StartedAt:      f.now(),
		},
	}
	if spec.TTY != nil {
		t := *spec.TTY
		c.cmd.TTY = &t
	}
	if spec.NoOutput {
		for _, s := range c.streams {
			s.discard = true
		}
	}
	f.commands[c.cmd.ID] = c
	b.cmdIDs = append(b.cmdIDs, c.cmd.ID)
	if err := f.backendErr(); err != nil {
		return cloneCommand(c.cmd), err
	}
	c.started = true
	return cloneCommand(c.cmd), nil
}

// Command returns the command; one whose sandbox is destroyed is
// ErrCommandNotFound. It answers from stored rows when the backend is
// unreachable.
func (f *Fake) Command(_ context.Context, commandID string) (sandbox.Command, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodCommand); err != nil {
		return sandbox.Command{}, err
	}
	c := f.visible(commandID)
	if c == nil {
		return sandbox.Command{}, sandbox.ErrCommandNotFound
	}
	return cloneCommand(c.cmd), nil
}

// Commands lists the sandbox's commands in start order. A non-empty
// IdempotencyKey selects only the command holding that key, none when no
// command holds it, combined with State, Limit and After; it never starts a
// command.
func (f *Fake) Commands(_ context.Context, id string, q sandbox.CommandQuery) ([]sandbox.Command, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodCommands); err != nil {
		return nil, err
	}
	b := f.live(id)
	if b == nil {
		return nil, sandbox.ErrSandboxNotFound
	}
	var out []sandbox.Command
	after := q.After == ""
	for _, cid := range b.cmdIDs {
		if !after {
			after = cid == q.After
			continue
		}
		c := f.commands[cid]
		if q.IdempotencyKey != "" && c.cmd.IdempotencyKey != q.IdempotencyKey {
			continue
		}
		if q.State != "" && c.cmd.State != q.State {
			continue
		}
		if q.IdempotencyKey != "" && c.cmd.IdempotencyKey != q.IdempotencyKey {
			continue
		}
		if q.Limit > 0 && len(out) >= q.Limit {
			break
		}
		out = append(out, cloneCommand(c.cmd))
	}
	return out, nil
}

// writeBreak is a WriteInput that stops after a number of bytes with an error.
type writeBreak struct {
	after int64
	err   error
}

// BreakNextWrite makes the next WriteInput that its checks let through write
// at most the first n bytes of its data, leave the input open and return the
// number of bytes written with err, as speed answers when the write breaks off
// part way. Several breaks queue up in order.
func (f *Fake) BreakNextWrite(n int64, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.breaks = append(f.breaks, writeBreak{after: n, err: err})
}

// WriteInput appends the bytes of r to the command's standard input. A
// command that is finished, has no standard input or whose input is closed is
// an ErrStateConflict. It returns when ctx ends even if r blocks. A break
// queued by BreakNextWrite applies once these checks pass.
func (f *Fake) WriteInput(ctx context.Context, commandID string, r io.Reader, closeAfter bool) (int64, error) {
	f.mu.Lock()
	if err := f.enter(MethodWriteInput); err != nil {
		f.mu.Unlock()
		return 0, err
	}
	c := f.visible(commandID)
	if c == nil {
		f.mu.Unlock()
		return 0, sandbox.ErrCommandNotFound
	}
	if err := f.backendErr(); err != nil {
		f.mu.Unlock()
		return 0, err
	}
	if c.cmd.State != sandbox.CommandRunning || !c.cmd.Stdin || c.stdinClosed {
		f.mu.Unlock()
		return 0, fmt.Errorf("sandboxfake: command %s does not take input: %w", commandID, sandbox.ErrStateConflict)
	}
	f.mu.Unlock()

	var data []byte
	if r != nil {
		type result struct {
			data []byte
			err  error
		}
		done := make(chan result, 1)
		go func() {
			d, err := io.ReadAll(r)
			done <- result{d, err}
		}()
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case res := <-done:
			if res.err != nil {
				return 0, res.err
			}
			data = res.data
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if c.cmd.State != sandbox.CommandRunning || c.stdinClosed {
		return 0, fmt.Errorf("sandboxfake: command %s does not take input: %w", commandID, sandbox.ErrStateConflict)
	}
	if len(f.breaks) > 0 {
		b := f.breaks[0]
		f.breaks = f.breaks[1:]
		n := min(b.after, int64(len(data)))
		c.stdin.Write(data[:n])
		return n, b.err
	}
	c.stdin.Write(data)
	if closeAfter {
		c.stdinClosed = true
	}
	return int64(len(data)), nil
}

// Cancel ends a running command as cancelled at once. It does nothing for a
// finished one, whatever the state of its sandbox; an unfinished one in a
// sandbox that is not running is an ErrStateConflict, as speed answers. A
// command that never started ends cancelled even while the backend is
// unreachable.
func (f *Fake) Cancel(_ context.Context, commandID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodCancel); err != nil {
		return err
	}
	c := f.visible(commandID)
	if c == nil {
		return sandbox.ErrCommandNotFound
	}
	if c.cmd.State == sandbox.CommandFinished {
		return nil
	}
	if c.sandbox.sb.State != sandbox.StateRunning {
		return fmt.Errorf("sandboxfake: sandbox %s is %s: %w", c.sandbox.sb.ID, c.sandbox.sb.State, sandbox.ErrStateConflict)
	}
	if c.started {
		if err := f.backendErr(); err != nil {
			return err
		}
	}
	f.finish(c, sandbox.ReasonCancelled, 0)
	return nil
}

// Exit ends a running command as exited with the exit code.
func (f *Fake) Exit(commandID string, exitCode int) error {
	return f.end(commandID, sandbox.ReasonExited, exitCode)
}

// Timeout ends a running command as timeout.
func (f *Fake) Timeout(commandID string) error {
	return f.end(commandID, sandbox.ReasonTimeout, 0)
}

func (f *Fake) end(commandID string, reason sandbox.Reason, exit int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.visible(commandID)
	if c == nil {
		return sandbox.ErrCommandNotFound
	}
	f.finish(c, reason, exit)
	return nil
}

// ExpireStartGrace ends every command that never started as lost, as speed
// does once the start grace of a command has passed. It returns their number.
func (f *Fake) ExpireStartGrace() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.commands {
		if !c.started && c.cmd.State == sandbox.CommandRunning && !c.sandbox.destroyed {
			f.finish(c, sandbox.ReasonLost, 0)
			n++
		}
	}
	return n
}

// Input returns what has been written to the command's standard input and
// whether it is closed.
func (f *Fake) Input(commandID string) ([]byte, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.visible(commandID)
	if c == nil {
		return nil, false, sandbox.ErrCommandNotFound
	}
	return slices.Clone(c.stdin.Bytes()), c.stdinClosed, nil
}
