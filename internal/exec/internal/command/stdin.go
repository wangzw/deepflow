package command

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// stdinLocks serialises the writes and closes of each command; a command id stands in lockKey's key.
type stdinLocks struct {
	keyLocks
}

func (l *stdinLocks) command(ctx context.Context, tid tenant.ID, id ids.CommandID) (func(), error) {
	return l.lock(ctx, lockKey{tenant: tid, key: ids.IdempotencyKey(id)})
}

// WriteStdin writes data once to a running command's standard input, as exec.Commands.WriteStdin;
// writes and closes of one command run one at a time. An answer of the sandbox module before any byte
// is sent, or a backend the command's reading task found unreachable, is NotWritten with the reason;
// any other failure is WriteUnknown with its cause by class. A context without a tenant fails with an
// error matching tenant.ErrNoTenantInContext.
func (s *Service) WriteStdin(ctx context.Context, id ids.CommandID, data []byte) (exec.WriteOutcome, error) {
	tid, ok := tenant.FromContext(ctx)
	if !ok {
		return exec.NotWritten, fmt.Errorf("command: write stdin: %w", tenant.ErrNoTenantInContext)
	}
	if len(data) == 0 {
		return exec.NotWritten, fmt.Errorf("%w: nothing to write to the standard input of %s", exec.ErrInvalidRequest, id)
	}
	if s.isClosed() {
		return exec.NotWritten, errClosed
	}
	rec, err := s.records.Command(ctx, id)
	if err != nil {
		return exec.NotWritten, err
	}
	switch {
	case rec.State != exec.CommandRunning:
		return exec.NotWritten, fmt.Errorf("command: %s is %s: %w", id, rec.State, exec.ErrNotRunning)
	case !rec.KeepStdin:
		return exec.NotWritten, fmt.Errorf("command: %s does not keep its standard input open: %w", id, exec.ErrStdinClosed)
	}
	unlock, err := s.stdin.command(ctx, tid, id)
	if err != nil {
		return exec.NotWritten, err
	}
	defer unlock()
	if t := s.trackers.get(trackKey{tenant: tid, id: id}); t != nil && !t.isReachable() {
		return exec.NotWritten, fmt.Errorf("command: the sandbox module is unreachable, so %s is not written to: %w", id, exec.ErrBackendUnavailable)
	}
	n, err := s.sandboxes.WriteInput(ctx, rec.BackendCommandID, bytes.NewReader(data), false)
	switch {
	case err == nil && n == int64(len(data)):
		return exec.Written, nil
	case err == nil:
		return exec.WriteUnknown, fmt.Errorf("command: the sandbox module took %d of %d bytes for %s", n, len(data), id)
	case n == 0 && refusedBeforeWrite(err):
		return exec.NotWritten, s.writeRefused(ctx, rec, err)
	}
	s.logFailure(ctx, "writing standard input", id, err)
	return exec.WriteUnknown, fmt.Errorf("command: the write to %s broke off after %d of %d bytes: %w", id, n, len(data), callCause(ctx, err))
}

func refusedBeforeWrite(err error) bool {
	return errors.Is(err, sandbox.ErrStateConflict) || errors.Is(err, sandbox.ErrCommandNotFound) ||
		errors.Is(err, sandbox.ErrInvalidRequest)
}

// writeRefused words a write refused before any byte was sent; a state conflict is
// exec.ErrStdinClosed only when the sandbox module holds the command running.
func (s *Service) writeRefused(ctx context.Context, r Record, err error) error {
	switch {
	case errors.Is(err, sandbox.ErrInvalidRequest):
		s.logFailure(ctx, "writing standard input", r.ID, err)
		return fmt.Errorf("command: the sandbox module refused the write to %s: %s", r.ID, className(err))
	case errors.Is(err, sandbox.ErrStateConflict):
		if cmd, cerr := s.sandboxes.Command(ctx, r.BackendCommandID); cerr == nil && cmd.State == sandbox.CommandRunning {
			return fmt.Errorf("command: the standard input of %s is closed: %w", r.ID, exec.ErrStdinClosed)
		}
	}
	return fmt.Errorf("command: the sandbox module holds %s as not running: %w", r.ID, exec.ErrNotRunning)
}

// CloseStdin closes a running command's standard input after any write in progress, as
// exec.Commands.CloseStdin. A state conflict or a command the sandbox module does not hold is nil; any
// failure other than an unreachable backend is an error matching no sentinel. A context without a
// tenant fails with an error matching tenant.ErrNoTenantInContext.
func (s *Service) CloseStdin(ctx context.Context, id ids.CommandID) error {
	tid, ok := tenant.FromContext(ctx)
	if !ok {
		return fmt.Errorf("command: close stdin: %w", tenant.ErrNoTenantInContext)
	}
	if s.isClosed() {
		return errClosed
	}
	rec, err := s.records.Command(ctx, id)
	if err != nil {
		return err
	}
	switch {
	case rec.State == exec.CommandQueued || rec.State == exec.CommandStarting:
		return fmt.Errorf("command: %s is %s: %w", id, rec.State, exec.ErrNotRunning)
	case rec.State == exec.CommandFinished || !rec.KeepStdin:
		return nil
	}
	unlock, err := s.stdin.command(ctx, tid, id)
	if err != nil {
		return err
	}
	defer unlock()
	_, err = s.sandboxes.WriteInput(ctx, rec.BackendCommandID, nil, true)
	switch {
	case err == nil, errors.Is(err, sandbox.ErrStateConflict), errors.Is(err, sandbox.ErrCommandNotFound):
		return nil
	}
	s.logFailure(ctx, "closing standard input", id, err)
	return fmt.Errorf("command: closing the standard input of %s: %w", id, callCause(ctx, err))
}

func callCause(ctx context.Context, err error) error {
	if cerr := ctx.Err(); cerr != nil {
		return cerr
	}
	return cause(err)
}

func (t *tracker) isReachable() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.reachable
}
