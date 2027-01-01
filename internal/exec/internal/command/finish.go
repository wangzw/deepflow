package command

import (
	"context"
	"errors"
	"time"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/exec"
)

// verdict is the end of a command as the sandbox module gives it.
type verdict struct {
	reason     exec.EndReason
	exitCode   *int
	startedAt  *time.Time
	finishedAt time.Time
}

// watch records the end of t's command once both streams have ended or one cannot be read further. It
// returns when the service closes.
func (s *Service) watch(ctx context.Context, t *tracker) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.changed:
		}
		if !t.due() {
			continue
		}
		if v, ok := s.judge(ctx, t); ok {
			s.end(ctx, t, v)
			return
		}
	}
}

// due says whether both streams have ended or one cannot be read further.
func (t *tracker) due() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, how := range t.ended {
		if how == streamUnreadable {
			return true
		}
	}
	return len(t.ended) == len(streams)
}

// readAgain lets the streams that could not be read be read again and reports whether there was one.
func (t *tracker) readAgain() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	found := false
	for name, how := range t.ended {
		if how != streamUnreadable {
			continue
		}
		delete(t.ended, name)
		select {
		case t.again[name] <- struct{}{}:
		default:
		}
		found = true
	}
	return found
}

// judge asks the sandbox module for t's command until it has finished or is not there, and returns its
// end. A running answer lets the streams that could not be read be read again and returns false; with
// no such stream it asks again after RetryInterval. It returns false when ctx ends.
func (s *Service) judge(ctx context.Context, t *tracker) (verdict, bool) {
	for {
		cmd, err := s.sandboxes.Command(ctx, t.backendCommand)
		switch {
		case err == nil && cmd.State == sandbox.CommandFinished:
			return s.verdictOf(cmd), true
		case errors.Is(err, sandbox.ErrCommandNotFound):
			return s.notThere(ctx, t)
		case err == nil:
			if t.readAgain() {
				return verdict{}, false
			}
		case ctx.Err() == nil:
			s.logFailure(ctx, "asking for a command whose output stopped", t.key.id, err)
		}
		if !s.pause(ctx) {
			return verdict{}, false
		}
	}
}

// verdictOf returns the end of a finished command; a reason it does not know counts as lost.
func (s *Service) verdictOf(cmd sandbox.Command) verdict {
	v := verdict{reason: exec.EndLost, finishedAt: s.now()}
	if cmd.FinishedAt != nil {
		v.finishedAt = *cmd.FinishedAt
	}
	if !cmd.StartedAt.IsZero() {
		v.startedAt = ptr(cmd.StartedAt)
	}
	switch cmd.Reason {
	case sandbox.ReasonExited, sandbox.ReasonOOM:
		v.reason, v.exitCode = exec.EndExited, ptr(cmd.ExitCode)
	case sandbox.ReasonTimeout:
		v.reason, v.exitCode = exec.EndTimeout, ptr(cmd.ExitCode)
	case sandbox.ReasonCancelled:
		v.reason, v.exitCode = exec.EndCancelled, ptr(cmd.ExitCode)
	case sandbox.ReasonDestroyed:
		v.reason = exec.EndSandboxDestroyed
	}
	return v
}

// notThere is the end of a command the sandbox module says is not there: sandbox-destroyed when exec's
// record of its sandbox is destroyed, otherwise lost. It returns false when ctx ends first.
func (s *Service) notThere(ctx context.Context, t *tracker) (verdict, bool) {
	var sb Sandbox
	err := s.retry(ctx, "reading the sandbox of a command that is not there", t.key.id, func(c context.Context) (err error) {
		sb, err = s.records.Sandbox(c, t.sandbox)
		return err
	})
	if errors.Is(err, errClosed) {
		return verdict{}, false
	}
	v := verdict{reason: exec.EndLost, finishedAt: s.now()}
	if err == nil && sb.State == SandboxDestroyed {
		v.reason = exec.EndSandboxDestroyed
	}
	return v, true
}

// end records v as the end of t's command and only then finishes its streams; it then writes the last
// output time, moves the main clone's queue on and stops tracking the command. A record someone else
// has finished is taken as it is. When the service closes first, the streams are not finished.
func (s *Service) end(ctx context.Context, t *tracker, v verdict) {
	err := s.retry(ctx, "recording the end of a command", t.key.id, func(c context.Context) error {
		return s.recordEnd(c, t, v)
	})
	switch {
	case errors.Is(err, errClosed):
		return
	case err != nil && !errors.Is(err, ErrStateConflict):
		s.logFailure(ctx, "recording the end of a command", t.key.id, err)
	}
	s.changed.notify()
	t.setOver()
	t.tasks.Wait()
	s.touchLast(ctx, t)
	s.nextTurn(ctx, Record{ID: t.key.id, MainClone: t.mainClone})
	s.trackers.remove(t.key)
}

// recordEnd writes v to the record of t's command unless it has finished. A starting record that
// counts as started moves to running first, as any confirmed start does.
func (s *Service) recordEnd(ctx context.Context, t *tracker, v verdict) error {
	rec, err := s.records.Command(ctx, t.key.id)
	if err != nil || rec.State == exec.CommandFinished {
		return err
	}
	confirmed := v.reason != exec.EndLost || rec.ConfirmedStarted || t.isConfirmed()
	u := Update{
		ConfirmedStarted: ptr(confirmed),
		BackendSandboxID: ptr(t.backendSandbox),
		BackendCommandID: ptr(t.backendCommand),
	}
	if rec.StartedAt == nil && confirmed {
		u.StartedAt = v.startedAt
	}
	from := rec.State
	if from == exec.CommandStarting && confirmed {
		run := u
		run.State = ptr(exec.CommandRunning)
		_, err = s.records.UpdateCommand(ctx, t.key.id, []exec.CommandState{exec.CommandStarting}, run)
		if err != nil && !errors.Is(err, ErrStateConflict) {
			return err
		}
		from = exec.CommandRunning
	}
	u.State, u.Reason, u.ExitCode, u.FinishedAt = ptr(exec.CommandFinished), ptr(v.reason), v.exitCode, ptr(v.finishedAt)
	_, err = s.records.UpdateCommand(ctx, t.key.id, []exec.CommandState{from}, u)
	return err
}
