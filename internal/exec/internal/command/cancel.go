package command

import (
	"context"
	"errors"
	"fmt"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

var _ exec.Commands = (*Service)(nil)

var errStartUnsettled = errors.New("command: the start is not settled yet")

// Cancel ends or terminates a command, as exec.Commands.Cancel; a starting command is handled once a
// start request in flight for it returns. A queued command, or a relaunched one waiting behind its
// main clone's head, ends cancelled at once, never confirmed started; a command with a backend command
// id is cancelled in the sandbox module. A sandbox that is not running, or any failure other than an
// unreachable backend, is an error matching no sentinel. A context without a tenant fails with an
// error matching tenant.ErrNoTenantInContext.
func (s *Service) Cancel(ctx context.Context, id ids.CommandID) (exec.EndReason, error) {
	tid, ok := tenant.FromContext(ctx)
	if !ok {
		return "", fmt.Errorf("command: cancel: %w", tenant.ErrNoTenantInContext)
	}
	if s.isClosed() {
		return "", errClosed
	}
	rec, err := s.records.Command(ctx, id)
	if err != nil {
		return "", err
	}
	switch rec.State {
	case exec.CommandFinished:
		return rec.Reason, nil
	case exec.CommandRunning:
		return s.cancelBackend(ctx, rec)
	}
	unlock, err := s.keys.lock(ctx, lockKey{tenant: tid, key: rec.Key})
	if err != nil {
		return "", err
	}
	defer unlock()
	if rec, err = s.records.Command(ctx, id); err != nil {
		return "", err
	}
	switch {
	case rec.State == exec.CommandFinished:
		return rec.Reason, nil
	case rec.BackendCommandID != "":
		return s.cancelBackend(ctx, rec)
	case rec.State == exec.CommandQueued:
		return s.endCancelled(ctx, rec)
	}
	if why := s.lookups.pending(lookupKey{tenant: tid, id: id}); why != nil {
		return "", fmt.Errorf("command: cancel %s: %w", id, why)
	}
	if rec.MainClone != "" && s.queues.behindHead(queueKey{tenant: tid, clone: rec.MainClone}, id) {
		return s.endCancelled(ctx, rec)
	}
	return "", fmt.Errorf("command: cancel %s: %w", id, errStartUnsettled)
}

// cancelBackend asks the sandbox module to terminate the command; its tracker records the end.
func (s *Service) cancelBackend(ctx context.Context, r Record) (exec.EndReason, error) {
	if err := s.sandboxes.Cancel(ctx, r.BackendCommandID); err != nil {
		s.logFailure(ctx, "cancelling a command", r.ID, err)
		return "", fmt.Errorf("command: cancel %s: %w", r.ID, callCause(ctx, err))
	}
	return "", nil
}

// endCancelled ends r cancelled, never confirmed started. The caller holds r's key.
func (s *Service) endCancelled(ctx context.Context, r Record) (exec.EndReason, error) {
	_, err := s.records.UpdateCommand(ctx, r.ID, []exec.CommandState{r.State}, Update{
		State:            ptr(exec.CommandFinished),
		FinishedAt:       ptr(s.now()),
		Reason:           ptr(exec.EndCancelled),
		ConfirmedStarted: ptr(false),
	})
	if err != nil {
		return "", err
	}
	return exec.EndCancelled, nil
}

// behindHead reports whether id waits in k's queue behind its head.
func (qs *queues) behindHead(k queueKey, id ids.CommandID) bool {
	q := qs.of(k)
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.index(id) > 0
}
