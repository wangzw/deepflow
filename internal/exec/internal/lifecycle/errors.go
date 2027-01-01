package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/credential/delivery"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// errBackendFailed is a failed call of the sandbox module that matches no exec sentinel; the call
// may be repeated.
var errBackendFailed = errors.New("lifecycle: the sandbox module call failed and may be repeated")

// causes are the errors backendError names in the log, matched in this order.
var causes = []struct {
	err  error
	name string
}{
	{context.Canceled, "context.Canceled"},
	{context.DeadlineExceeded, "context.DeadlineExceeded"},
	{sandbox.ErrSandboxNotFound, "sandbox.ErrSandboxNotFound"},
	{sandbox.ErrCommandNotFound, "sandbox.ErrCommandNotFound"},
	{sandbox.ErrStateConflict, "sandbox.ErrStateConflict"},
	{sandbox.ErrCommandsRunning, "sandbox.ErrCommandsRunning"},
	{sandbox.ErrSandboxBusy, "sandbox.ErrSandboxBusy"},
	{sandbox.ErrIdempotencyConflict, "sandbox.ErrIdempotencyConflict"},
	{sandbox.ErrQuotaExceeded, "sandbox.ErrQuotaExceeded"},
	{sandbox.ErrCapacityExceeded, "sandbox.ErrCapacityExceeded"},
	{sandbox.ErrImageNotAllowed, "sandbox.ErrImageNotAllowed"},
	{sandbox.ErrImageUnusable, "sandbox.ErrImageUnusable"},
	{sandbox.ErrMountNotAllowed, "sandbox.ErrMountNotAllowed"},
	{sandbox.ErrInvalidRequest, "sandbox.ErrInvalidRequest"},
	{sandbox.ErrFileNotFound, "sandbox.ErrFileNotFound"},
	{sandbox.ErrSupervisorUnavailable, "sandbox.ErrSupervisorUnavailable"},
	{sandbox.ErrRuntimeUnavailable, "sandbox.ErrRuntimeUnavailable"},
	{sandbox.ErrInvalidConfig, "sandbox.ErrInvalidConfig"},
}

func causeName(err error) string {
	for _, c := range causes {
		if errors.Is(err, c.err) {
			return c.name
		}
	}
	return "unknown"
}

// otherClasses are the errors of exec and of speed's credential modules that errorClass names
// after the sandbox module's, matched in this order.
var otherClasses = []struct {
	err  error
	name string
}{
	{errBackendFailed, "lifecycle.errBackendFailed"},
	{exec.ErrBackendUnavailable, "exec.ErrBackendUnavailable"},
	{exec.ErrNoSuchSandbox, "exec.ErrNoSuchSandbox"},
	{exec.ErrSandboxDestroyed, "exec.ErrSandboxDestroyed"},
	{exec.ErrInvalidRequest, "exec.ErrInvalidRequest"},
	{exec.ErrNoQuota, "exec.ErrNoQuota"},
	{exec.ErrCommandsRunning, "exec.ErrCommandsRunning"},
	{exec.ErrImageUnusable, "exec.ErrImageUnusable"},
	{exec.ErrMountRejected, "exec.ErrMountRejected"},
	{exec.ErrPrepareFailed, "exec.ErrPrepareFailed"},
	{delivery.ErrInvalidPlan, "delivery.ErrInvalidPlan"},
	{delivery.ErrUnsupported, "delivery.ErrUnsupported"},
	{delivery.ErrNotFound, "delivery.ErrNotFound"},
	{delivery.ErrNotRunning, "delivery.ErrNotRunning"},
	{delivery.ErrBusy, "delivery.ErrBusy"},
	{delivery.ErrGone, "delivery.ErrGone"},
	{credential.ErrNotFound, "credential.ErrNotFound"},
	{credential.ErrUnavailable, "credential.ErrUnavailable"},
	{credential.ErrNotPermitted, "credential.ErrNotPermitted"},
}

// errorClass names the class of err for the log: the sandbox module's sentinel it matches, else
// the exec or credential sentinel, else "unclassified". It never returns err's text, which may
// carry words of speed or a host path.
func errorClass(err error) string {
	if name := causeName(err); name != "unknown" {
		return name
	}
	for _, c := range otherClasses {
		if errors.Is(err, c.err) {
			return c.name
		}
	}
	return "unclassified"
}

// backendError returns exec's error for err, which the sandbox module answered to op on sandbox id
// (empty when the call concerns no one sandbox), and logs op, id, the cause that matched and, for a
// refused mount, the directory exec reports. Neither the returned error nor the log carries the
// sandbox module's text.
func (s *Service) backendError(ctx context.Context, op string, id ids.SandboxID, err error) error {
	if err == nil {
		return nil
	}
	out := s.classify(err)
	attrs := []slog.Attr{slog.String("op", op), slog.String("sandbox", string(id)), slog.String("cause", causeName(err))}
	var rejected *exec.MountRejectedError
	if errors.As(out, &rejected) && rejected.Dir != "" {
		attrs = append(attrs, slog.String("dir", rejected.Dir))
	}
	level := slog.LevelWarn
	if errors.Is(out, context.Canceled) || errors.Is(out, context.DeadlineExceeded) {
		level = slog.LevelInfo
	}
	log.FromContext(ctx).LogAttrs(ctx, level, "sandbox module call failed", attrs...)
	if id == "" {
		return fmt.Errorf("lifecycle: %s: %w", op, out)
	}
	return fmt.Errorf("lifecycle: %s sandbox %s: %w", op, id, out)
}

// classify returns the error exec reports for err. Context errors are matched first, so a caller
// whose context ended sees that whatever else the sandbox module wrapped.
func (s *Service) classify(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	case errors.Is(err, sandbox.ErrQuotaExceeded), errors.Is(err, sandbox.ErrCapacityExceeded):
		return exec.ErrNoQuota
	case errors.Is(err, sandbox.ErrImageNotAllowed), errors.Is(err, sandbox.ErrImageUnusable):
		return exec.ErrImageUnusable
	case errors.Is(err, sandbox.ErrMountNotAllowed):
		return s.mountRejected(err)
	case errors.Is(err, sandbox.ErrRuntimeUnavailable):
		return exec.ErrBackendUnavailable
	case errors.Is(err, sandbox.ErrCommandsRunning):
		return exec.ErrCommandsRunning
	default:
		return errBackendFailed
	}
}

// mountRejected names the host path of the refused mount: its Target, which equals the host path,
// or the program directory for the program mount.
func (s *Service) mountRejected(err error) *exec.MountRejectedError {
	var refused *sandbox.MountNotAllowedError
	switch {
	case !errors.As(err, &refused):
		return &exec.MountRejectedError{}
	case refused.Target == exec.ProgramDir:
		return &exec.MountRejectedError{Dir: s.cfg.ProgramDir}
	default:
		return &exec.MountRejectedError{Dir: refused.Target}
	}
}
