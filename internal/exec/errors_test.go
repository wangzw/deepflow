package exec_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/wangzw/deepflow/internal/exec"
)

func TestErrorsIsAs(t *testing.T) {
	sentinels := []error{
		exec.ErrInvalidRequest, exec.ErrNoSuchSandbox, exec.ErrSandboxDestroyed, exec.ErrDedicatedExists,
		exec.ErrNoSuchCommand, exec.ErrNoSuchProject, exec.ErrIdempotencyConflict, exec.ErrBackendUnavailable,
		exec.ErrNoQuota, exec.ErrCommandsRunning, exec.ErrImageUnusable, exec.ErrFileNotFound,
		exec.ErrPathNotAllowed, exec.ErrSymlink, exec.ErrNotRunning, exec.ErrStdinClosed,
		exec.ErrNotStarted, exec.ErrMountRejected, exec.ErrPrepareFailed, exec.ErrDirNotAllowed, exec.ErrBadName,
	}
	for i, a := range sentinels {
		for j, b := range sentinels {
			if (i == j) != errors.Is(a, b) {
				t.Errorf("sentinels %d (%v) and %d (%v): Is = %v", i, a, j, b, errors.Is(a, b))
			}
		}
	}

	t.Run("not started", func(t *testing.T) {
		err := fmt.Errorf("start: %w", &exec.NotStartedError{
			Reason:  exec.NotStartedCredentials,
			Missing: []exec.MissingCredential{{Name: "TOKEN", Reason: exec.MissingAbsent}},
		})
		var target *exec.NotStartedError
		if !errors.Is(err, exec.ErrNotStarted) || !errors.As(err, &target) || target.Reason != exec.NotStartedCredentials {
			t.Fatalf("got %v", err)
		}
		if errors.Is(err, exec.ErrMountRejected) {
			t.Fatal("matches another sentinel")
		}
	})
	t.Run("mount rejected", func(t *testing.T) {
		err := fmt.Errorf("create: %w", &exec.MountRejectedError{Dir: "/srv/p"})
		var target *exec.MountRejectedError
		if !errors.Is(err, exec.ErrMountRejected) || !errors.As(err, &target) || target.Dir != "/srv/p" {
			t.Fatalf("got %v", err)
		}
		if (&exec.MountRejectedError{}).Error() == "" {
			t.Fatal("empty message")
		}
	})
	t.Run("prepare", func(t *testing.T) {
		cause := fmt.Errorf("probe: %w", exec.ErrBackendUnavailable)
		err := fmt.Errorf("resume: %w", &exec.PrepareError{Step: exec.StepDelivery, Err: cause})
		var target *exec.PrepareError
		if !errors.Is(err, exec.ErrPrepareFailed) || !errors.Is(err, exec.ErrBackendUnavailable) ||
			!errors.As(err, &target) || target.Step != exec.StepDelivery {
			t.Fatalf("got %v", err)
		}
		if !errors.Is(errors.Unwrap(target), cause) {
			t.Fatal("Unwrap does not return the cause")
		}
		if !errors.Is(&exec.PrepareError{Step: exec.StepTools}, exec.ErrPrepareFailed) {
			t.Fatal("nil cause does not match")
		}
	})
	t.Run("dir not allowed", func(t *testing.T) {
		err := fmt.Errorf("check: %w", &exec.DirNotAllowedError{Dir: "/x", Reason: exec.DirOutside})
		var target *exec.DirNotAllowedError
		if !errors.Is(err, exec.ErrDirNotAllowed) || !errors.As(err, &target) || target.Reason != exec.DirOutside {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("bad name", func(t *testing.T) {
		err := fmt.Errorf("check: %w", &exec.BadNameError{Name: "A", Reason: exec.NameReserved, Module: "agent"})
		var target *exec.BadNameError
		if !errors.Is(err, exec.ErrBadName) || !errors.As(err, &target) || target.Module != "agent" {
			t.Fatalf("got %v", err)
		}
	})
}
