package port

import (
	"errors"
	"testing"
	"time"
)

func TestPortErrorsDistinct(t *testing.T) {
	t.Parallel()
	retryAt := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	sentinels := []error{
		ErrTokenInvalid, ErrRateLimited, ErrUnreachable, ErrUnknownResult, ErrNotFound, ErrRejected, ErrMismatch,
		ErrNotApplied, ErrBackendUnreachable, ErrNoCapacity, ErrSandboxSuspended, ErrMountRejected, ErrCommandNotFound,
	}
	for i, a := range sentinels {
		for j, b := range sentinels {
			if (i == j) != errors.Is(a, b) {
				t.Errorf("errors.Is(%v, %v) = %v", a, b, errors.Is(a, b))
			}
		}
	}

	structured := []struct {
		err      error
		sentinel error
	}{
		{&RateLimitedError{RetryAt: retryAt}, ErrRateLimited},
		{&RateLimitedError{}, ErrRateLimited},
		{&RejectedError{Text: "protected branch"}, ErrRejected},
		{&MountRejectedError{Directory: "/work"}, ErrMountRejected},
	}
	for _, c := range structured {
		for _, s := range sentinels {
			if got, want := errors.Is(c.err, s), errors.Is(c.sentinel, s); got != want {
				t.Errorf("errors.Is(%v, %v) = %v, want %v", c.err, s, got, want)
			}
		}
	}

	var rl *RateLimitedError
	if !errors.As(structured[0].err, &rl) || !rl.RetryAt.Equal(retryAt) {
		t.Errorf("RateLimitedError field lost: %v", rl)
	}
	var rj *RejectedError
	if !errors.As(structured[2].err, &rj) || rj.Text != "protected branch" {
		t.Errorf("RejectedError field lost: %v", rj)
	}
	var mr *MountRejectedError
	if !errors.As(structured[3].err, &mr) || mr.Directory != "/work" {
		t.Errorf("MountRejectedError field lost: %v", mr)
	}
}
