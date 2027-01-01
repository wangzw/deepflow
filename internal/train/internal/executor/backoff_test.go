package executor

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/port"
)

// TestActionBackoffAndBlockedClass checks the delays between failed tries, that a rate limit's time is waited for,
// the blocked class of every failure, that the directory and the credential names are kept and no raw error text,
// and that a try's last error is one line of at most 500 bytes.
func TestActionBackoffAndBlockedClass(t *testing.T) {
	delays := []time.Duration{
		5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, 80 * time.Second, 160 * time.Second,
		5 * time.Minute, 5 * time.Minute,
	}
	for i, want := range delays {
		if got := retryDelay(i + 1); got != want {
			t.Errorf("retryDelay(%d) = %v, want %v", i+1, got, want)
		}
	}
	if got := retryDelay(math.MaxInt); got != 5*time.Minute {
		t.Errorf("retryDelay of many attempts = %v, want 5m", got)
	}

	now := time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)
	raw := "exit status 128: fatal: could not read /home/dev/.ssh/config\nsecond line"
	cases := []struct {
		err         error
		class       train.BlockedClass
		directory   string
		credentials []string
	}{
		{port.ErrTokenInvalid, train.BlockedPlatformToken, "", nil},
		{fmt.Errorf("start check: %w", port.ErrRateLimited), train.BlockedPlatformRateLimit, "", nil},
		{&port.RateLimitedError{}, train.BlockedPlatformRateLimit, "", nil},
		{port.ErrUnreachable, train.BlockedPlatformUnreadable, "", nil},
		{port.ErrUnknownResult, train.BlockedPlatformUnreadable, "", nil},
		{port.ErrBackendUnreachable, train.BlockedSandboxBackend, "", nil},
		{port.ErrNoCapacity, train.BlockedSandboxCapacity, "", nil},
		{fmt.Errorf("resume: %w", &port.MountRejectedError{Directory: "/data/src"}), train.BlockedProjectSandbox, "/data/src", nil},
		{&credentialsMissing{names: []string{"NPM_TOKEN", "PYPI_TOKEN"}}, train.BlockedCredential, "", []string{"NPM_TOKEN", "PYPI_TOKEN"}},
		{port.ErrNotFound, train.BlockedOther, "", nil},
		{context.DeadlineExceeded, train.BlockedOther, "", nil},
		{errors.New(raw), train.BlockedOther, "", nil},
	}
	for _, c := range cases {
		f := classify(c.err)
		if f.class != c.class || f.directory != c.directory || !slices.Equal(f.credentials, c.credentials) {
			t.Errorf("classify(%v) = %+v, want class %q, directory %q, credentials %q", c.err, f, c.class, c.directory, c.credentials)
		}
		if f.lastError == "" || strings.Contains(f.lastError, "/") || strings.Contains(f.lastError, "fatal") {
			t.Errorf("classify(%v): last error %q, want a classified text without paths or raw text", c.err, f.lastError)
		}
	}

	retryAt := now.Add(90 * time.Second)
	limited := classify(fmt.Errorf("read: %w", &port.RateLimitedError{RetryAt: retryAt}))
	r := outcome{failure: &limited}.tried(store.ActionRecord{Attempts: 3}, now)
	if !r.NextTryAt.Equal(retryAt) || r.Attempts != 4 || !r.FirstFailedAt.Equal(now) {
		t.Errorf("rate limited try: next %v, %d attempts, first failure %v; want %v, 4, %v", r.NextTryAt, r.Attempts, r.FirstFailedAt, retryAt, now)
	}
	past := classify(&port.RateLimitedError{RetryAt: now.Add(-time.Second)})
	if r = (outcome{failure: &past}).tried(store.ActionRecord{}, now); !r.NextTryAt.Equal(now.Add(5 * time.Second)) {
		t.Errorf("try rate limited until a past time: next %v, want the first delay", r.NextTryAt)
	}

	later := now.Add(time.Minute)
	long := &failure{class: train.BlockedOther, lastError: "step failed\r\n" + strings.Repeat("é", 300)}
	r = outcome{failure: long}.tried(r, later)
	if !r.FirstFailedAt.Equal(now) || r.Attempts != 2 || !r.NextTryAt.Equal(later.Add(10*time.Second)) {
		t.Errorf("second failed try: first failure %v, %d attempts, next %v; want %v, 2, %v", r.FirstFailedAt, r.Attempts, r.NextTryAt, now, later.Add(10*time.Second))
	}
	if len(r.LastError) > 500 || strings.ContainsAny(r.LastError, "\r\n") || !utf8.ValidString(r.LastError) || !strings.HasPrefix(r.LastError, "step failed") {
		t.Errorf("last error %q (%d bytes), want one valid line of at most 500 bytes", r.LastError, len(r.LastError))
	}
	r = outcome{}.tried(r, later)
	if r.Attempts != 3 || !r.FirstFailedAt.IsZero() || r.BlockedClass != "" || r.LastError != "" || !r.NextTryAt.IsZero() {
		t.Errorf("successful try after failures: %+v, want its failures cleared", r)
	}
}
