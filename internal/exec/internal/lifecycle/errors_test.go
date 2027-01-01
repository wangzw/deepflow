package lifecycle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/exec"
)

// daemonPath stands for a host path on the Docker daemon's side that the sandbox module's error
// text may carry.
const daemonPath = "/var/lib/daemon-side/volumes/secret"

var execSentinels = []error{
	exec.ErrInvalidRequest, exec.ErrNoSuchSandbox, exec.ErrSandboxDestroyed, exec.ErrDedicatedExists,
	exec.ErrNoSuchCommand, exec.ErrNoSuchProject, exec.ErrIdempotencyConflict, exec.ErrBackendUnavailable,
	exec.ErrNoQuota, exec.ErrCommandsRunning, exec.ErrImageUnusable, exec.ErrFileNotFound,
	exec.ErrPathNotAllowed, exec.ErrSymlink, exec.ErrNotRunning, exec.ErrStdinClosed, exec.ErrNotStarted,
	exec.ErrMountRejected, exec.ErrPrepareFailed, exec.ErrDirNotAllowed, exec.ErrBadName,
}

// logLine captures the one log line backendError writes.
type logLine struct {
	buf bytes.Buffer
}

func (l *logLine) ctx(t *testing.T) context.Context {
	t.Helper()
	l.buf.Reset()
	return log.WithLogger(context.Background(), slog.New(slog.NewJSONHandler(&l.buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
}

func (l *logLine) fields(t *testing.T) map[string]any {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(l.buf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("log lines = %q, want one", lines)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &m); err != nil {
		t.Fatalf("log line %q: %v", lines[0], err)
	}
	return m
}

// TestErrorClassification checks that every error of the sandbox module becomes exec's error with
// exec's own text, and that the log names the operation, the sandbox and the cause without the
// sandbox module's text, which only a refused mount's line carries.
func TestErrorClassification(t *testing.T) {
	speedErr := func(sentinel error) error {
		return fmt.Errorf("docker: bind %s: %w", daemonPath, sentinel)
	}
	mountErr := func(source, sub, target string) error {
		return &sandbox.MountNotAllowedError{Source: source, SubPath: sub, Target: target, Err: speedErr(sandbox.ErrMountNotAllowed)}
	}
	cases := []struct {
		name  string
		err   error
		cause string
		// want is the exec error the result matches; nil means errBackendFailed and no exec sentinel.
		want    error
		dir     string
		level   string
		logText bool
	}{
		{"canceled", speedErr(context.Canceled), "context.Canceled", context.Canceled, "", "INFO", false},
		{"deadline", speedErr(context.DeadlineExceeded), "context.DeadlineExceeded", context.DeadlineExceeded, "", "INFO", false},
		{"canceled inside runtime unavailable", fmt.Errorf("%w: %w", sandbox.ErrRuntimeUnavailable, context.Canceled), "context.Canceled", context.Canceled, "", "INFO", false},
		{"sandbox not found", speedErr(sandbox.ErrSandboxNotFound), "sandbox.ErrSandboxNotFound", nil, "", "WARN", false},
		{"command not found", speedErr(sandbox.ErrCommandNotFound), "sandbox.ErrCommandNotFound", nil, "", "WARN", false},
		{"state conflict", speedErr(sandbox.ErrStateConflict), "sandbox.ErrStateConflict", nil, "", "WARN", false},
		{"commands running", speedErr(sandbox.ErrCommandsRunning), "sandbox.ErrCommandsRunning", exec.ErrCommandsRunning, "", "WARN", false},
		{"busy", speedErr(sandbox.ErrSandboxBusy), "sandbox.ErrSandboxBusy", nil, "", "WARN", false},
		{"idempotency conflict", speedErr(sandbox.ErrIdempotencyConflict), "sandbox.ErrIdempotencyConflict", nil, "", "WARN", false},
		{"quota", speedErr(sandbox.ErrQuotaExceeded), "sandbox.ErrQuotaExceeded", exec.ErrNoQuota, "", "WARN", false},
		{"capacity", speedErr(sandbox.ErrCapacityExceeded), "sandbox.ErrCapacityExceeded", exec.ErrNoQuota, "", "WARN", false},
		{"image not allowed", speedErr(sandbox.ErrImageNotAllowed), "sandbox.ErrImageNotAllowed", exec.ErrImageUnusable, "", "WARN", false},
		{"image unusable", speedErr(sandbox.ErrImageUnusable), "sandbox.ErrImageUnusable", exec.ErrImageUnusable, "", "WARN", false},
		{"mount without structure", speedErr(sandbox.ErrMountNotAllowed), "sandbox.ErrMountNotAllowed", exec.ErrMountRejected, "", "WARN", false},
		{"mount of a caller path", mountErr("projects", "p1", "/srv/projects/p1"), "sandbox.ErrMountNotAllowed", exec.ErrMountRejected, "/srv/projects/p1", "WARN", true},
		{"mount of the program directory", mountErr("programs", "", exec.ProgramDir), "sandbox.ErrMountNotAllowed", exec.ErrMountRejected, testProgramDir, "WARN", true},
		{"mount source as a whole", mountErr("projects", "", ""), "sandbox.ErrMountNotAllowed", exec.ErrMountRejected, "", "WARN", true},
		{"mount no one declared", mountErr("", "", ""), "sandbox.ErrMountNotAllowed", exec.ErrMountRejected, "", "WARN", true},
		{"invalid request", speedErr(sandbox.ErrInvalidRequest), "sandbox.ErrInvalidRequest", nil, "", "WARN", false},
		{"file not found", speedErr(sandbox.ErrFileNotFound), "sandbox.ErrFileNotFound", nil, "", "WARN", false},
		{"supervisor unavailable", speedErr(sandbox.ErrSupervisorUnavailable), "sandbox.ErrSupervisorUnavailable", nil, "", "WARN", false},
		{"runtime unavailable", speedErr(sandbox.ErrRuntimeUnavailable), "sandbox.ErrRuntimeUnavailable", exec.ErrBackendUnavailable, "", "WARN", false},
		{"invalid config", speedErr(sandbox.ErrInvalidConfig), "sandbox.ErrInvalidConfig", nil, "", "WARN", false},
		{"unknown", errors.New("docker: " + daemonPath + " exploded"), "unknown", nil, "", "WARN", false},
	}

	covered := map[string]bool{}
	for _, c := range cases {
		covered[c.cause] = true
	}
	for _, c := range causes {
		if !covered[c.name] {
			t.Errorf("no case for %s", c.name)
		}
	}

	h := newHarness(t)
	var line logLine
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := h.svc.backendError(line.ctx(t), "resume", "sb-1", c.err)
			if got == nil {
				t.Fatal("backendError = nil")
			}
			if c.want != nil {
				if !errors.Is(got, c.want) {
					t.Fatalf("err = %v, want it to match %v", got, c.want)
				}
			} else {
				if !errors.Is(got, errBackendFailed) {
					t.Fatalf("err = %v, want errBackendFailed", got)
				}
				for _, s := range execSentinels {
					if errors.Is(got, s) {
						t.Fatalf("err = %v matches %v", got, s)
					}
				}
			}
			var rejected *exec.MountRejectedError
			if errors.As(got, &rejected) != errors.Is(c.want, exec.ErrMountRejected) {
				t.Fatalf("err = %v, *MountRejectedError found: %v", got, rejected != nil)
			}
			if rejected != nil && rejected.Dir != c.dir {
				t.Fatalf("Dir = %q, want %q", rejected.Dir, c.dir)
			}
			if strings.Contains(got.Error(), daemonPath) || !strings.Contains(got.Error(), "resume sandbox sb-1") {
				t.Fatalf("Error() = %q, want exec's own text naming the operation and sandbox", got.Error())
			}

			f := line.fields(t)
			if f["op"] != "resume" || f["sandbox"] != "sb-1" || f["cause"] != c.cause || f["level"] != c.level {
				t.Fatalf("log = %v", f)
			}
			if logged := strings.Contains(line.buf.String(), daemonPath); logged != c.logText {
				t.Fatalf("log carries the sandbox module's text: %v, want %v: %s", logged, c.logText, line.buf.String())
			}
		})
	}

	t.Run("no error", func(t *testing.T) {
		if err := h.svc.backendError(line.ctx(t), "resume", "sb-1", nil); err != nil || line.buf.Len() != 0 {
			t.Fatalf("backendError(nil) = %v, log %q", err, line.buf.String())
		}
	})

	t.Run("no sandbox", func(t *testing.T) {
		got := h.svc.backendError(line.ctx(t), "list", "", speedErr(sandbox.ErrRuntimeUnavailable))
		if !errors.Is(got, exec.ErrBackendUnavailable) || got.Error() != "lifecycle: list: "+exec.ErrBackendUnavailable.Error() {
			t.Fatalf("err = %q", got)
		}
		if f := line.fields(t); f["op"] != "list" || f["sandbox"] != "" {
			t.Fatalf("log = %v", f)
		}
	})
}
