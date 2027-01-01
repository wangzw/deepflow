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

// logKeys are the fields backendError's log line may carry.
var logKeys = map[string]bool{"time": true, "level": true, "msg": true, "op": true, "sandbox": true, "cause": true, "dir": true}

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
// exec's own text, and that the log names the operation, the sandbox, the cause and a refused
// mount's directory, never the sandbox module's text.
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
		want  error
		dir   string
		level string
	}{
		{"canceled", speedErr(context.Canceled), "context.Canceled", context.Canceled, "", "INFO"},
		{"deadline", speedErr(context.DeadlineExceeded), "context.DeadlineExceeded", context.DeadlineExceeded, "", "INFO"},
		{"canceled inside runtime unavailable", fmt.Errorf("%w: %w", sandbox.ErrRuntimeUnavailable, context.Canceled), "context.Canceled", context.Canceled, "", "INFO"},
		{"sandbox not found", speedErr(sandbox.ErrSandboxNotFound), "sandbox.ErrSandboxNotFound", nil, "", "WARN"},
		{"command not found", speedErr(sandbox.ErrCommandNotFound), "sandbox.ErrCommandNotFound", nil, "", "WARN"},
		{"state conflict", speedErr(sandbox.ErrStateConflict), "sandbox.ErrStateConflict", nil, "", "WARN"},
		{"commands running", speedErr(sandbox.ErrCommandsRunning), "sandbox.ErrCommandsRunning", exec.ErrCommandsRunning, "", "WARN"},
		{"busy", speedErr(sandbox.ErrSandboxBusy), "sandbox.ErrSandboxBusy", nil, "", "WARN"},
		{"idempotency conflict", speedErr(sandbox.ErrIdempotencyConflict), "sandbox.ErrIdempotencyConflict", nil, "", "WARN"},
		{"quota", speedErr(sandbox.ErrQuotaExceeded), "sandbox.ErrQuotaExceeded", exec.ErrNoQuota, "", "WARN"},
		{"capacity", speedErr(sandbox.ErrCapacityExceeded), "sandbox.ErrCapacityExceeded", exec.ErrNoQuota, "", "WARN"},
		{"image not allowed", speedErr(sandbox.ErrImageNotAllowed), "sandbox.ErrImageNotAllowed", exec.ErrImageUnusable, "", "WARN"},
		{"image unusable", speedErr(sandbox.ErrImageUnusable), "sandbox.ErrImageUnusable", exec.ErrImageUnusable, "", "WARN"},
		{"mount without structure", speedErr(sandbox.ErrMountNotAllowed), "sandbox.ErrMountNotAllowed", exec.ErrMountRejected, "", "WARN"},
		{"mount of a caller path", mountErr("projects", "p1", "/srv/projects/p1"), "sandbox.ErrMountNotAllowed", exec.ErrMountRejected, "/srv/projects/p1", "WARN"},
		{"mount of the program directory", mountErr("programs", "", exec.ProgramDir), "sandbox.ErrMountNotAllowed", exec.ErrMountRejected, testProgramDir, "WARN"},
		{"mount source as a whole", mountErr("projects", "", ""), "sandbox.ErrMountNotAllowed", exec.ErrMountRejected, "", "WARN"},
		{"mount no one declared", mountErr("", "", ""), "sandbox.ErrMountNotAllowed", exec.ErrMountRejected, "", "WARN"},
		{"invalid request", speedErr(sandbox.ErrInvalidRequest), "sandbox.ErrInvalidRequest", nil, "", "WARN"},
		{"file not found", speedErr(sandbox.ErrFileNotFound), "sandbox.ErrFileNotFound", nil, "", "WARN"},
		{"supervisor unavailable", speedErr(sandbox.ErrSupervisorUnavailable), "sandbox.ErrSupervisorUnavailable", nil, "", "WARN"},
		{"runtime unavailable", speedErr(sandbox.ErrRuntimeUnavailable), "sandbox.ErrRuntimeUnavailable", exec.ErrBackendUnavailable, "", "WARN"},
		{"invalid config", speedErr(sandbox.ErrInvalidConfig), "sandbox.ErrInvalidConfig", nil, "", "WARN"},
		{"unknown", errors.New("docker: " + daemonPath + " exploded"), "unknown", nil, "", "WARN"},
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
			if strings.Contains(line.buf.String(), daemonPath) {
				t.Fatalf("log carries the sandbox module's text: %s", line.buf.String())
			}
			for k := range f {
				if !logKeys[k] {
					t.Fatalf("log field %q: %s", k, line.buf.String())
				}
			}
			if dir, ok := f["dir"]; ok != (c.dir != "") || ok && dir != c.dir {
				t.Fatalf("log dir = %v, want %q", dir, c.dir)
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
