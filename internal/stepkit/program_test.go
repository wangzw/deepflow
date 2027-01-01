package stepkit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/config"
)

type runResult struct {
	code   int
	stdout string
	stderr string
}

func run(subs []Subcommand, args ...string) runResult {
	var out, errOut bytes.Buffer
	code := Main(context.Background(), subs, args, &out, &errOut)
	return runResult{code: code, stdout: out.String(), stderr: errOut.String()}
}

func action(fn func() error) config.ClientAction {
	return func(context.Context, config.Invocation) error { return fn() }
}

type flagParams struct {
	Count int
}

var countItem = map[string]config.Item{"count": {Origins: config.OriginFlag, FlagName: "count"}}

func decodeCount(_ context.Context, in config.Invocation) error {
	var p flagParams
	return in.Decode(&p)
}

func TestSubcommandExitCodes(t *testing.T) {
	plain := errors.New("plain failure")
	unsafe := &UnsafeConfigError{Keys: []string{"core.pager"}}
	subs := []Subcommand{
		{Name: "t-ok", Spec: config.ClientSpec{Short: "ok"}, Action: action(func() error { return nil })},
		{Name: "t-conflict", Spec: config.ClientSpec{Short: "c"}, Action: action(func() error { return Fail(ExitConflict, errors.New("replay conflict")) })},
		{Name: "t-nochange", Spec: config.ClientSpec{Short: "n"}, Action: action(func() error { return Fail(ExitNoChange, errors.New("already on base")) })},
		{Name: "t-check", Spec: config.ClientSpec{Short: "k"}, Action: action(func() error { return Fail(ExitCheckFailed, errors.New("check failed")) })},
		{Name: "t-step", Spec: config.ClientSpec{Short: "s"}, Action: action(func() error { return Fail(ExitStepError, errors.New("step failed")) })},
		{Name: "t-zero", Spec: config.ClientSpec{Short: "z"}, Action: action(func() error { return Fail(ExitOK, errors.New("failed with code zero")) })},
		{Name: "t-odd", Spec: config.ClientSpec{Short: "o"}, Action: action(func() error { return Fail(ExitCode(42), errors.New("failed with code 42")) })},
		{Name: "t-wrapped", Spec: config.ClientSpec{Short: "w"}, Action: action(func() error { return Fail(ExitConflict, fmt.Errorf("outer: %w", plain)) })},
		{Name: "t-plain", Spec: config.ClientSpec{Short: "p"}, Action: action(func() error { return plain })},
		{Name: "t-unsafe", Spec: config.ClientSpec{Short: "u"}, Action: action(func() error { return fmt.Errorf("git: %w", unsafe) })},
		{Name: "t-panic", Spec: config.ClientSpec{Short: "x"}, Action: action(func() error { panic("boom") })},
		{Name: "t-flag", Spec: config.ClientSpec{Short: "f", Params: &flagParams{}, Items: countItem}, Action: decodeCount},
		{Name: "t-required", Spec: config.ClientSpec{
			Short:  "r",
			Params: &flagParams{},
			Args:   []config.Arg{{Path: "count", Name: "COUNT", Required: true}},
		}, Action: decodeCount},
	}

	tests := []struct {
		name       string
		args       []string
		code       ExitCode
		wantStderr string
		stderrOnce string
	}{
		{name: "nil", args: []string{"t-ok"}, code: ExitOK},
		{name: "conflict", args: []string{"t-conflict"}, code: ExitConflict, wantStderr: "replay conflict", stderrOnce: "replay conflict"},
		{name: "no change", args: []string{"t-nochange"}, code: ExitNoChange, wantStderr: "already on base"},
		{name: "check failed", args: []string{"t-check"}, code: ExitCheckFailed, wantStderr: "check failed"},
		{name: "explicit step error", args: []string{"t-step"}, code: ExitStepError, wantStderr: "step failed"},
		{name: "failure with ExitOK", args: []string{"t-zero"}, code: ExitStepError, wantStderr: "failed with code zero"},
		{name: "code outside the table", args: []string{"t-odd"}, code: ExitStepError, wantStderr: "failed with code 42"},
		{name: "wrapped", args: []string{"t-wrapped"}, code: ExitConflict, wantStderr: "plain failure"},
		{name: "plain error", args: []string{"t-plain"}, code: ExitStepError, wantStderr: "plain failure", stderrOnce: "plain failure"},
		{name: "unsafe config", args: []string{"t-unsafe"}, code: ExitStepError, wantStderr: "core.pager"},
		{name: "panic", args: []string{"t-panic"}, code: ExitStepError, wantStderr: "boom"},
		{name: "malformed flag", args: []string{"t-flag", "--count=abc"}, code: ExitStepError, wantStderr: "count"},
		{name: "unknown flag", args: []string{"t-flag", "--nope"}, code: ExitStepError, wantStderr: "nope"},
		{name: "missing required", args: []string{"t-required"}, code: ExitStepError, wantStderr: "Count"},
		{name: "unknown subcommand", args: []string{"nosuch"}, code: ExitStepError, wantStderr: "nosuch"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(subs, tt.args...)
			if ExitCode(got.code) != tt.code {
				t.Fatalf("exit code = %d, want %d (stderr %q)", got.code, tt.code, got.stderr)
			}
			if tt.wantStderr == "" {
				if got.stderr != "" {
					t.Fatalf("stderr = %q, want empty", got.stderr)
				}
				return
			}
			if !strings.Contains(strings.ToLower(got.stderr), strings.ToLower(tt.wantStderr)) {
				t.Fatalf("stderr = %q, want it to contain %q", got.stderr, tt.wantStderr)
			}
			if tt.stderrOnce != "" && strings.Count(got.stderr, tt.stderrOnce) != 1 {
				t.Fatalf("stderr = %q, want %q exactly once", got.stderr, tt.stderrOnce)
			}
		})
	}

	t.Run("table", func(t *testing.T) {
		codes := []ExitCode{ExitOK, ExitStepError, ExitConflict, ExitNoChange, ExitCheckFailed}
		seen := map[ExitCode]bool{}
		for _, c := range codes {
			if seen[c] {
				t.Fatalf("code %d appears twice", c)
			}
			seen[c] = true
			if c == 2 || c == 75 || c == 126 || c == 127 || c >= 128 {
				t.Fatalf("code %d is reserved", c)
			}
		}
		if ExitCodeOf(nil) != ExitOK || ExitCodeOf(errors.New("x")) != ExitStepError {
			t.Fatal("ExitCodeOf nil or plain error mapped wrongly")
		}
		if Fail(ExitConflict, nil) != nil {
			t.Fatal("Fail of nil error must stay nil")
		}
		for _, c := range []ExitCode{ExitOK, -1, 2, 13, 42, 75, 126, 127, 128, 255} {
			if got := ExitCodeOf(Fail(c, errors.New("x"))); got != ExitStepError {
				t.Errorf("ExitCodeOf(Fail(%d, err)) = %d, want ExitStepError", c, got)
			}
		}
	})
}

func TestSubcommandListAndNames(t *testing.T) {
	ok := action(func() error { return nil })
	subs := []Subcommand{
		{Name: "train-b", Spec: config.ClientSpec{Short: "second"}, Action: ok},
		{Name: "flow-a", Spec: config.ClientSpec{Short: "first"}, Action: ok},
		{Name: "train-a", Spec: config.ClientSpec{Short: "middle"}, Action: ok},
	}

	t.Run("sorted list", func(t *testing.T) {
		got := run(subs, "list")
		if got.code != 0 || got.stderr != "" {
			t.Fatalf("code %d stderr %q", got.code, got.stderr)
		}
		want := "flow-a\tfirst\ntrain-a\tmiddle\ntrain-b\tsecond\n"
		if got.stdout != want {
			t.Fatalf("stdout = %q, want %q", got.stdout, want)
		}
	})

	t.Run("empty list", func(t *testing.T) {
		got := run(nil, "list")
		if got.code != 0 || got.stdout != "" || got.stderr != "" {
			t.Fatalf("got %+v", got)
		}
	})

	t.Run("rejected names", func(t *testing.T) {
		for _, name := range []string{"", "list", "help", "completion"} {
			got := run([]Subcommand{{Name: name, Action: ok}}, "list")
			if got.code != int(ExitStepError) || got.stderr == "" || got.stdout != "" {
				t.Fatalf("name %q: got %+v", name, got)
			}
		}
		dup := []Subcommand{{Name: "a-b", Action: ok}, {Name: "a-b", Action: ok}}
		got := run(dup, "list")
		if got.code != int(ExitStepError) || !strings.Contains(got.stderr, "a-b") {
			t.Fatalf("duplicate: got %+v", got)
		}
	})

	t.Run("help", func(t *testing.T) {
		got := run(subs, "--help")
		if got.code != 0 {
			t.Fatalf("code %d stderr %q", got.code, got.stderr)
		}
		if !strings.Contains(got.stdout+got.stderr, "list") {
			t.Fatalf("help does not name list: %q %q", got.stdout, got.stderr)
		}
	})
}
