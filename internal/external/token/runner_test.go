package token

import (
	"context"
	"errors"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const (
	helperEnv = "DEEPFLOW_TOKEN_HELPER"
	testToken = "tok_0123456789abcdef"
)

func TestMain(m *testing.M) {
	if mode := os.Getenv(helperEnv); mode != "" {
		runHelper(mode)
		return
	}
	os.Exit(m.Run())
}

func runHelper(mode string) {
	switch mode {
	case "env":
		os.Stdout.WriteString(os.Getenv("RUNNER_PROBE") + ":" + os.Getenv("RUNNER_UNSET") + ":" + os.Getenv("RUNNER_KEPT"))
	case "stdin":
		buf := make([]byte, 16)
		n, err := os.Stdin.Read(buf)
		if n == 0 && err != nil {
			os.Stdout.WriteString(testToken)
		}
	case "sleep":
		time.Sleep(time.Minute)
	case "fail":
		os.Stderr.WriteString("bad credential " + testToken + "\nsecond line\n")
		os.Exit(1)
	case "garbage":
		os.Stdout.WriteString("not a token " + "!!")
	case "near-token":
		os.Stdout.WriteString(testToken + "-x\n")
	case "long-stderr":
		os.Stderr.WriteString(longStderrStart + " " + testToken + " and more text\nsecond line\n")
		os.Exit(1)
	case "token":
		os.Stdout.WriteString("  " + testToken + "\n")
	}
}

type runnerForge struct {
	forge.Forge
	cmd forge.Command
}

var (
	tokenRE         = regexp.MustCompile(`tok_[0-9a-f]+`)
	longStderrStart = strings.Repeat("令", 195)
)

func (f runnerForge) TokenCommand() forge.Command { return f.cmd }
func (f runnerForge) ValidToken(s string) bool {
	return tokenRE.MatchString(s) && tokenRE.FindString(s) == s
}

func (f runnerForge) TokenPatterns() []*regexp.Regexp {
	return []*regexp.Regexp{tokenRE}
}

func helperForge(t *testing.T, mode string, set map[string]string, unset ...string) runnerForge {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if set == nil {
		set = map[string]string{}
	}
	set[helperEnv] = mode
	return runnerForge{cmd: forge.Command{Args: []string{exe}, Unset: unset, Set: set}}
}

func requireUnobtainable(t *testing.T, err error) *external.TokenError {
	t.Helper()
	var te *external.TokenError
	if !errors.As(err, &te) || te.Failure != external.TokenUnobtainable {
		t.Fatalf("want unobtainable token error, got %v", err)
	}
	return te
}

func TestRunnerEnvironment(t *testing.T) {
	t.Setenv("RUNNER_UNSET", "x")
	t.Setenv("RUNNER_KEPT", "kept")
	t.Setenv("RUNNER_PROBE", "inherited")
	f := helperForge(t, "env", map[string]string{"RUNNER_PROBE": "set"}, "RUNNER_UNSET")
	f.cmd.Set[helperEnv] = "env"
	exe := f.cmd.Args[0]
	out, err := capture(t, exe, f)
	if err != nil {
		t.Fatal(err)
	}
	if out != "set::kept" {
		t.Fatalf("environment: got %q", out)
	}
}

// capture runs the helper with a forge whose ValidToken accepts any output.
func capture(t *testing.T, _ string, f runnerForge) (string, error) {
	t.Helper()
	return runToken(context.Background(), anyOutput{f})
}

type anyOutput struct{ runnerForge }

func (anyOutput) ValidToken(s string) bool { return true }

func TestRunnerStdinEmpty(t *testing.T) {
	tok, err := runToken(context.Background(), helperForge(t, "stdin", nil))
	if err != nil || tok != testToken {
		t.Fatalf("stdin not empty: err %v", err)
	}
}

func TestRunnerTrimsOutput(t *testing.T) {
	tok, err := runToken(context.Background(), helperForge(t, "token", nil))
	if err != nil || tok != testToken {
		t.Fatalf("trim: err %v", err)
	}
}

func TestRunnerTimeout(t *testing.T) {
	old := runLimit
	runLimit = 300 * time.Millisecond
	t.Cleanup(func() { runLimit = old })
	start := time.Now()
	_, err := runToken(context.Background(), helperForge(t, "sleep", nil))
	te := requireUnobtainable(t, err)
	if !strings.Contains(te.Text, "timed out") {
		t.Fatalf("text %q lacks timeout", te.Text)
	}
	if time.Since(start) > 10*time.Second {
		t.Fatal("timeout did not kill the command")
	}
}

func TestRunnerFailureScrubbed(t *testing.T) {
	f := helperForge(t, "fail", nil)
	_, err := runToken(context.Background(), f)
	te := requireUnobtainable(t, err)
	if strings.Contains(te.Text, testToken) || strings.Contains(te.Error(), testToken) {
		t.Fatal("failure text carries the token")
	}
	if !strings.Contains(te.Text, f.cmd.Args[0]) || !strings.Contains(te.Text, "exit status 1") {
		t.Fatalf("text %q lacks path or status", te.Text)
	}
	if !strings.Contains(te.Text, redacted) || strings.Contains(te.Text, "second line") {
		t.Fatalf("text %q: want redacted first stderr line only", te.Text)
	}
}

// TestRunnerStderrLineCapped checks that the stderr line of a failure text is
// scrubbed, then cut to 200 characters on a character boundary, after the
// program path and exit status.
func TestRunnerStderrLineCapped(t *testing.T) {
	f := helperForge(t, "long-stderr", nil)
	_, err := runToken(context.Background(), f)
	te := requireUnobtainable(t, err)
	if strings.Contains(te.Text, testToken) {
		t.Fatal("failure text carries the token")
	}
	if want := f.cmd.Args[0] + ": exit status 1: " + longStderrStart + " [red"; te.Text != want {
		t.Fatalf("text %q, want %q", te.Text, want)
	}
}

// TestRunnerInvalidOutput checks that output failing ValidToken, including
// output that contains a token, is unobtainable and not quoted in the text.
func TestRunnerInvalidOutput(t *testing.T) {
	for _, c := range []struct{ mode, output string }{
		{"garbage", "not a token !!"},
		{"near-token", testToken},
	} {
		t.Run(c.mode, func(t *testing.T) {
			_, err := runToken(context.Background(), helperForge(t, c.mode, nil))
			te := requireUnobtainable(t, err)
			if strings.Contains(te.Text, c.output) || strings.Contains(te.Error(), c.output) {
				t.Fatal("text quotes the output")
			}
		})
	}
}

func TestRunnerProgramNotFound(t *testing.T) {
	f := runnerForge{cmd: forge.Command{Args: []string{"deepflow-no-such-program"}}}
	_, err := runToken(context.Background(), f)
	te := requireUnobtainable(t, err)
	if !strings.Contains(te.Text, "not found in PATH") {
		t.Fatalf("text %q", te.Text)
	}
}
