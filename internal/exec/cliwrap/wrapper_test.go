package cliwrap

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/vislake/speed/pkg/sandbox"
)

// rootVar names, in a process of the test binary, the directory that stands in for the sandbox's root
// directory; it makes the process the wrapper or, when started as libexec/<cli>, the stand-in tool.
const rootVar = "DEEPFLOW_CLIWRAP_TEST_ROOT"

// reportName is the file under the root where the stand-in tool records how it was started.
const reportName = "tool-report.json"

// The tokens the tests' helpers give. No failure message shows them.
const (
	token1 = "tok-1-secret"
	token2 = "tok-2-secret"
)

// baseEnv is the wrapper's environment in the tests. GORACE spares the stand-in tool, a race-enabled
// binary, the race detector's one-second pause when it exits 0.
var baseEnv = []string{"PATH=/usr/bin:/bin", "GORACE=atexit_sleep_ms=0", "KEEP=a=b c"}

func TestMain(m *testing.M) {
	if root := os.Getenv(rootVar); root != "" {
		if filepath.Base(filepath.Dir(os.Args[0])) == "libexec" {
			os.Exit(standInTool(root))
		}
		os.Exit(run(os.Args, os.Environ(), os.Stderr, os.DirFS(root)))
	}
	code := m.Run()
	if programDir != "" {
		_ = os.RemoveAll(programDir)
	}
	os.Exit(code)
}

// report is what the stand-in tool records: its arguments and the SHA-256 of each environment value.
type report struct {
	Args []string          `json:"args"`
	Env  map[string]string `json:"env"`
}

func standInTool(root string) int {
	r := report{Args: os.Args, Env: map[string]string{}}
	for _, kv := range os.Environ() {
		name, value, _ := strings.Cut(kv, "=")
		r.Env[name] = digest(value)
	}
	raw, err := json.Marshal(r)
	if err == nil {
		err = os.WriteFile(filepath.Join(root, reportName), raw, 0o600)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "stand-in tool:", err)
		return 3
	}
	return 0
}

func digest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

var (
	programOnce sync.Once
	programDir  string
	programErr  error
)

// program returns the program directory the tests share, with symbolic links resolved: bin/gh is a
// copy of the test binary, so that the wrapper's own executable lies in the directory, and libexec/gh
// links to the test binary, which acts as the stand-in tool.
func program(t *testing.T) string {
	t.Helper()
	programOnce.Do(func() { programDir, programErr = makeProgram() })
	if programErr != nil {
		t.Fatal(programErr)
	}
	return programDir
}

func makeProgram() (string, error) {
	self, err := os.Executable()
	if err != nil {
		return "", err
	}
	raw, err := os.ReadFile(self)
	if err != nil {
		return "", err
	}
	dir, err := os.MkdirTemp("", "cliwrap-program-")
	if err == nil {
		dir, err = filepath.EvalSymlinks(dir)
	}
	for _, sub := range []string{"bin", "libexec"} {
		if err == nil {
			err = os.Mkdir(filepath.Join(dir, sub), 0o755)
		}
	}
	if err == nil {
		err = os.WriteFile(filepath.Join(dir, "bin", "gh"), raw, 0o755)
	}
	if err == nil {
		err = os.Symlink(self, filepath.Join(dir, "libexec", "gh"))
	}
	return dir, err
}

// outcome is what a run of the wrapper left behind; tool is nil when the real tool did not run.
type outcome struct {
	code   int
	stderr string
	tool   *report
}

// runWrapper starts the file exe as argv with env, root standing in for the sandbox's root directory,
// and checks that the wrapper wrote nothing to standard output and no token to standard error.
func runWrapper(t *testing.T, root, exe string, argv, env []string) outcome {
	t.Helper()
	cmd := exec.Command(exe)
	cmd.Args = argv
	cmd.Env = slices.Concat(env, []string{rootVar + "=" + root})
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	var exitErr *exec.ExitError
	if err := cmd.Run(); err != nil && !errors.As(err, &exitErr) {
		t.Fatalf("start the wrapper: %v", err)
	}
	o := outcome{code: cmd.ProcessState.ExitCode(), stderr: stderr.String()}
	if stdout.Len() != 0 {
		t.Errorf("standard output = %q, want nothing", redact(stdout.String()))
	}
	if redact(o.stderr) != o.stderr {
		t.Errorf("standard error holds a token: %q", redact(o.stderr))
	}
	raw, err := os.ReadFile(filepath.Join(root, reportName))
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		t.Fatal(err)
	default:
		o.tool = &report{}
		if err = json.Unmarshal(raw, o.tool); err != nil {
			t.Fatal(err)
		}
	}
	return o
}

func redact(s string) string {
	return strings.NewReplacer(token1, "<token>", token2, "<token>").Replace(s)
}

// refused checks that the wrapper exited with code and cause in its standard error without starting
// the real tool.
func refused(t *testing.T, o outcome, code int, cause string) {
	t.Helper()
	if o.code != code || !strings.Contains(o.stderr, cause) || o.tool != nil {
		t.Errorf("exit code %d, standard error %q, real tool ran %t; want %d, %q in standard error and the real tool not run",
			o.code, redact(o.stderr), o.tool != nil, code, cause)
	}
}

// configFile returns the path of the wrapper's configuration under root.
func configFile(root string) string {
	return filepath.Join(root, filepath.FromSlash(ConfigPath))
}

func writeConfig(t *testing.T, root string, tools map[string][]Token) {
	t.Helper()
	raw, err := json.Marshal(Config{Tools: tools})
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, configFile(root), raw, 0o600)
}

func writeFile(t *testing.T, name string, raw []byte, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, raw, mode); err != nil {
		t.Fatal(err)
	}
}

// helper writes a shell script with body as the token helper name under root and returns its path.
func helper(t *testing.T, root, name, body string) string {
	t.Helper()
	p := filepath.Join(root, "helpers", name)
	writeFile(t, p, []byte("#!/bin/sh\n"+body+"\n"), 0o755)
	return p
}

// tokenHelper writes a helper that gives tok followed by a line feed.
func tokenHelper(t *testing.T, root, name, tok string) string {
	t.Helper()
	return helper(t, root, name, "printf '%s\\n' "+tok)
}

// gh returns the tools of a Config in which the CLI gh has the tokens.
func gh(tokens ...Token) map[string][]Token {
	return map[string][]Token{"gh": tokens}
}

// TestWrapperPassesToken checks that the real tool runs with the wrapper's arguments and environment,
// each token a helper gave set in its variable in place of an inherited value.
func TestWrapperPassesToken(t *testing.T) {
	bin := filepath.Join(program(t), "bin", "gh")
	tests := []struct {
		name   string
		tokens func(t *testing.T, root string) []Token
		// set is what the wrapper adds to the environment.
		set map[string]string
	}{
		{name: "one platform", set: map[string]string{"GH_TOKEN": token1}, tokens: func(t *testing.T, root string) []Token {
			return []Token{{Variable: "GH_TOKEN", Helper: tokenHelper(t, root, "github", token1)}}
		}},
		{
			name: "several platforms, some without a token",
			set:  map[string]string{"GH_ENTERPRISE_TOKEN": token2, "OTHER_TOKEN": token1},
			tokens: func(t *testing.T, root string) []Token {
				return []Token{
					{Variable: "GH_TOKEN", Helper: helper(t, root, "none", "echo none; exit 1")},
					{Variable: "GH_ENTERPRISE_TOKEN", Helper: helper(t, root, "enterprise", "printf "+token2)},
					{Variable: "GITEA_TOKEN", Helper: filepath.Join(root, "missing")},
					{Variable: "OTHER_TOKEN", Helper: tokenHelper(t, root, "other", token1)},
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			writeConfig(t, root, gh(tt.tokens(t, root)...))
			env := slices.Concat(baseEnv, []string{"GH_TOKEN=inherited", "OTHER_TOKEN=inherited"})
			args := []string{bin, "pr", "view", "--json", "a b", ""}
			o := runWrapper(t, root, bin, args, env)
			if o.code != 0 || o.tool == nil {
				t.Fatalf("exit code %d, real tool ran %t, standard error %q; want 0 and the real tool run",
					o.code, o.tool != nil, redact(o.stderr))
			}
			if want := slices.Concat([]string{filepath.Join(program(t), "libexec", "gh")}, args[1:]); !slices.Equal(o.tool.Args, want) {
				t.Errorf("real tool arguments = %q, want %q", o.tool.Args, want)
			}
			want := map[string]string{rootVar: digest(root)}
			for _, kv := range env {
				name, value, _ := strings.Cut(kv, "=")
				want[name] = digest(value)
			}
			for name, value := range tt.set {
				want[name] = digest(value)
			}
			if !maps.Equal(o.tool.Env, want) {
				t.Errorf("real tool environment digests = %v, want %v", o.tool.Env, want)
			}
		})
	}
}

// TestWrapperNoToken checks that, when no token is available, the wrapper reports it and exits 1
// without starting the real tool.
func TestWrapperNoToken(t *testing.T) {
	bin := filepath.Join(program(t), "bin", "gh")
	withHelper := func(body string) func(t *testing.T, root string) {
		return func(t *testing.T, root string) {
			writeConfig(t, root, gh(Token{Variable: "GH_TOKEN", Helper: helper(t, root, "h", body)}))
		}
	}
	tests := []struct {
		name  string
		setup func(t *testing.T, root string)
	}{
		{name: "no configuration", setup: func(*testing.T, string) {}},
		{name: "configuration unreadable", setup: func(t *testing.T, root string) {
			if err := os.MkdirAll(configFile(root), 0o755); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "configuration malformed", setup: func(t *testing.T, root string) {
			writeFile(t, configFile(root), []byte(`{"tools": {"gh": [`), 0o600)
		}},
		{name: "variable with '='", setup: func(t *testing.T, root string) {
			writeConfig(t, root, gh(Token{Variable: "GH=TOKEN", Helper: tokenHelper(t, root, "h", token1)}))
		}},
		{name: "relative helper", setup: func(t *testing.T, root string) {
			writeConfig(t, root, gh(Token{Variable: "GH_TOKEN", Helper: "helpers/h"}))
			tokenHelper(t, root, "h", token1)
		}},
		{name: "invalid entry of another CLI", setup: func(t *testing.T, root string) {
			tok := Token{Variable: "GH_TOKEN", Helper: tokenHelper(t, root, "h", token1)}
			writeConfig(t, root, map[string][]Token{"gh": {tok}, "glab": {{Helper: tok.Helper}}})
		}},
		{name: "no entry for the CLI", setup: func(t *testing.T, root string) {
			writeConfig(t, root, map[string][]Token{"glab": {{Variable: "GITLAB_TOKEN", Helper: tokenHelper(t, root, "h", token1)}}})
		}},
		{name: "helper exits 0 with empty output", setup: withHelper("exit 0")},
		{name: "helper gives only a line feed", setup: withHelper("echo")},
		{name: "helper exits 1 with empty standard error", setup: withHelper("echo none; exit 1")},
		{name: "helper missing", setup: func(t *testing.T, root string) {
			writeConfig(t, root, gh(Token{Variable: "GH_TOKEN", Helper: filepath.Join(root, "missing")}))
		}},
	}
	const message = "gh: no token available\n"
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			tt.setup(t, root)
			o := runWrapper(t, root, bin, []string{bin, "auth", "status"}, baseEnv)
			refused(t, o, 1, message)
			if o.stderr != message {
				t.Errorf("standard error = %q, want %q", redact(o.stderr), message)
			}
		})
	}
}

// failureCase is a configuration in which a helper fails, with what standard error must contain.
type failureCase struct {
	name   string
	tokens func(t *testing.T, root string) []Token
	cause  string
}

func checkFailures(t *testing.T, tests []failureCase, code int) {
	bin := filepath.Join(program(t), "bin", "gh")
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			writeConfig(t, root, gh(tt.tokens(t, root)...))
			refused(t, runWrapper(t, root, bin, []string{bin, "api", "user"}, baseEnv), code, tt.cause)
		})
	}
}

// TestWrapperHelperUnreachable checks that a helper exiting 75 ends the wrapper with 75 and its
// standard error passed on, even after another helper gave a token.
func TestWrapperHelperUnreachable(t *testing.T) {
	const message = "helper: cannot reach the platform\n"
	unreachable := "printf '" + message + "' >&2; echo out; exit 75"
	checkFailures(t, []failureCase{
		{name: "alone", cause: message, tokens: func(t *testing.T, root string) []Token {
			return []Token{{Variable: "GH_TOKEN", Helper: helper(t, root, "down", unreachable)}}
		}},
		{name: "after a token", cause: message, tokens: func(t *testing.T, root string) []Token {
			return []Token{
				{Variable: "GH_TOKEN", Helper: tokenHelper(t, root, "github", token1)},
				{Variable: "GH_ENTERPRISE_TOKEN", Helper: helper(t, root, "down", unreachable)},
			}
		}},
	}, 75)
}

// TestWrapperHelperFails checks that any other helper failure ends the wrapper with 1 and the cause on
// standard error, even after another helper gave a token.
func TestWrapperHelperFails(t *testing.T) {
	odd := func(t *testing.T, root string) string {
		return helper(t, root, "odd", "echo 'helper: odd' >&2; exit 2")
	}
	checkFailures(t, []failureCase{
		{name: "exit 1 with standard error", cause: "helper: bad request\n", tokens: func(t *testing.T, root string) []Token {
			return []Token{{Variable: "GH_TOKEN", Helper: helper(t, root, "h", "echo 'helper: bad request' >&2; echo out; exit 1")}}
		}},
		{name: "other exit code", cause: "helper: odd\n", tokens: func(t *testing.T, root string) []Token {
			return []Token{{Variable: "GH_TOKEN", Helper: odd(t, root)}}
		}},
		{name: "killed", cause: "signal: killed", tokens: func(t *testing.T, root string) []Token {
			return []Token{{Variable: "GH_TOKEN", Helper: helper(t, root, "h", "kill -KILL $$")}}
		}},
		{name: "not executable", cause: "permission denied", tokens: func(t *testing.T, root string) []Token {
			p := filepath.Join(root, "helpers", "h")
			writeFile(t, p, []byte("#!/bin/sh\nprintf "+token1+"\n"), 0o644)
			return []Token{{Variable: "GH_TOKEN", Helper: p}}
		}},
		{name: "after a token", cause: "helper: odd\n", tokens: func(t *testing.T, root string) []Token {
			return []Token{
				{Variable: "GH_TOKEN", Helper: tokenHelper(t, root, "github", token1)},
				{Variable: "GH_ENTERPRISE_TOKEN", Helper: odd(t, root)},
			}
		}},
	}, 1)
}

// TestWrapperFindsRealTool checks that the wrapper takes the CLI name from argv[0] and starts
// libexec/<cli> beside the directory of its own executable, also when started through a link.
func TestWrapperFindsRealTool(t *testing.T) {
	dir := program(t)
	bin := filepath.Join(dir, "bin", "gh")
	t.Run("through a link in another directory", func(t *testing.T) {
		root := t.TempDir()
		writeConfig(t, root, gh(Token{Variable: "GH_TOKEN", Helper: tokenHelper(t, root, "h", token1)}))
		link := filepath.Join(root, "usr", "local", "bin", "gh")
		if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(bin, link); err != nil {
			t.Fatal(err)
		}
		o := runWrapper(t, root, link, []string{link, "--version"}, baseEnv)
		if o.code != 0 || o.tool == nil {
			t.Fatalf("exit code %d, real tool ran %t, standard error %q; want 0 and the real tool run",
				o.code, o.tool != nil, redact(o.stderr))
		}
		if want := []string{filepath.Join(dir, "libexec", "gh"), "--version"}; !slices.Equal(o.tool.Args, want) {
			t.Errorf("real tool arguments = %q, want %q", o.tool.Args, want)
		}
	})
	t.Run("name from argv[0], real tool missing", func(t *testing.T) {
		root := t.TempDir()
		writeConfig(t, root, map[string][]Token{"hub": {{Variable: "GITHUB_TOKEN", Helper: tokenHelper(t, root, "h", token1)}}})
		o := runWrapper(t, root, bin, []string{"hub", "--version"}, baseEnv)
		refused(t, o, 1, "hub: cannot start "+filepath.Join(dir, "libexec", "hub")+": ")
	})
}

// TestConfigPathUnderScratch checks that ConfigPath is a clean absolute path below speed's scratch
// directory.
func TestConfigPathUnderScratch(t *testing.T) {
	if path.Clean(ConfigPath) != ConfigPath || !strings.HasPrefix(ConfigPath, sandbox.ScratchDir+"/") {
		t.Errorf("ConfigPath = %q, want a clean path below %q", ConfigPath, sandbox.ScratchDir)
	}
}
