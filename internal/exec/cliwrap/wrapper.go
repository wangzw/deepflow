package cliwrap

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
)

// Exit codes of the wrapper when it does not start the real tool.
const (
	exitFailure     = 1
	exitUnreachable = 75
)

// Main runs the wrapper for a process started with args and env; the CLI name is the base name of
// args[0]. When a helper gave a token, Main does not return: it replaces the process with
// libexec/<cli> beside the directory of its own executable, passing args[1:] and env with each token
// set in its variable. Otherwise it returns the exit code: 75 when a helper exited 75, 1 on any other
// helper failure (either passing the helper's standard error on to stderr, even when another helper
// gave a token), 1 with "<cli>: no token available" on stderr when no helper gave a token, and 1 when
// the real tool cannot be started. It writes nothing to standard output.
func Main(args, env []string, stderr io.Writer) int {
	return run(args, env, stderr, os.DirFS("/"))
}

// run is Main with the configuration read from ConfigPath in root.
func run(args, env []string, stderr io.Writer, root fs.FS) int {
	if len(args) == 0 {
		_, _ = fmt.Fprintln(stderr, "deepflow-cli-wrapper: no program name in the arguments")
		return exitFailure
	}
	cli := filepath.Base(args[0])
	tokens := map[string]string{}
	for _, t := range tokensFor(root, cli) {
		value, code := fetch(cli, t.Helper, env, stderr)
		if code != 0 {
			return code
		}
		if value != "" {
			tokens[t.Variable] = value
		}
	}
	if len(tokens) == 0 {
		_, _ = fmt.Fprintf(stderr, "%s: no token available\n", cli)
		return exitFailure
	}
	self, err := os.Executable()
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "%s: cannot locate the wrapper's executable: %v\n", cli, err)
		return exitFailure
	}
	tool := filepath.Join(filepath.Dir(filepath.Dir(self)), "libexec", cli)
	err = syscall.Exec(tool, append([]string{tool}, args[1:]...), withTokens(env, tokens)) //nolint:gosec // G204: libexec/<cli> of the wrapper's own program directory
	_, _ = fmt.Fprintf(stderr, "%s: cannot start %s: %v\n", cli, tool, err)
	return exitFailure
}

// fetch runs helper and returns the token it gave, empty for none, and 0; or, when the helper
// failed, an empty token and the wrapper's exit code, after writing the failure to stderr. A helper
// that is missing, exits 0 with no output or only a line feed, or exits 1 with empty standard error
// gives no token.
func fetch(cli, helper string, env []string, stderr io.Writer) (string, int) {
	var out, errOut bytes.Buffer
	cmd := exec.Command(helper)
	cmd.Env = env
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	err := cmd.Run()
	code := 0
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		code = exitErr.ExitCode()
	}
	switch {
	case err == nil:
		return strings.TrimSuffix(out.String(), "\n"), 0
	case errors.Is(err, fs.ErrNotExist), code == 1 && errOut.Len() == 0:
		return "", 0
	}
	_, _ = stderr.Write(errOut.Bytes())
	_, _ = fmt.Fprintf(stderr, "%s: token helper %s: %v\n", cli, helper, err)
	if code == exitUnreachable {
		return "", exitUnreachable
	}
	return "", exitFailure
}

// withTokens returns env with every entry of a variable in tokens replaced by that token.
func withTokens(env []string, tokens map[string]string) []string {
	out := make([]string, 0, len(env)+len(tokens))
	for _, kv := range env {
		name, _, _ := strings.Cut(kv, "=")
		if _, replaced := tokens[name]; !replaced {
			out = append(out, kv)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(tokens)) {
		out = append(out, name+"="+tokens[name])
	}
	return out
}
