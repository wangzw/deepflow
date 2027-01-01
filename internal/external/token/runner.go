package token

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const (
	redacted       = "[redacted]"
	maxOutputBytes = 64 << 10
	maxStderrRunes = 200
	pipeWaitDelay  = 2 * time.Second
)

// runLimit bounds one run of the token command; tests shorten it.
var runLimit = 20 * time.Second

// runToken runs the forge's token command and returns the token. Every failure
// is a *external.TokenError with Failure TokenUnobtainable whose text holds no
// token.
func runToken(ctx context.Context, f forge.Forge) (string, error) {
	cmd := f.TokenCommand()
	if len(cmd.Args) == 0 {
		return "", unobtainable("the forge has no token command")
	}
	path, err := exec.LookPath(cmd.Args[0])
	if err != nil {
		return "", unobtainable(fmt.Sprintf("%s not found in PATH", cmd.Args[0]))
	}

	ctx, cancel := context.WithTimeout(ctx, runLimit)
	defer cancel()
	c := exec.CommandContext(ctx, path, cmd.Args[1:]...) //nolint:gosec // G204: program and arguments come from the forge implementation, not from input
	c.Env = commandEnv(os.Environ(), cmd)
	c.WaitDelay = pipeWaitDelay
	var stdout, stderr boundedBuffer
	c.Stdout = &stdout
	c.Stderr = &stderr

	runErr := c.Run()
	if runErr != nil {
		return "", unobtainable(failureText(ctx, f, path, runErr, stderr.String()))
	}
	token := strings.TrimSpace(stdout.String())
	if !f.ValidToken(token) {
		return "", unobtainable(fmt.Sprintf("%s printed output that is not a token", path))
	}
	return token, nil
}

func unobtainable(text string) *external.TokenError {
	return &external.TokenError{Failure: external.TokenUnobtainable, Text: text}
}

func failureText(ctx context.Context, f forge.Forge, path string, runErr error, stderr string) string {
	var what string
	var exitErr *exec.ExitError
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		what = "timed out after " + runLimit.String()
	case errors.Is(ctx.Err(), context.Canceled):
		what = "canceled"
	case errors.As(runErr, &exitErr):
		what = exitErr.String()
	case errors.Is(runErr, exec.ErrWaitDelay):
		what = "output pipes stayed open after the program ended"
	default:
		what = "could not run"
	}
	text := path + ": " + what
	line, _, _ := strings.Cut(strings.TrimSpace(stderr), "\n")
	line = strings.TrimSpace(line)
	// Scrub before cutting: a cut token may no longer match its pattern.
	for _, re := range f.TokenPatterns() {
		line = re.ReplaceAllString(line, redacted)
	}
	if line = firstRunes(line, maxStderrRunes); line != "" {
		text += ": " + line
	}
	return text
}

// firstRunes returns s cut after its first n runes.
func firstRunes(s string, n int) string {
	count := 0
	for i := range s {
		if count == n {
			return s[:i]
		}
		count++
	}
	return s
}

// commandEnv applies the command's Unset and Set to env.
func commandEnv(env []string, cmd forge.Command) []string {
	drop := make(map[string]bool, len(cmd.Unset)+len(cmd.Set))
	for _, k := range cmd.Unset {
		drop[k] = true
	}
	for k := range cmd.Set {
		drop[k] = true
	}
	out := make([]string, 0, len(env)+len(cmd.Set))
	for _, kv := range env {
		k, _, _ := strings.Cut(kv, "=")
		if !drop[k] {
			out = append(out, kv)
		}
	}
	for k, v := range cmd.Set {
		out = append(out, k+"="+v)
	}
	return out
}

// boundedBuffer keeps the first maxOutputBytes written and discards the rest.
type boundedBuffer struct{ buf bytes.Buffer }

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if room := maxOutputBytes - b.buf.Len(); room > 0 {
		b.buf.Write(p[:min(room, len(p))])
	}
	return len(p), nil
}

func (b *boundedBuffer) String() string { return b.buf.String() }
