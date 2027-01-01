package stepkit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// GitOptions configures a Git.
type GitOptions struct {
	// Executable is the git program. Empty means "git", looked up in the PATH of the
	// calling process.
	Executable string
	// RemoteURL is the remote address registered for the project: an https, ssh or file
	// URL, or an scp-like ssh address such as git@host:owner/repo.git. Empty means the Git
	// refuses Fetch, Push and LsRemote.
	RemoteURL string
	// Env is the base environment of every git process. Nil means os.Environ().
	Env []string
}

// Git starts the git processes of a script step.
//
// Every process runs in the given directory with an empty standard input (RunWith may
// give it one) and the base environment, from which removedEnv is dropped; GIT_TERMINAL_PROMPT=0 and LC_ALL=C are
// set, and GIT_ALLOW_PROTOCOL names the registered URL's transport for Fetch, Push and
// LsRemote and nothing for Run. The command-scope configuration is, in order, an empty
// credential.helper, the base environment's GIT_CONFIG_COUNT entries renumbered, and
// neutralisedConfig. Before each process Git reads the configuration of the directory
// and returns an *UnsafeConfigError, starting nothing else, when repository scope sets a
// key of refusedConfig. Git writes nothing to standard output or standard error. It
// holds no mutable state and is safe for concurrent use.
type Git struct {
	exe        string
	remote     *remoteURL
	pass       []string
	inherited  []configEntry
	sshCommand bool
}

// GitError reports a git process that exited with a non-zero status.
type GitError struct {
	// Subcommand is the git subcommand, for example "fetch".
	Subcommand string
	// ExitCode is git's exit status.
	ExitCode int
	// Stderr is the end of git's standard error, at most 64 KiB starting at a line,
	// without the userinfo of any URL in it or of the registered address.
	Stderr string
}

// Error returns the subcommand, the exit status and the kept standard error.
func (e *GitError) Error() string {
	msg := fmt.Sprintf("stepkit: git %s exited with status %d", e.Subcommand, e.ExitCode)
	if s := strings.TrimSpace(e.Stderr); s != "" {
		msg += ": " + s
	}
	return msg
}

const (
	stderrLimit = 64 << 10
	waitDelay   = 2 * time.Second
)

// removedEnv holds the variables dropped from the base environment: those that redirect
// the repository or inject configuration, and those Git sets itself.
var removedEnv = map[string]bool{
	"GIT_DIR":                          true,
	"GIT_WORK_TREE":                    true,
	"GIT_INDEX_FILE":                   true,
	"GIT_OBJECT_DIRECTORY":             true,
	"GIT_ALTERNATE_OBJECT_DIRECTORIES": true,
	"GIT_COMMON_DIR":                   true,
	"GIT_NAMESPACE":                    true,
	"GIT_CONFIG":                       true,
	"GIT_CONFIG_PARAMETERS":            true,
	"GIT_IMPLICIT_WORK_TREE":           true,
	"GIT_PREFIX":                       true,
	"GIT_SHALLOW_FILE":                 true,
	"GIT_GRAFT_FILE":                   true,
	"GIT_REPLACE_REF_BASE":             true,
	"GIT_TERMINAL_PROMPT":              true,
	"LC_ALL":                           true,
	"GIT_ALLOW_PROTOCOL":               true,
}

// remoteSubcommands are the subcommands Run refuses because they contact a remote.
var remoteSubcommands = map[string]bool{
	"clone":        true,
	"fetch":        true,
	"fetch-pack":   true,
	"ls-remote":    true,
	"pull":         true,
	"push":         true,
	"remote":       true,
	"request-pull": true,
	"send-pack":    true,
	"submodule":    true,
}

// NewGit returns a Git for the options. It fails when the registered URL's transport is
// not https, ssh or file, when its host or user starts with "-", or when the base
// environment's GIT_CONFIG_COUNT entries are malformed; the error text contains no URL.
func NewGit(o GitOptions) (*Git, error) {
	g := &Git{exe: o.Executable}
	if g.exe == "" {
		g.exe = "git"
	}
	base := o.Env
	if base == nil {
		base = os.Environ()
	}
	var err error
	if g.pass, g.inherited, g.sshCommand, err = splitBaseEnv(base); err != nil {
		return nil, err
	}
	if o.RemoteURL != "" {
		if g.remote, err = parseRemoteURL(o.RemoteURL); err != nil {
			return nil, err
		}
	}
	return g, nil
}

// Run runs a git subcommand that contacts no remote in dir and returns its standard
// output. args[0] is the subcommand: global options before it and the subcommands in
// remoteSubcommands are refused. A non-zero exit returns the standard output with a
// *GitError; a cancelled ctx stops git and returns an error wrapping context.Cause(ctx).
func (g *Git) Run(ctx context.Context, dir string, args ...string) ([]byte, error) {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		return nil, errors.New("stepkit: git: the first argument must be a subcommand")
	}
	if remoteSubcommands[args[0]] {
		return nil, fmt.Errorf("stepkit: git %s contacts a remote; use Fetch, Push or LsRemote", args[0])
	}
	return g.run(ctx, dir, "", args, nil)
}

// RunOptions are the per-call extras of RunWith.
type RunOptions struct {
	// Stdin is git's standard input. Nil means empty.
	Stdin []byte
	// Env holds NAME=value entries added to the process environment. Only the names in
	// allowedRunEnv are accepted.
	Env []string
	// Config holds key=value entries added to the command-scope configuration after the
	// base environment's entries and before stepkit's own. Only the keys in
	// allowedRunConfig are accepted.
	Config []string
}

// allowedRunEnv lists the variable names RunOptions.Env accepts: the author and committer
// of a commit, and the attribute source (the variable form of git's --attr-source).
var allowedRunEnv = map[string]bool{
	"GIT_AUTHOR_NAME":     true,
	"GIT_AUTHOR_EMAIL":    true,
	"GIT_AUTHOR_DATE":     true,
	"GIT_COMMITTER_NAME":  true,
	"GIT_COMMITTER_EMAIL": true,
	"GIT_COMMITTER_DATE":  true,
	"GIT_ATTR_SOURCE":     true,
}

// allowedRunConfig lists the configuration keys RunOptions.Config accepts.
var allowedRunConfig = map[string]bool{
	"merge.directoryRenames": true,
	"i18n.commitEncoding":    true,
}

// RunWith is Run with the extras in o. An entry of o.Env or o.Config outside the
// allowlists, or without "=", is an error returned before any process starts; the error
// names the variable or key and never the value.
func (g *Git) RunWith(ctx context.Context, dir string, o RunOptions, args ...string) ([]byte, error) {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		return nil, errors.New("stepkit: git: the first argument must be a subcommand")
	}
	if remoteSubcommands[args[0]] {
		return nil, fmt.Errorf("stepkit: git %s contacts a remote; use Fetch, Push or LsRemote", args[0])
	}
	x := &runExtras{stdin: o.Stdin}
	for _, kv := range o.Env {
		name, _, ok := strings.Cut(kv, "=")
		if !ok || !allowedRunEnv[name] {
			return nil, fmt.Errorf("stepkit: git %s: environment variable %q is not allowed", args[0], name)
		}
		x.env = append(x.env, kv)
	}
	for _, kv := range o.Config {
		key, value, ok := strings.Cut(kv, "=")
		if !ok || !allowedRunConfig[key] {
			return nil, fmt.Errorf("stepkit: git %s: configuration key %q is not allowed", args[0], key)
		}
		x.config = append(x.config, configEntry{key, value})
	}
	return g.run(ctx, dir, "", args, x)
}

// runExtras are the validated extras of one RunWith call.
type runExtras struct {
	stdin  []byte
	env    []string
	config []configEntry
}

// Fetch runs "git fetch <options> --no-recurse-submodules -- <registered URL> <refspecs>"
// in dir and returns its standard output. Each option is one argument starting with "-",
// written --name=value when it takes a value. Errors are as for Run; without a registered
// URL Fetch fails before starting git.
func (g *Git) Fetch(ctx context.Context, dir string, options []string, refspecs ...string) ([]byte, error) {
	return g.remoteCommand(ctx, dir, "fetch", []string{"--no-recurse-submodules"}, options, refspecs)
}

// Push runs "git push <options> --no-recurse-submodules -- <registered URL> <refspecs>"
// in dir and returns its standard output. Options and errors are as for Fetch.
func (g *Git) Push(ctx context.Context, dir string, options []string, refspecs ...string) ([]byte, error) {
	return g.remoteCommand(ctx, dir, "push", []string{"--no-recurse-submodules"}, options, refspecs)
}

// LsRemote runs "git ls-remote <options> -- <registered URL> <patterns>" in dir and
// returns its standard output. Options and errors are as for Fetch.
func (g *Git) LsRemote(ctx context.Context, dir string, options []string, patterns ...string) ([]byte, error) {
	return g.remoteCommand(ctx, dir, "ls-remote", nil, options, patterns)
}

func (g *Git) remoteCommand(ctx context.Context, dir, sub string, fixed, options, operands []string) ([]byte, error) {
	if g.remote == nil {
		return nil, fmt.Errorf("stepkit: git %s: no remote URL is registered", sub)
	}
	for _, o := range options {
		if !strings.HasPrefix(o, "-") || o == "-" || o == "--" {
			return nil, fmt.Errorf("stepkit: git %s: %q is not a single option argument", sub, g.redact(o))
		}
	}
	args := make([]string, 0, 3+len(options)+len(fixed)+len(operands))
	args = append(args, sub)
	args = append(args, options...)
	args = append(args, fixed...)
	args = append(args, "--", g.remote.raw)
	args = append(args, operands...)
	return g.run(ctx, dir, g.remote.transport, args, nil)
}

func (g *Git) run(ctx context.Context, dir, protocol string, args []string, x *runExtras) ([]byte, error) {
	if ctx.Err() != nil {
		return nil, fmt.Errorf("stepkit: git %s: %w", args[0], context.Cause(ctx))
	}
	hooks, err := g.check(ctx, dir)
	if err != nil {
		return nil, err
	}
	if x == nil {
		x = &runExtras{}
	}
	env := g.environment(hooks, x.config, protocol)
	return g.start(ctx, dir, args, append(env, x.env...), x.stdin)
}

func (g *Git) start(ctx context.Context, dir string, args, env []string, stdin []byte) ([]byte, error) {
	var stdout bytes.Buffer
	stderr := &tailBuffer{limit: stderrLimit}
	cmd := exec.CommandContext(ctx, g.exe, args...) //nolint:gosec // G204: running the configured git with the caller's arguments is what Git is for.
	cmd.Dir = dir
	cmd.Env = env
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	cmd.Stdout = &stdout
	cmd.Stderr = stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			return err
		}
		return nil
	}
	cmd.WaitDelay = waitDelay
	err := cmd.Run()
	if err == nil {
		return stdout.Bytes(), nil
	}
	if ctx.Err() != nil {
		return nil, fmt.Errorf("stepkit: git %s: %w", args[0], context.Cause(ctx))
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.Exited() {
		return stdout.Bytes(), &GitError{Subcommand: args[0], ExitCode: exitErr.ExitCode(), Stderr: g.redact(stderr.String())}
	}
	return nil, fmt.Errorf("stepkit: git %s: %w", args[0], err)
}

// redact removes the userinfo of every URL in s, and the registered address's userinfo
// wherever it is written before the address's host.
func (g *Git) redact(s string) string {
	s = urlUserinfo.ReplaceAllString(s, "${1}")
	if g.remote != nil {
		s = g.remote.redact(s)
	}
	return s
}

// environment returns the environment of one git process: the kept base variables, the
// command-scope configuration (empty credential.helper, the inherited entries, caller,
// neutralised entries, extra) and the variables Git sets.
func (g *Git) environment(extra, caller []configEntry, protocol string) []string {
	entries := make([]configEntry, 0, 2+len(g.inherited)+len(caller)+len(neutralisedConfig)+len(extra))
	entries = append(entries, configEntry{"credential.helper", ""})
	entries = append(entries, g.inherited...)
	entries = append(entries, caller...)
	entries = append(entries, neutralisedConfig...)
	if !g.sshCommand {
		entries = append(entries, configEntry{"core.sshCommand", "ssh"})
	}
	entries = append(entries, extra...)
	env := make([]string, 0, len(g.pass)+2*len(entries)+4)
	env = append(env, g.pass...)
	env = append(env, "GIT_CONFIG_COUNT="+strconv.Itoa(len(entries)))
	for i, e := range entries {
		n := strconv.Itoa(i)
		env = append(env, "GIT_CONFIG_KEY_"+n+"="+e.key, "GIT_CONFIG_VALUE_"+n+"="+e.value)
	}
	return append(env, "GIT_TERMINAL_PROMPT=0", "LC_ALL=C", "GIT_ALLOW_PROTOCOL="+protocol)
}

// splitBaseEnv separates the base environment into the variables passed on unchanged and
// the GIT_CONFIG_COUNT entries, and reports whether GIT_SSH_COMMAND is present. A later
// duplicate of a variable wins, as it does for os/exec.
func splitBaseEnv(base []string) (pass []string, inherited []configEntry, sshCommand bool, err error) {
	configVars := make(map[string]string)
	for _, kv := range base {
		name, value, ok := strings.Cut(kv, "=")
		switch {
		case !ok || removedEnv[name]:
		case name == "GIT_CONFIG_COUNT" || strings.HasPrefix(name, "GIT_CONFIG_KEY_") || strings.HasPrefix(name, "GIT_CONFIG_VALUE_"):
			configVars[name] = value
		default:
			sshCommand = sshCommand || name == "GIT_SSH_COMMAND"
			pass = append(pass, kv)
		}
	}
	countText, ok := configVars["GIT_CONFIG_COUNT"]
	if !ok || countText == "" {
		return pass, nil, sshCommand, nil
	}
	count, convErr := strconv.Atoi(countText)
	if convErr != nil || count < 0 {
		return nil, nil, false, errors.New("stepkit: base environment: GIT_CONFIG_COUNT is not a non-negative integer")
	}
	for i := range count {
		n := strconv.Itoa(i)
		key, hasKey := configVars["GIT_CONFIG_KEY_"+n]
		value, hasValue := configVars["GIT_CONFIG_VALUE_"+n]
		if !hasKey || !hasValue {
			return nil, nil, false, fmt.Errorf("stepkit: base environment: GIT_CONFIG_KEY_%s or GIT_CONFIG_VALUE_%s is missing", n, n)
		}
		inherited = append(inherited, configEntry{key, value})
	}
	return pass, inherited, sshCommand, nil
}

// remoteURL is a registered remote address.
type remoteURL struct {
	raw       string
	transport string
	host      string
	// hosts are the forms of host that git and ssh write after the userinfo: as written,
	// without the port, and without the brackets of an IPv6 address.
	hosts []string
	// userinfo holds the userinfo as written and, when it differs, percent-decoded.
	userinfo []string
	// nick reports an address without "/", for which git also reads the legacy remote
	// file named after it.
	nick bool
}

var (
	schemeSyntax = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9+.-]*$`)
	helperSyntax = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9+.-]*::`)
	// urlUserinfo matches a URL's scheme and userinfo: after "://", up to the last "@"
	// before the next "/" or white space.
	urlUserinfo = regexp.MustCompile(`([A-Za-z][A-Za-z0-9+.-]*://)[^/\s]*@`)
)

func parseRemoteURL(raw string) (*remoteURL, error) {
	fail := func(reason string) error { return fmt.Errorf("stepkit: registered remote URL: %s", reason) }
	if strings.IndexFunc(raw, func(c rune) bool { return c < 0x20 || c == 0x7f }) >= 0 {
		return nil, fail("contains a control character")
	}
	if helperSyntax.MatchString(raw) {
		return nil, fail("names a remote helper; want an https, ssh or file URL")
	}
	r := &remoteURL{raw: raw}
	var authority string
	if scheme, rest, ok := strings.Cut(raw, "://"); ok {
		if !schemeSyntax.MatchString(scheme) {
			return nil, fail("malformed scheme")
		}
		if scheme != "https" && scheme != "ssh" && scheme != "file" {
			return nil, fail(fmt.Sprintf("transport %q is not allowed; want https, ssh or file", scheme))
		}
		r.transport = scheme
		authority, _, _ = strings.Cut(rest, "/")
	} else {
		colon := strings.IndexByte(raw, ':')
		if colon < 0 || strings.Contains(raw[:colon], "/") {
			return nil, fail("not an https, ssh or file URL or an scp-like ssh address")
		}
		if colon+1 == len(raw) {
			return nil, fail("scp-like address without a path")
		}
		r.transport = "ssh"
		authority = raw[:colon]
		r.nick = !strings.Contains(raw, "/")
	}
	r.host = authority
	if at := strings.LastIndexByte(authority, '@'); at >= 0 {
		info := authority[:at]
		r.host = authority[at+1:]
		r.userinfo = append(r.userinfo, info)
		if decoded, err := url.PathUnescape(info); err == nil && decoded != info {
			r.userinfo = append(r.userinfo, decoded)
		}
		if strings.HasPrefix(info, "-") {
			return nil, fail("user starts with \"-\"")
		}
	}
	if strings.HasPrefix(r.host, "-") {
		return nil, fail("host starts with \"-\"")
	}
	if r.host == "" && r.transport != "file" {
		return nil, fail("no host")
	}
	r.hosts = []string{r.host}
	if strings.HasPrefix(r.host, "[") {
		if end := strings.IndexByte(r.host, ']'); end > 0 {
			r.hosts = append(r.hosts, r.host[:end+1], r.host[1:end])
		}
	} else if colon := strings.LastIndexByte(r.host, ':'); colon >= 0 {
		r.hosts = append(r.hosts, r.host[:colon])
	}
	return r, nil
}

// redact removes the registered URL's userinfo from s: every "<userinfo>@<host>" becomes
// "<host>" for each form of the host, and a userinfo that carries a password is removed
// wherever it appears.
func (r *remoteURL) redact(s string) string {
	for _, info := range r.userinfo {
		for _, host := range r.hosts {
			s = strings.ReplaceAll(s, info+"@"+host, host)
		}
		if strings.Contains(info, ":") {
			s = strings.ReplaceAll(s, info, "")
		}
	}
	return s
}

// stripUserinfo removes the userinfo from a URL or an scp-like address and returns any
// other string unchanged.
func stripUserinfo(s string) string {
	if i := strings.Index(s, "://"); i >= 0 {
		start := i + len("://")
		end := len(s)
		if j := strings.IndexByte(s[start:], '/'); j >= 0 {
			end = start + j
		}
		if at := strings.LastIndexByte(s[start:end], '@'); at >= 0 {
			return s[:start] + s[start+at+1:]
		}
		return s
	}
	colon := strings.IndexByte(s, ':')
	if colon < 0 || strings.Contains(s[:colon], "/") {
		return s
	}
	if at := strings.LastIndexByte(s[:colon], '@'); at >= 0 {
		return s[at+1:]
	}
	return s
}

// tailBuffer keeps the last limit bytes written to it.
type tailBuffer struct {
	limit     int
	buf       []byte
	truncated bool
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	n := len(p)
	if len(p) >= b.limit {
		b.buf = append(b.buf[:0], p[len(p)-b.limit:]...)
		b.truncated = true
		return n, nil
	}
	if over := len(b.buf) + len(p) - b.limit; over > 0 {
		b.buf = b.buf[:copy(b.buf, b.buf[over:])]
		b.truncated = true
	}
	b.buf = append(b.buf, p...)
	return n, nil
}

// String returns the kept bytes; after truncation it starts at the first whole line, so no
// partial secret is left at the start.
func (b *tailBuffer) String() string {
	s := b.buf
	if b.truncated {
		if i := bytes.IndexByte(s, '\n'); i >= 0 {
			s = s[i+1:]
		}
	}
	return string(s)
}
