package stepkit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

const emptyBlob = "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391"

// fixture is a test directory with a git environment isolated from the host's global and
// system configuration.
type fixture struct {
	t   *testing.T
	dir string
	env []string
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	dir := t.TempDir()
	fx := &fixture{t: t, dir: dir}
	global := fx.path("global.gitconfig")
	fx.write(global, "[user]\n\tname = Step Test\n\temail = step@example.invalid\n"+
		"[init]\n\tdefaultBranch = main\n[protocol \"file\"]\n\tallow = always\n")
	fx.env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "GIT_CONFIG_GLOBAL=" + global, "GIT_CONFIG_NOSYSTEM=1"}
	if tmp := os.Getenv("TMPDIR"); tmp != "" {
		fx.env = append(fx.env, "TMPDIR="+tmp)
	}
	return fx
}

func (fx *fixture) path(elem ...string) string {
	return filepath.Join(append([]string{fx.dir}, elem...)...)
}

func (fx *fixture) write(path, content string) {
	fx.t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		fx.t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		fx.t.Fatal(err)
	}
}

// run runs plain git, without Git, in dir with the fixture environment plus extraEnv.
func (fx *fixture) run(dir, stdin string, extraEnv []string, args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(slices.Clone(fx.env), extraEnv...)
	cmd.Stdin = strings.NewReader(stdin)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return stdout.String(), fmt.Errorf("git %q: %w: %s", args, err, stderr.String())
	}
	return stdout.String(), nil
}

// git runs plain git and fails the test when it fails.
func (fx *fixture) git(dir string, args ...string) string {
	fx.t.Helper()
	out, err := fx.run(dir, "", nil, args...)
	if err != nil {
		fx.t.Fatal(err)
	}
	return strings.TrimSpace(out)
}

func (fx *fixture) gitInput(dir, stdin string, args ...string) string {
	fx.t.Helper()
	out, err := fx.run(dir, stdin, nil, args...)
	if err != nil {
		fx.t.Fatal(err)
	}
	return strings.TrimSpace(out)
}

// repo creates a repository with one empty commit on main.
func (fx *fixture) repo(name string) string {
	fx.t.Helper()
	p := fx.path(name)
	fx.git(fx.dir, "init", "-q", p)
	fx.git(p, "commit", "-q", "--allow-empty", "-m", "init")
	return p
}

func (fx *fixture) bare(name string) string {
	fx.t.Helper()
	p := fx.path(name)
	fx.git(fx.dir, "init", "-q", "--bare", p)
	return p
}

func (fx *fixture) commitFile(repo, name, content string) {
	fx.t.Helper()
	fx.write(filepath.Join(repo, name), content)
	fx.git(repo, "add", name)
	fx.git(repo, "commit", "-q", "-m", name)
}

func (fx *fixture) hasRef(dir, ref string) bool {
	_, err := fx.run(dir, "", nil, "show-ref", "--verify", "--quiet", ref)
	return err == nil
}

// program writes a shell script named marker that appends a line with its name and
// arguments to the marker file, then runs body, and returns its path.
func (fx *fixture) program(marker, body string) string {
	return fx.programAt(fx.path("programs", marker), marker, body)
}

func (fx *fixture) programAt(path, marker, body string) string {
	fx.t.Helper()
	script := fmt.Sprintf("#!/bin/sh\necho \"$(basename \"$0\") $*\" >> '%s'\n%s\n", fx.path(marker+".ran"), body)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		fx.t.Fatal(err)
	}
	if err := writeProgram(path, script); err != nil {
		fx.t.Fatal(err)
	}
	return path
}

// writeProgram writes an executable file holding syscall.ForkLock for reading: a process
// forked while the file is open for writing keeps the descriptor until it executes, and
// an exec of the file in that window fails with ETXTBSY.
func writeProgram(path, content string) error {
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		return err
	}
	return os.Chmod(path, 0o755)
}

func (fx *fixture) ran(marker string) bool {
	_, err := os.Stat(fx.path(marker + ".ran"))
	return err == nil
}

// marks returns the first word of every line the programs of marker wrote.
func (fx *fixture) marks(marker string) map[string]bool {
	data, err := os.ReadFile(fx.path(marker + ".ran"))
	if err != nil {
		return nil
	}
	got := make(map[string]bool)
	for line := range strings.Lines(string(data)) {
		if f := strings.Fields(line); len(f) > 0 {
			got[f[0]] = true
		}
	}
	return got
}

func (fx *fixture) runner(url string, extraEnv ...string) *Git {
	fx.t.Helper()
	g, err := NewGit(GitOptions{RemoteURL: url, Env: append(slices.Clone(fx.env), extraEnv...)})
	if err != nil {
		fx.t.Fatal(err)
	}
	return g
}

func fileURL(path string) string { return "file://" + path }

// authServer starts an HTTPS server that answers every request with 401 and returns a
// repository URL on it; git needs GIT_SSL_NO_VERIFY=1 to talk to it.
func authServer(t *testing.T) string {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("WWW-Authenticate", `Basic realm="stepkit"`)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(srv.Close)
	return srv.URL + "/repo.git"
}

// alive reports whether process pid exists and is not a zombie: a test running as PID 1 in
// a container never reaps the processes that were reparented to it.
func alive(pid int) bool {
	if syscall.Kill(pid, 0) != nil {
		return false
	}
	stat, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return true
	}
	end := bytes.LastIndexByte(stat, ')')
	return end < 0 || end+2 >= len(stat) || stat[end+2] != 'Z'
}

func requireGitError(t *testing.T, err error) *GitError {
	t.Helper()
	var gitErr *GitError
	if !errors.As(err, &gitErr) {
		t.Fatalf("got error %v, want a *GitError", err)
	}
	return gitErr
}

// commandEntries returns the command-scope entries of git config --list --show-scope -z
// as key=value, in order.
func commandEntries(t *testing.T, out []byte) []string {
	t.Helper()
	fields := strings.Split(string(out), "\x00")
	var entries []string
	for i := 0; i+1 < len(fields); i += 2 {
		if fields[i] == "command" {
			key, value, _ := strings.Cut(fields[i+1], "\n")
			entries = append(entries, key+"="+value)
		}
	}
	return entries
}

// TestGitKeepsSandboxGitConfig checks that Git keeps the credential helper and ssh command
// the sandbox environment sets, clears the helpers of configuration files, and drops the
// variables that redirect the repository or inject configuration.
func TestGitKeepsSandboxGitConfig(t *testing.T) {
	t.Parallel()

	t.Run("command-scope entries", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		repo := fx.repo("repo")
		helper := fx.program("sandbox-helper", "")
		fx.git(repo, "config", "hook.lint.command", fx.program("hook", ""))
		fx.git(repo, "config", "hook.lint.event", "pre-commit")
		g := fx.runner("",
			"GIT_CONFIG_COUNT=2",
			"GIT_CONFIG_KEY_0=credential.helper", "GIT_CONFIG_VALUE_0=",
			"GIT_CONFIG_KEY_1=credential.helper", "GIT_CONFIG_VALUE_1="+helper,
			"GIT_SSH_COMMAND=/sandbox/bin/ssh -o UserKnownHostsFile=/sandbox/known_hosts")
		out, err := g.Run(t.Context(), repo, "config", "--list", "--show-scope", "-z")
		if err != nil {
			t.Fatal(err)
		}
		entries := commandEntries(t, out)
		want := []string{"credential.helper=", "credential.helper=", "credential.helper=" + helper}
		if len(entries) < len(want) || !slices.Equal(entries[:len(want)], want) {
			t.Fatalf("command-scope entries start %q, want %q", entries, want)
		}
		if i := slices.Index(entries, "hook.lint.enabled=false"); i < len(want) {
			t.Errorf("command-scope entries %q lack hook.lint.enabled=false after the helpers", entries)
		}
		for _, e := range entries {
			if strings.HasPrefix(e, "core.sshcommand=") {
				t.Errorf("Git set %s although the environment has GIT_SSH_COMMAND", e)
			}
		}
	})

	t.Run("ssh command", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		repo := fx.repo("repo")
		sandboxSSH := fx.program("sandbox-ssh", "exit 255")
		fx.git(repo, "config", "core.sshCommand", fx.program("repo-ssh", "exit 255"))
		g := fx.runner("ssh://stepkit.invalid/repo.git", "GIT_SSH_COMMAND="+sandboxSSH+" -o SandboxOption=yes")
		_, err := g.LsRemote(t.Context(), repo, nil)
		requireGitError(t, err)
		data, _ := os.ReadFile(fx.path("sandbox-ssh.ran"))
		if !strings.Contains(string(data), "-o SandboxOption=yes") || !strings.Contains(string(data), "stepkit.invalid") {
			t.Errorf("the ssh command of the environment was not used unchanged; it recorded %q", data)
		}
		if fx.ran("repo-ssh") {
			t.Error("core.sshCommand of the repository ran")
		}
	})

	t.Run("credential helpers", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		url := authServer(t)
		repo := fx.repo("repo")
		fx.git(repo, "config", "credential.helper", fx.program("repo-helper", ""))
		tls := "GIT_SSL_NO_VERIFY=1"
		if _, err := fx.run(repo, "", []string{tls, "GIT_TERMINAL_PROMPT=0"}, "ls-remote", "--", url); err == nil {
			t.Fatal("control: ls-remote against the 401 server succeeded")
		}
		if !fx.ran("repo-helper") {
			t.Fatal("control: plain git did not consult the repository's credential helper; the fixture is broken")
		}
		if err := os.Remove(fx.path("repo-helper.ran")); err != nil {
			t.Fatal(err)
		}

		_, err := fx.runner(url, tls).LsRemote(t.Context(), repo, nil)
		requireGitError(t, err)
		if fx.ran("repo-helper") {
			t.Fatal("the repository's credential helper was consulted without sandbox entries")
		}

		sandboxHelper := fx.program("sandbox-helper", "")
		g := fx.runner(url, tls,
			"GIT_CONFIG_COUNT=2",
			"GIT_CONFIG_KEY_0=credential.helper", "GIT_CONFIG_VALUE_0=",
			"GIT_CONFIG_KEY_1=credential.helper", "GIT_CONFIG_VALUE_1="+sandboxHelper)
		_, err = g.LsRemote(t.Context(), repo, nil)
		requireGitError(t, err)
		if !fx.ran("sandbox-helper") {
			t.Error("the credential helper of the environment was not consulted")
		}
		if fx.ran("repo-helper") {
			t.Error("the repository's credential helper was consulted")
		}
	})

	t.Run("removed variables", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		repo := fx.repo("repo")
		fx.commitFile(repo, "f", "content\n")
		decoy := fx.repo("decoy")
		decoyBlob := fx.gitInput(decoy, "decoy only\n", "hash-object", "-w", "--stdin")
		decoyConfig := fx.path("decoy.gitconfig")
		fx.write(decoyConfig, "[stepkit]\n\tmarker = decoy\n")
		shallow := fx.path("shallow")
		fx.write(shallow, fx.git(repo, "rev-parse", "HEAD")+"\n")
		realGitDir, err := filepath.EvalSymlinks(filepath.Join(repo, ".git"))
		if err != nil {
			t.Fatal(err)
		}
		realTop := filepath.Dir(realGitDir)

		cases := []struct {
			variable string
			args     []string
			// kept reports whether the output shows the variable had no effect.
			kept func(out string, err error) bool
		}{
			{
				"GIT_DIR=" + filepath.Join(decoy, ".git"),
				[]string{"rev-parse", "--absolute-git-dir"},
				func(out string, err error) bool { return err == nil && out == realGitDir },
			},
			{
				"GIT_WORK_TREE=" + decoy,
				[]string{"rev-parse", "--show-toplevel"},
				func(out string, err error) bool { return err == nil && out == realTop },
			},
			{
				"GIT_COMMON_DIR=" + filepath.Join(decoy, ".git"),
				[]string{"rev-parse", "--git-common-dir"},
				func(out string, err error) bool { return err == nil && out == ".git" },
			},
			{
				"GIT_INDEX_FILE=" + fx.path("no-index"),
				[]string{"ls-files"},
				func(out string, err error) bool { return err == nil && out == "f" },
			},
			{
				"GIT_OBJECT_DIRECTORY=" + filepath.Join(decoy, ".git", "objects"),
				[]string{"cat-file", "-e", "HEAD:f"},
				func(_ string, err error) bool { return err == nil },
			},
			{
				"GIT_ALTERNATE_OBJECT_DIRECTORIES=" + filepath.Join(decoy, ".git", "objects"),
				[]string{"cat-file", "-e", decoyBlob},
				func(_ string, err error) bool { return err != nil },
			},
			{
				"GIT_NAMESPACE=stepkit",
				[]string{"upload-pack", "--advertise-refs", "."},
				func(out string, err error) bool { return err == nil && strings.Contains(out, "refs/heads/main") },
			},
			{
				"GIT_CONFIG=" + decoyConfig,
				[]string{"config", "--list", "--name-only"},
				func(out string, err error) bool { return err == nil && !strings.Contains(out, "stepkit.marker") },
			},
			{
				"GIT_CONFIG_PARAMETERS='stepkit.marker'='decoy'",
				[]string{"config", "--get", "stepkit.marker"},
				func(_ string, err error) bool { return err != nil },
			},
			{
				"GIT_SHALLOW_FILE=" + shallow,
				[]string{"rev-list", "--count", "HEAD"},
				func(out string, err error) bool { return err == nil && out == "2" },
			},
		}
		for _, c := range cases {
			plainOut, plainErr := fx.run(repo, "", []string{c.variable}, c.args...)
			if c.kept(strings.TrimSpace(plainOut), plainErr) {
				t.Errorf("control: %s has no effect on plain git %q; the fixture is broken", c.variable, c.args)
				continue
			}
			out, err := fx.runner("", c.variable).Run(t.Context(), repo, c.args...)
			if errors.Is(err, ErrUnsafeConfig) || !c.kept(strings.TrimSpace(string(out)), err) {
				t.Errorf("with %s, git %q gave %q, %v", c.variable, c.args, out, err)
			}
		}
	})
}

// TestGitRemoteUsesRegisteredURL checks that the remote methods reach only the registered
// URL, that Run and a Git without a URL refuse to contact a remote, which URLs NewGit
// accepts, and that URL userinfo never appears in an error.
func TestGitRemoteUsesRegisteredURL(t *testing.T) {
	t.Parallel()

	t.Run("registered repository only", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		registered := fx.bare("registered")
		decoy := fx.bare("decoy")
		seed := fx.repo("seed")
		fx.git(seed, "push", "-q", fileURL(registered), "HEAD:refs/heads/registered-only")
		fx.git(seed, "push", "-q", fileURL(decoy), "HEAD:refs/heads/decoy-only")
		clone := fx.repo("clone")
		fx.git(clone, "remote", "add", "origin", fileURL(decoy))
		g := fx.runner(fileURL(registered))

		out, err := g.LsRemote(t.Context(), clone, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(out), "refs/heads/registered-only") || strings.Contains(string(out), "decoy-only") {
			t.Errorf("LsRemote listed %q", out)
		}
		if _, err := g.Fetch(t.Context(), clone, nil, "+refs/heads/*:refs/remotes/fetched/*"); err != nil {
			t.Fatal(err)
		}
		if !fx.hasRef(clone, "refs/remotes/fetched/registered-only") || fx.hasRef(clone, "refs/remotes/fetched/decoy-only") {
			t.Error("Fetch did not fetch from the registered repository only")
		}
		if _, err := g.Push(t.Context(), clone, []string{"--quiet"}, "HEAD:refs/heads/pushed"); err != nil {
			t.Fatal(err)
		}
		if !fx.hasRef(registered, "refs/heads/pushed") || fx.hasRef(decoy, "refs/heads/pushed") {
			t.Error("Push did not push to the registered repository only")
		}
	})

	t.Run("Run refuses remote subcommands", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		decoy := fx.bare("decoy")
		clone := fx.repo("clone")
		fx.git(clone, "remote", "add", "origin", fileURL(decoy))
		g := fx.runner(fileURL(decoy))
		subs := []string{"fetch", "pull", "push", "ls-remote", "clone", "remote", "submodule"}
		for sub := range remoteSubcommands {
			if !slices.Contains(subs, sub) {
				subs = append(subs, sub)
			}
		}
		for _, sub := range subs {
			_, err := g.Run(t.Context(), clone, sub, "origin")
			if err == nil || errors.As(err, new(*GitError)) || !strings.Contains(err.Error(), sub) {
				t.Errorf("Run(%s) = %v, want a refusal naming it", sub, err)
			}
		}
		for _, args := range [][]string{{}, {"-c", "core.pager=cat", "status"}, {"--git-dir=.git", "status"}} {
			if _, err := g.Run(t.Context(), clone, args...); err == nil {
				t.Errorf("Run(%q) succeeded, want a refusal", args)
			}
		}
		if fx.hasRef(clone, "refs/remotes/origin/main") {
			t.Error("a refused subcommand reached the remote")
		}
	})

	t.Run("remote methods refused", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		registered := fx.bare("registered")
		clone := fx.repo("clone")
		noURL := fx.runner("")
		g := fx.runner(fileURL(registered))
		calls := map[string]func() error{
			"Fetch without URL":    func() error { _, err := noURL.Fetch(t.Context(), clone, nil, "main"); return err },
			"Push without URL":     func() error { _, err := noURL.Push(t.Context(), clone, nil, "HEAD:refs/heads/x"); return err },
			"LsRemote without URL": func() error { _, err := noURL.LsRemote(t.Context(), clone, nil); return err },
			"operand as option": func() error {
				_, err := g.Push(t.Context(), clone, []string{"origin"}, "HEAD:refs/heads/x")
				return err
			},
			"double dash option": func() error { _, err := g.Fetch(t.Context(), clone, []string{"--"}, "main"); return err },
		}
		for name, call := range calls {
			if err := call(); err == nil || errors.As(err, new(*GitError)) {
				t.Errorf("%s: got %v, want a refusal before git starts", name, err)
			}
		}
		if fx.hasRef(registered, "refs/heads/x") {
			t.Error("a refused call pushed")
		}
	})

	t.Run("transports", func(t *testing.T) {
		t.Parallel()
		accepted := []string{
			"https://example.invalid/owner/repo.git",
			"https://user:token@example.invalid/owner/repo.git",
			"ssh://git@example.invalid:22/owner/repo.git",
			"git@example.invalid:owner/repo.git",
			"example.invalid:repo",
			"file:///srv/repo.git",
		}
		for _, u := range accepted {
			if _, err := NewGit(GitOptions{RemoteURL: u, Env: []string{}}); err != nil {
				t.Errorf("NewGit(%q) = %v, want success", u, err)
			}
		}
		refused := []string{
			"http://user:s3cret@example.invalid/repo.git",
			"git://example.invalid/repo.git",
			"ftp://user:s3cret@example.invalid/repo.git",
			"HTTPS://example.invalid/repo.git",
			"git+ssh://example.invalid/repo.git",
			"ext::sh -c true",
			"https::https://user:s3cret@example.invalid/repo.git",
			"/srv/repo.git",
			"./repo.git",
			"ssh://-oProxyCommand=true/repo.git",
			"ssh://-user:s3cret@example.invalid/repo.git",
			"-oProxyCommand=true:repo",
			"-user@example.invalid:repo",
			"https:///repo.git",
			"git@example.invalid:",
			"https://example.invalid/re\npo.git",
			"user:s3cret@host\x7f:repo",
		}
		for _, u := range refused {
			_, err := NewGit(GitOptions{RemoteURL: u, Env: []string{}})
			if err == nil {
				t.Errorf("NewGit(%q) succeeded, want a refusal", u)
				continue
			}
			if strings.Contains(err.Error(), "s3cret") || strings.Contains(err.Error(), "example.invalid") {
				t.Errorf("NewGit(%q) error %q shows the URL", u, err)
			}
		}
	})

	t.Run("userinfo never in errors", func(t *testing.T) {
		t.Parallel()
		for _, c := range []struct{ url, userinfo, secret string }{
			{"ssh://user:s3cret@stepkit.invalid/repo.git", "user:s3cret", "s3cret"},
			{"ssh://t0ken@stepkit.invalid/repo.git", "t0ken", "t0ken"},
			{"ssh://t0ken@stepkit.invalid:2222/repo.git", "t0ken", "t0ken"},
			{"t0ken@stepkit.invalid:repo.git", "t0ken", "t0ken"},
		} {
			fx := newFixture(t)
			repo := fx.repo("repo")
			ssh := fx.programAt(fx.path("bin", "ssh"), "ssh-args",
				`echo "ssh saw: $*" >&2; echo "mirror: https://m1rror:pw@mirror.invalid/repo.git" >&2; exit 255`)
			g := fx.runner(c.url, "GIT_SSH_COMMAND="+ssh)
			_, err := g.LsRemote(t.Context(), repo, nil)
			gitErr := requireGitError(t, err)
			data, _ := os.ReadFile(fx.path("ssh-args.ran"))
			if !strings.Contains(string(data), c.userinfo+"@stepkit.invalid") {
				t.Fatalf("%s: the fake ssh recorded %q; the fixture does not put the userinfo into git's output", c.url, data)
			}
			for _, kept := range []string{"ssh saw:", "stepkit.invalid", "https://mirror.invalid/repo.git"} {
				if !strings.Contains(gitErr.Stderr, kept) {
					t.Errorf("%s: GitError.Stderr %q lost %q of the ssh output", c.url, gitErr.Stderr, kept)
				}
			}
			for _, secret := range []string{c.secret, "m1rror", ":pw@"} {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("%s: error %q contains the userinfo %q", c.url, err, secret)
				}
			}
		}
	})

	t.Run("redaction", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			url, stderr string
			gone, kept  []string
		}{
			{
				url:    "ssh://t0ken@stepkit.invalid:2222/repo.git",
				stderr: "t0ken@stepkit.invalid: Permission denied (publickey).\nfatal: Could not read from remote repository.\n",
				gone:   []string{"t0ken"},
				kept:   []string{"stepkit.invalid: Permission denied", "Could not read from remote repository"},
			},
			{
				url:    "ssh://t0ken@[2001:db8::1]:2222/repo.git",
				stderr: "t0ken@2001:db8::1: Permission denied (publickey).\nssh://t0ken@[2001:db8::1]:2222/repo.git\n",
				gone:   []string{"t0ken"},
				kept:   []string{"2001:db8::1: Permission denied", "ssh://[2001:db8::1]:2222/repo.git"},
			},
			{
				url:    "https://example.invalid/repo.git",
				stderr: "error: bad url.https://other:pw@mirror.invalid/.insteadof\nwarning: see ssh://u2@h2.invalid:22/x and HTTPS://u3:p3@h3.invalid\n",
				gone:   []string{"other:pw", "u2@", "u3:p3"},
				kept:   []string{"url.https://mirror.invalid/.insteadof", "ssh://h2.invalid:22/x", "HTTPS://h3.invalid"},
			},
			{
				url:    "",
				stderr: "fatal: unable to access 'https://user:s3cret@other.invalid/repo.git/': The requested URL returned error: 403\n",
				gone:   []string{"user:s3cret"},
				kept:   []string{"'https://other.invalid/repo.git/'", "error: 403"},
			},
		}
		for _, c := range cases {
			g, err := NewGit(GitOptions{RemoteURL: c.url, Env: []string{}})
			if err != nil {
				t.Fatal(err)
			}
			got := g.redact(c.stderr)
			for _, s := range c.gone {
				if strings.Contains(got, s) {
					t.Errorf("registered %q: redacted stderr %q still contains %q", c.url, got, s)
				}
			}
			for _, s := range c.kept {
				if !strings.Contains(got, s) {
					t.Errorf("registered %q: redacted stderr %q lost %q", c.url, got, s)
				}
			}
		}
	})
}

// TestGitProcess checks the process contract: empty standard input, GitError with a
// bounded standard error, and cancellation through the context.
func TestGitProcess(t *testing.T) {
	t.Parallel()

	t.Run("empty stdin and exit status", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		repo := fx.repo("repo")
		g := fx.runner("")
		out, err := g.Run(t.Context(), repo, "hash-object", "--stdin")
		if err != nil || strings.TrimSpace(string(out)) != emptyBlob {
			t.Errorf("hash-object --stdin = %q, %v; want the empty blob", out, err)
		}
		_, err = g.Run(t.Context(), repo, "rev-parse", "--verify", "--end-of-options", "refs/heads/none")
		gitErr := requireGitError(t, err)
		if gitErr.Subcommand != "rev-parse" || gitErr.ExitCode != 128 || !strings.Contains(gitErr.Stderr, "fatal") {
			t.Errorf("GitError = %+v", gitErr)
		}
	})

	t.Run("bounded stderr", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		registered := fx.bare("registered")
		repo := fx.repo("repo")
		noisy := fx.program("noisy", `i=0; while [ $i -lt 2000 ]; do echo "filler line $i of the noisy upload-pack" >&2; i=$((i+1)); done; echo last-line >&2; exit 1`)
		_, err := fx.runner(fileURL(registered)).Fetch(t.Context(), repo, []string{"--upload-pack=" + noisy}, "main")
		gitErr := requireGitError(t, err)
		if len(gitErr.Stderr) > stderrLimit || !strings.Contains(gitErr.Stderr, "last-line") {
			t.Errorf("kept %d bytes of stderr, last-line kept: %v", len(gitErr.Stderr), strings.Contains(gitErr.Stderr, "last-line"))
		}
		if !strings.HasPrefix(gitErr.Stderr, "filler line") {
			t.Errorf("kept stderr does not start at a line: %.40q", gitErr.Stderr)
		}
	})

	t.Run("cancel", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		registered := fx.bare("registered")
		repo := fx.repo("repo")
		pidFile := fx.path("slow.pid")
		slow := fx.program("slow", fmt.Sprintf("echo $$ > '%[1]s.new' && mv '%[1]s.new' '%[1]s'; sleep 60", pidFile))
		ctx, cancel := context.WithCancelCause(t.Context())
		cause := errors.New("step stopped")
		go func() {
			for {
				if _, err := os.Stat(pidFile); err == nil {
					break
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(10 * time.Millisecond):
				}
			}
			cancel(cause)
		}()
		start := time.Now()
		_, err := fx.runner(fileURL(registered)).Fetch(ctx, repo, []string{"--upload-pack=" + slow}, "main")
		if !errors.Is(err, cause) {
			t.Errorf("got %v, want an error wrapping the cause", err)
		}
		if d := time.Since(start); d > 20*time.Second {
			t.Errorf("cancellation took %v", d)
		}
		data, err := os.ReadFile(pidFile)
		if err != nil {
			t.Fatal(err)
		}
		pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
		if err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for alive(pid) {
			if time.Now().After(deadline) {
				t.Fatalf("process %d that git started is still running after the cancellation", pid)
			}
			time.Sleep(20 * time.Millisecond)
		}
		if _, err := fx.runner("").Run(ctx, repo, "status"); !errors.Is(err, cause) {
			t.Errorf("Run with a cancelled context = %v, want the cause", err)
		}
	})

	t.Run("zombie counts as exited", func(t *testing.T) {
		t.Parallel()
		if _, err := os.Stat("/proc/self/stat"); err != nil {
			t.Skip("no /proc to tell a zombie apart")
		}
		cmd := exec.Command("true")
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = cmd.Wait() }()
		deadline := time.Now().Add(5 * time.Second)
		for alive(cmd.Process.Pid) {
			if time.Now().After(deadline) {
				t.Fatalf("process %d still counts as alive after it exited", cmd.Process.Pid)
			}
			time.Sleep(20 * time.Millisecond)
		}
		if syscall.Kill(cmd.Process.Pid, 0) != nil {
			t.Fatal("control: the exited child is already gone, not a zombie; the fixture is broken")
		}
	})
}
