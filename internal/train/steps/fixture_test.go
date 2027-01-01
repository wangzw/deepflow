package steps

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/vislake/speed/pkg/config"

	"github.com/wangzw/deepflow/internal/stepkit"
)

const (
	targetBranch = "main"
	fixtureEpoch = 1577836800
)

// isolatedGitEnv returns an environment that keeps git away from the user's and the
// system's configuration and from any repository above root, which is a directory of its
// own under the test's temporary directory.
func isolatedGitEnv(t *testing.T, root string) []string {
	t.Helper()
	home := filepath.Join(root, "home")
	xdg := filepath.Join(root, "xdg")
	for _, dir := range []string{home, xdg} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	global := filepath.Join(root, "gitconfig")
	if err := os.WriteFile(global, []byte("[user]\n\tuseConfigOnly = true\n[init]\n\tdefaultBranch = main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var env []string
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(name, "GIT_") || slices.Contains([]string{"HOME", "XDG_CONFIG_HOME", "EMAIL", "LC_ALL"}, name) {
			continue
		}
		env = append(env, kv)
	}
	return append(env,
		"HOME="+home,
		"XDG_CONFIG_HOME="+xdg,
		"GIT_CONFIG_GLOBAL="+global,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CEILING_DIRECTORIES="+filepath.Dir(root),
		"GIT_TERMINAL_PROMPT=0",
		"LC_ALL=C",
	)
}

// fixture is a project as the train's steps find it: a main clone with the target branch
// checked out and an uncommitted change, the unit's linked worktree on branch unit, a
// second worktree on branch other, the bare repository the registered URL addresses,
// and a decoy bare repository configured as the main clone's origin.
type fixture struct {
	t      *testing.T
	env    []string
	root   string
	remote string
	url    string
	decoy  string
	main   string
	loc    string
	other  string
	// base is the target branch's tip, on the main clone and the remote.
	base  string
	clock int
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	root := t.TempDir()
	f := &fixture{
		t:      t,
		env:    isolatedGitEnv(t, root),
		root:   root,
		remote: filepath.Join(root, "remote.git"),
		decoy:  filepath.Join(root, "decoy.git"),
		main:   filepath.Join(root, "main"),
	}
	f.url = "file://" + f.remote
	f.loc = filepath.Join(f.main, "worktrees", "unit")
	f.other = filepath.Join(f.main, "worktrees", "other")

	f.git(root, "init", "-q", "--bare", f.remote)
	f.git(root, "init", "-q", "--bare", f.decoy)
	decoySource := filepath.Join(root, "decoy-source")
	f.git(root, "init", "-q", decoySource)
	f.commit(decoySource, "decoy", map[string]string{"decoy.txt": "decoy\n"})
	f.git(decoySource, "push", "-q", "file://"+f.decoy, targetBranch)

	f.git(root, "init", "-q", f.main)
	f.write(f.main, ".git/info/exclude", "/worktrees/\n")
	f.base = f.commit(f.main, "base", map[string]string{"a.txt": "a\n", "d/b.txt": "b\n"})
	f.git(f.main, "push", "-q", f.url, targetBranch)
	f.git(f.main, "remote", "add", "origin", "file://"+f.decoy)
	f.git(f.main, "worktree", "add", "-q", "-b", "unit", f.loc, targetBranch)
	f.git(f.main, "worktree", "add", "-q", "-b", "other", f.other, targetBranch)
	f.write(f.main, "a.txt", "a\nuncommitted\n")
	return f
}

// run runs git in dir with extra environment entries and returns its standard output
// without the trailing newlines and an error that carries its standard error.
func (f *fixture) run(dir string, extra []string, args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(slices.Clone(f.env), extra...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	if err != nil {
		err = errors.New("git " + strings.Join(args, " ") + ": " + err.Error() + ": " + stderr.String())
	}
	return strings.TrimRight(stdout.String(), "\n"), err
}

// git runs git in dir and fails the test when it fails.
func (f *fixture) git(dir string, args ...string) string {
	f.t.Helper()
	out, err := f.run(dir, nil, args...)
	if err != nil {
		f.t.Fatal(err)
	}
	return out
}

func (f *fixture) write(dir, path, content string) {
	f.t.Helper()
	full := filepath.Join(dir, path)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		f.t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		f.t.Fatal(err)
	}
}

// program writes an executable file holding syscall.ForkLock for reading: a process forked
// while the file is open for writing keeps the descriptor until it executes, and an exec of
// the file in that window fails with ETXTBSY.
func (f *fixture) program(path, content string) {
	f.t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		f.t.Fatal(err)
	}
	syscall.ForkLock.RLock()
	err := os.WriteFile(path, []byte(content), 0o644)
	syscall.ForkLock.RUnlock()
	if err == nil {
		err = os.Chmod(path, 0o755)
	}
	if err != nil {
		f.t.Fatal(err)
	}
}

// identity returns the author and committer of the next fixture commit: a fixed person
// and a date one minute after the previous commit's.
func (f *fixture) identity() []string {
	f.clock++
	date := strconv.Itoa(fixtureEpoch+f.clock*60) + " +0000"
	return []string{
		"GIT_AUTHOR_NAME=Dev", "GIT_AUTHOR_EMAIL=dev@example.invalid", "GIT_AUTHOR_DATE=" + date,
		"GIT_COMMITTER_NAME=Dev", "GIT_COMMITTER_EMAIL=dev@example.invalid", "GIT_COMMITTER_DATE=" + date,
	}
}

// commit writes files into the checkout dir, stages them and commits; without files the
// commit is empty. It returns the new commit.
func (f *fixture) commit(dir, message string, files map[string]string) string {
	f.t.Helper()
	paths := slices.Sorted(maps.Keys(files))
	for _, path := range paths {
		f.write(dir, path, files[path])
	}
	if len(paths) > 0 {
		f.git(dir, append([]string{"add", "--"}, paths...)...)
	}
	if _, err := f.run(dir, f.identity(), "commit", "-q", "--allow-empty", "-m", message); err != nil {
		f.t.Fatal(err)
	}
	return f.git(dir, "rev-parse", "HEAD")
}

// snapshot is the state of a checkout that a step leaves as it found it, or changes only
// where it says.
type snapshot struct {
	head      string
	index     string
	status    string
	refs      string
	private   []string
	fetchHead bool
}

// snapshot takes the state of the checkout dir: HEAD, the index, the status, every ref
// outside skipRefs, the files of its private git directory (for a main clone the top
// level of its git directory) and whether FETCH_HEAD exists.
func (f *fixture) snapshot(dir string, skipRefs ...string) snapshot {
	f.t.Helper()
	var s snapshot
	s.head = f.git(dir, "rev-parse", "--symbolic-full-name", "HEAD") + " " + f.git(dir, "rev-parse", "HEAD")
	s.index = f.git(dir, "ls-files", "--stage")
	s.status = f.git(dir, "--no-optional-locks", "status", "--porcelain", "--untracked-files=all")
	var refs []string
	for _, line := range strings.Split(f.git(dir, "for-each-ref", "--format=%(refname) %(objectname)"), "\n") {
		if !slices.ContainsFunc(skipRefs, func(p string) bool { return strings.HasPrefix(line, p) }) {
			refs = append(refs, line)
		}
	}
	s.refs = strings.Join(refs, "\n")
	gitDir := f.realPath(f.git(dir, "rev-parse", "--absolute-git-dir"))
	common := f.realPath(f.git(dir, "rev-parse", "--path-format=absolute", "--git-common-dir"))
	err := filepath.WalkDir(gitDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != gitDir && gitDir == common {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(gitDir, path)
		s.private = append(s.private, rel)
		return err
	})
	if err != nil {
		f.t.Fatal(err)
	}
	_, err = os.Lstat(filepath.Join(gitDir, "FETCH_HEAD"))
	s.fetchHead = err == nil
	return s
}

func (f *fixture) realPath(path string) string {
	f.t.Helper()
	real, err := filepath.EvalSymlinks(path)
	if err != nil {
		f.t.Fatal(err)
	}
	return real
}

// differs returns the parts in which s and o differ.
func (s snapshot) differs(o snapshot) []string {
	var parts []string
	for _, p := range []struct {
		name string
		same bool
	}{
		{"head", s.head == o.head},
		{"index", s.index == o.index},
		{"status", s.status == o.status},
		{"refs", s.refs == o.refs},
		{"private", slices.Equal(s.private, o.private)},
		{"fetch-head", s.fetchHead == o.fetchHead},
	} {
		if !p.same {
			parts = append(parts, p.name)
		}
	}
	return parts
}

// assertUnchanged fails the test when after differs from before.
func assertUnchanged(t *testing.T, what string, before, after snapshot) {
	t.Helper()
	if parts := before.differs(after); len(parts) > 0 {
		t.Errorf("%s changed in %v:\nbefore %+v\nafter  %+v", what, parts, before, after)
	}
}

// stepRun is one run of a subcommand through stepkit.Main.
type stepRun struct {
	code   int
	stdout string
	stderr string
}

// runStep runs args, which start with the subcommand name, through stepkit.Main with that
// subcommand's client specification and the action made from a runner whose base
// environment is env.
func runStep(t *testing.T, env []string, action func(*runner) config.ClientAction, args ...string) stepRun {
	t.Helper()
	var stdout, stderr bytes.Buffer
	r := &runner{stdout: &stdout, stderr: &stderr, env: env}
	n := Name(args[0])
	sub := stepkit.Subcommand{Name: string(n), Spec: clientSpec(n), Action: action(r)}
	code := stepkit.Main(context.Background(), []stepkit.Subcommand{sub}, args, &stdout, &stderr)
	return stepRun{code: code, stdout: stdout.String(), stderr: stderr.String()}
}

// document decodes the run's result as a document of step n and fails the test when it
// is no result.
func (s stepRun) document(t *testing.T, n Name) Document {
	t.Helper()
	d, err := Decode(n, s.code, []byte(s.stdout))
	if err != nil {
		t.Fatalf("%s: %v (exit %d, stdout %q, stderr %q)", n, err, s.code, s.stdout, s.stderr)
	}
	return d
}

// TestFixtureSnapshots checks the fixture's layout and that a snapshot detects each kind
// of change on its own and does not differ between two takes of an unchanged checkout.
func TestFixtureSnapshots(t *testing.T) {
	t.Parallel()

	t.Run("layout", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		for dir, want := range map[string]string{f.main: "refs/heads/main", f.loc: "refs/heads/unit", f.other: "refs/heads/other"} {
			if got := f.git(dir, "rev-parse", "--symbolic-full-name", "HEAD"); got != want {
				t.Errorf("%s: HEAD %q, want %q", dir, got, want)
			}
		}
		if got := f.git(f.main, "status", "--porcelain"); got != " M a.txt" {
			t.Errorf("main clone status %q, want the uncommitted change", got)
		}
		if got := f.git(f.main, "remote", "get-url", "origin"); got != "file://"+f.decoy {
			t.Errorf("origin %q, want the decoy", got)
		}
		if got := f.git(f.remote, "rev-parse", targetBranch); got != f.base {
			t.Errorf("remote %s at %s, want %s", targetBranch, got, f.base)
		}
		if got := f.git(f.decoy, "rev-parse", targetBranch); got == f.base {
			t.Error("the decoy has the remote's history")
		}
		if got := f.git(f.main, "config", "--show-scope", "--get", "init.defaultBranch"); got != "global\tmain" {
			t.Errorf("init.defaultBranch from %q, want the test's global file", got)
		}
		if _, err := f.run(f.root, nil, "rev-parse", "--git-dir"); err == nil {
			t.Error("git found a repository at the fixture root")
		}
	})

	t.Run("unchanged", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		for _, dir := range []string{f.main, f.loc, f.other} {
			assertUnchanged(t, dir, f.snapshot(dir), f.snapshot(dir))
		}
	})

	changes := []struct {
		name   string
		dir    func(*fixture) string
		change func(*fixture)
		part   string
	}{
		{"moved HEAD", func(f *fixture) string { return f.loc }, func(f *fixture) {
			f.git(f.loc, "switch", "-q", "--detach")
		}, "head"},
		{"staged change", func(f *fixture) string { return f.loc }, func(f *fixture) {
			f.write(f.loc, "a.txt", "staged\n")
			f.git(f.loc, "add", "a.txt")
		}, "index"},
		{"untracked file", func(f *fixture) string { return f.loc }, func(f *fixture) {
			f.write(f.loc, "new.txt", "new\n")
		}, "status"},
		{"new ref", func(f *fixture) string { return f.main }, func(f *fixture) {
			f.git(f.main, "update-ref", BuildRef("b1"), f.base)
		}, "refs"},
		{"file in the private git directory", func(f *fixture) string { return f.loc }, func(f *fixture) {
			f.write(f.git(f.loc, "rev-parse", "--absolute-git-dir"), "stray", "x\n")
		}, "private"},
		{"written FETCH_HEAD", func(f *fixture) string { return f.main }, func(f *fixture) {
			f.git(f.main, "fetch", "-q", f.url, targetBranch)
		}, "fetch-head"},
	}
	for _, c := range changes {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			before := f.snapshot(c.dir(f))
			c.change(f)
			if parts := before.differs(f.snapshot(c.dir(f))); !slices.Contains(parts, c.part) {
				t.Fatalf("differences %v, want %q among them", parts, c.part)
			}
		})
	}

	t.Run("skipped ref prefix", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		before := f.snapshot(f.main, "refs/deepflow/")
		f.git(f.main, "update-ref", FixedRef("e1"), f.base)
		assertUnchanged(t, "main clone outside refs/deepflow/", before, f.snapshot(f.main, "refs/deepflow/"))
	})
}
