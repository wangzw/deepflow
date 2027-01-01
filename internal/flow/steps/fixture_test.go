package steps

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/config"

	"github.com/wangzw/deepflow/internal/stepkit"
)

const fixtureEpoch = 1577836800

// fixture is a project as the flow steps find it: the main clone at the project root with
// main checked out and .workflow/ excluded, where worktrees, checkouts and exports go; the
// bare repository the registered URL addresses; and a clone of it, upstream, that moves the
// remote's branches without touching the main clone.
type fixture struct {
	t        *testing.T
	env      []string
	root     string
	remote   string
	url      string
	repo     string
	upstream string
	// base is main's tip on the remote and the main clone's origin/main.
	base  string
	clock int
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	root := t.TempDir()
	f := &fixture{
		t: t, root: root, remote: filepath.Join(root, "remote.git"),
		repo: filepath.Join(root, "project"), upstream: filepath.Join(root, "upstream"),
	}
	f.env = append(isolatedGitEnv(t), "GIT_CEILING_DIRECTORIES="+filepath.Dir(root))
	f.url = "file://" + f.remote
	f.git(root, "init", "-q", "--bare", "-b", "main", f.remote)
	f.git(root, "init", "-q", "-b", "main", f.repo)
	f.write(f.repo, ".git/info/exclude", "/.workflow/\n*.log\n")
	f.base = f.commit(f.repo, "base", map[string]string{"a.go": "package a\n", "x.txt": "1\n2\n3\n", "docs/d.md": "# d\n"})
	f.git(f.repo, "push", "-q", f.url, "main")
	f.git(f.repo, "update-ref", "refs/remotes/origin/main", f.base)
	f.git(root, "clone", "-q", f.url, f.upstream)
	return f
}

// path returns the absolute path of rel under the main clone.
func (f *fixture) path(rel string) string { return filepath.Join(f.repo, rel) }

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

// commit writes files into the checkout dir, stages them and commits with a fixed person
// and a date one minute after the previous commit's; without files the commit is empty.
// It returns the new commit.
func (f *fixture) commit(dir, message string, files map[string]string) string {
	f.t.Helper()
	paths := slices.Sorted(maps.Keys(files))
	for _, path := range paths {
		f.write(dir, path, files[path])
	}
	if len(paths) > 0 {
		f.git(dir, append([]string{"add", "--"}, paths...)...)
	}
	f.clock++
	date := strconv.Itoa(fixtureEpoch+f.clock*60) + " +0000"
	identity := []string{
		"GIT_AUTHOR_NAME=Dev", "GIT_AUTHOR_EMAIL=dev@example.invalid", "GIT_AUTHOR_DATE=" + date,
		"GIT_COMMITTER_NAME=Dev", "GIT_COMMITTER_EMAIL=dev@example.invalid", "GIT_COMMITTER_DATE=" + date,
	}
	if _, err := f.run(dir, identity, "commit", "-q", "--allow-empty", "-m", message); err != nil {
		f.t.Fatal(err)
	}
	return f.git(dir, "rev-parse", "HEAD")
}

// advance commits files on the remote's branch through upstream, creating the branch
// from main when the remote lacks it, and returns the new tip.
func (f *fixture) advance(branch string, files map[string]string) string {
	f.t.Helper()
	f.git(f.upstream, "fetch", "-q", "origin")
	start := "origin/" + branch
	if _, err := f.run(f.upstream, nil, "rev-parse", "--verify", "--quiet", start); err != nil {
		start = "origin/main"
	}
	f.git(f.upstream, "switch", "-q", "--force", "-C", "work", start)
	tip := f.commit(f.upstream, "advance "+branch, files)
	f.git(f.upstream, "push", "-q", "origin", "work:refs/heads/"+branch)
	return tip
}

// mainState is what the steps never change in the main clone: HEAD, the index and the
// status of its working tree.
func (f *fixture) mainState() string {
	f.t.Helper()
	return f.git(f.repo, "rev-parse", "--symbolic-full-name", "HEAD") + " " + f.git(f.repo, "rev-parse", "HEAD") + "\n" +
		f.git(f.repo, "ls-files", "--stage") + "\n" + f.git(f.repo, "status", "--porcelain", "--untracked-files=all")
}

// stepRun is one run of a subcommand through stepkit.Main.
type stepRun struct {
	code   int
	stdout string
	stderr string
}

// runStep runs args, which start with the subcommand name, through stepkit.Main with the
// list of a runner whose base environment is env; replace, when set, gives the action of
// the subcommand args names.
func runStep(t *testing.T, env []string, replace func(*runner) config.ClientAction, args ...string) stepRun {
	t.Helper()
	var stdout, stderr bytes.Buffer
	r := &runner{stdout: &stdout, stderr: &stderr, env: env}
	subs := r.subcommands()
	for i := range subs {
		if replace != nil && subs[i].Name == args[0] {
			subs[i].Action = replace(r)
		}
	}
	code := stepkit.Main(context.Background(), subs, args, &stdout, &stderr)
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

// step runs q's arguments in the fixture's environment and returns the document.
func (f *fixture) step(q request) Document {
	f.t.Helper()
	return runStep(f.t, f.env, nil, q.Args()...).document(f.t, q.step())
}

// ok runs q and fails the test unless the outcome is OutcomeOK.
func (f *fixture) ok(q request) Document {
	f.t.Helper()
	d := f.step(q)
	if d.Outcome != OutcomeOK {
		f.t.Fatalf("%s: outcome %s, reason %s: %s", q.step(), d.Outcome, d.Reason, d.Detail)
	}
	return d
}

// failed runs q and fails the test unless it gives an error document with reason.
func (f *fixture) failed(q request, reason Reason) Document {
	f.t.Helper()
	d := f.step(q)
	if d.Outcome != OutcomeError || d.Reason != reason {
		f.t.Fatalf("%s: outcome %s, reason %q (%s), want error %q", q.step(), d.Outcome, d.Reason, d.Detail, reason)
	}
	return d
}
