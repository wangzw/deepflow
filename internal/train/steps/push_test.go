package steps

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/config"
)

func pushAction(r *runner) config.ClientAction { return r.push }

const pushBranch = "train/b-1"

// pushFixture is a fixture with a commit w1 on the unit's branch, in the main clone's
// object store and not on the remote.
func pushFixture(t *testing.T) (*fixture, string) {
	t.Helper()
	f := newFixture(t)
	return f, f.commit(f.loc, "w1", map[string]string{"w.txt": "w1\n"})
}

func (f *fixture) pushRequest(commit, branch string) PushRequest {
	return PushRequest{Repo: f.main, URL: f.url, Commit: commit, Branch: branch, Build: "b-1"}
}

// remoteRefs returns every ref of the remote with its object.
func (f *fixture) remoteRefs() string {
	f.t.Helper()
	return f.git(f.remote, "for-each-ref", "--format=%(refname) %(objectname)")
}

// seed copies commit's objects to the remote without leaving a ref there.
func (f *fixture) seed(commit string) {
	f.t.Helper()
	f.git(f.main, "push", "-q", f.url, commit+":refs/seed/x")
	f.git(f.remote, "update-ref", "-d", "refs/seed/x")
}

// plantBeforePush returns a git executable that, before it runs "git push", points ref of
// the remote at commit and creates the returned marker file.
func (f *fixture) plantBeforePush(ref, commit string) (exe, marker string) {
	f.t.Helper()
	real, err := exec.LookPath("git")
	if err != nil {
		f.t.Fatal(err)
	}
	marker = filepath.Join(f.root, "planted")
	exe = filepath.Join(f.root, "bin", "git")
	script := "#!/bin/sh\nif [ \"$1\" = push ]; then\n" +
		"\t" + shellQuote(real) + " --git-dir=" + shellQuote(f.remote) + " update-ref " + ref + " " + commit + " || exit 97\n" +
		"\t: > " + shellQuote(marker) + "\nfi\nexec " + shellQuote(real) + " \"$@\"\n"
	f.write(filepath.Dir(exe), "git", script)
	if err := os.Chmod(exe, 0o755); err != nil {
		f.t.Fatal(err)
	}
	return exe, marker
}

func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

func assertPushed(t *testing.T, run stepRun, commit string, already bool) {
	t.Helper()
	d := run.document(t, Push)
	want := PushResult{Branch: pushBranch, Commit: commit, AlreadyPresent: already}
	if d.Outcome != OutcomeOK || d.Build != "b-1" || d.Push == nil || *d.Push != want {
		t.Fatalf("document %+v, push %+v, want %+v", d, d.Push, want)
	}
}

// TestPushIdempotent checks that train-push creates the branch at the commit, that a redo
// and the remote states a lost push leaves converge to the branch at the commit, that no
// tag goes along, and that the main clone gets no ref.
func TestPushIdempotent(t *testing.T) {
	t.Parallel()

	t.Run("new branch and redo", func(t *testing.T) {
		t.Parallel()
		f, w1 := pushFixture(t)
		before, remote := f.snapshot(f.main), f.remoteRefs()
		q := f.pushRequest(w1, pushBranch)
		run := runStep(t, f.env, pushAction, q.Args()...)
		assertPushed(t, run, w1, false)
		if strings.Contains(run.stdout, f.remote) {
			t.Errorf("stdout %q holds the URL", run.stdout)
		}
		want := remote + "\nrefs/heads/" + pushBranch + " " + w1
		if got := f.remoteRefs(); got != want {
			t.Fatalf("remote refs %q, want %q", got, want)
		}
		assertPushed(t, runStep(t, f.env, pushAction, q.Args()...), w1, true)
		assertUnchanged(t, "main clone", before, f.snapshot(f.main))
	})

	t.Run("a longer name ends like the branch", func(t *testing.T) {
		t.Parallel()
		f, w1 := pushFixture(t)
		other := "refs/heads/y/refs/heads/" + pushBranch
		f.git(f.remote, "update-ref", other, f.base)
		if got := f.git(f.main, "ls-remote", "--heads", f.url, "refs/heads/"+pushBranch); !strings.Contains(got, other) {
			t.Fatalf("control: ls-remote lists %q, want %s among them", got, other)
		}
		assertPushed(t, runStep(t, f.env, pushAction, f.pushRequest(w1, pushBranch).Args()...), w1, false)
		if got := f.git(f.remote, "rev-parse", other); got != f.base {
			t.Fatalf("%s at %s, want %s", other, got, f.base)
		}
	})

	t.Run("lost after the remote updated", func(t *testing.T) {
		t.Parallel()
		f, w1 := pushFixture(t)
		f.git(f.main, "push", "-q", f.url, w1+":refs/heads/"+pushBranch)
		before := f.snapshot(f.main)
		assertPushed(t, runStep(t, f.env, pushAction, f.pushRequest(w1, pushBranch).Args()...), w1, true)
		assertUnchanged(t, "main clone", before, f.snapshot(f.main))
	})

	t.Run("lost before the remote updated", func(t *testing.T) {
		t.Parallel()
		f, w1 := pushFixture(t)
		f.seed(w1)
		before := f.snapshot(f.main)
		assertPushed(t, runStep(t, f.env, pushAction, f.pushRequest(w1, pushBranch).Args()...), w1, false)
		if got := f.git(f.remote, "rev-parse", "refs/heads/"+pushBranch); got != w1 {
			t.Fatalf("remote branch at %s, want %s", got, w1)
		}
		assertUnchanged(t, "main clone", before, f.snapshot(f.main))
	})

	t.Run("created at the commit before the push", func(t *testing.T) {
		t.Parallel()
		f, w1 := pushFixture(t)
		f.seed(w1)
		exe, marker := f.plantBeforePush("refs/heads/"+pushBranch, w1)
		before := f.snapshot(f.main)
		run := runStep(t, f.env, func(r *runner) config.ClientAction { r.git = exe; return r.push }, f.pushRequest(w1, pushBranch).Args()...)
		if _, err := os.Stat(marker); err != nil {
			t.Fatalf("the branch was not planted before the push: %v", err)
		}
		assertPushed(t, run, w1, false)
		assertUnchanged(t, "main clone", before, f.snapshot(f.main))
	})

	t.Run("no tag goes along", func(t *testing.T) {
		t.Parallel()
		f, w1 := pushFixture(t)
		f.git(f.main, "config", "push.followTags", "true")
		f.tag(f.main, "t1", w1)
		before := f.snapshot(f.main)
		assertPushed(t, runStep(t, f.env, pushAction, f.pushRequest(w1, pushBranch).Args()...), w1, false)
		if got := f.git(f.remote, "for-each-ref", "refs/tags/"); got != "" {
			t.Fatalf("remote tags %q after train-push", got)
		}
		assertUnchanged(t, "main clone", before, f.snapshot(f.main))
		f.git(f.main, "push", "-q", "--porcelain", "--force-with-lease=refs/heads/control:", f.url, w1+":refs/heads/control")
		if got := f.git(f.remote, "for-each-ref", "--format=%(refname)", "refs/tags/"); got != "refs/tags/t1" {
			t.Fatalf("control: remote tags %q after a plain push, want refs/tags/t1", got)
		}
	})
}

// TestPushBranchExists checks that a remote branch at another commit is reported as
// branch-exists and not moved, whether it is found by the first read or planted between
// the read and the push.
func TestPushBranchExists(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		// at returns the commit of the remote branch, with its objects on the remote.
		at     func(f *fixture) string
		packed bool
	}{
		{"ancestor", func(f *fixture) string { return f.base }, false},
		{"unrelated", func(f *fixture) string {
			tree := f.git(f.main, "rev-parse", f.base+"^{tree}")
			orphan, err := f.run(f.main, f.identity(), "commit-tree", tree, "-m", "orphan")
			if err != nil {
				f.t.Fatal(err)
			}
			f.seed(orphan)
			return orphan
		}, false},
		{"descendant", func(f *fixture) string {
			w2 := f.commit(f.loc, "w2", map[string]string{"w.txt": "w2\n"})
			f.seed(w2)
			return w2
		}, false},
		{"packed", func(f *fixture) string { return f.base }, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			f, w1 := pushFixture(t)
			f.git(f.remote, "update-ref", "refs/heads/"+pushBranch, c.at(f))
			if c.packed {
				f.git(f.remote, "pack-refs", "--all")
				if _, err := os.Stat(filepath.Join(f.remote, "refs", "heads", pushBranch)); err == nil {
					t.Fatal("control: the remote branch is still a loose ref")
				}
			}
			before, remote := f.snapshot(f.main), f.remoteRefs()
			d := runStep(t, f.env, pushAction, f.pushRequest(w1, pushBranch).Args()...).document(t, Push)
			assertError(t, d, ReasonBranchExists)
			if got := f.remoteRefs(); got != remote {
				t.Errorf("remote refs %q, want %q", got, remote)
			}
			assertUnchanged(t, "main clone", before, f.snapshot(f.main))
		})
	}

	t.Run("created elsewhere before the push", func(t *testing.T) {
		t.Parallel()
		f, w1 := pushFixture(t)
		exe, marker := f.plantBeforePush("refs/heads/"+pushBranch, f.base)
		before := f.snapshot(f.main)
		run := runStep(t, f.env, func(r *runner) config.ClientAction { r.git = exe; return r.push }, f.pushRequest(w1, pushBranch).Args()...)
		if _, err := os.Stat(marker); err != nil {
			t.Fatalf("the branch was not planted before the push: %v", err)
		}
		assertError(t, run.document(t, Push), ReasonBranchExists)
		if !strings.Contains(run.stderr, "stale info") {
			t.Errorf("stderr %q does not show the failed lease", run.stderr)
		}
		if got := f.git(f.remote, "rev-parse", "refs/heads/"+pushBranch); got != f.base {
			t.Fatalf("remote branch at %s, want %s", got, f.base)
		}
		assertUnchanged(t, "main clone", before, f.snapshot(f.main))
	})
}

// TestPushFailures checks the reasons of the pushes that cannot succeed and that they
// leave the remote and the main clone as they were.
func TestPushFailures(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		reason Reason
		// setup prepares the remote and returns the request.
		setup func(f *fixture, w1 string) PushRequest
	}{
		{"unreachable", ReasonRemoteUnreachable, func(f *fixture, w1 string) PushRequest {
			q := f.pushRequest(w1, pushBranch)
			q.URL = "file://" + filepath.Join(f.root, "missing.git")
			return q
		}},
		{"unknown commit", ReasonObjectError, func(f *fixture, _ string) PushRequest {
			return f.pushRequest(strings.Repeat("0123456789", 4), pushBranch)
		}},
		{"invalid branch", ReasonUsage, func(f *fixture, w1 string) PushRequest {
			return f.pushRequest(w1, "train/a..b")
		}},
		{"file where a directory goes", ReasonPushFailed, func(f *fixture, w1 string) PushRequest {
			f.git(f.remote, "update-ref", "refs/heads/train/a/b", f.base)
			return f.pushRequest(w1, "train/a/b/c")
		}},
		{"directory where a file goes", ReasonPushFailed, func(f *fixture, w1 string) PushRequest {
			f.git(f.remote, "update-ref", "refs/heads/train/a/b/c", f.base)
			return f.pushRequest(w1, "train/a/b")
		}},
		{"branch train", ReasonPushFailed, func(f *fixture, w1 string) PushRequest {
			f.git(f.remote, "update-ref", "refs/heads/train", f.base)
			return f.pushRequest(w1, pushBranch)
		}},
		{"refused repository key", ReasonUnsafeConfig, func(f *fixture, w1 string) PushRequest {
			f.refuseKey(f.main)
			return f.pushRequest(w1, pushBranch)
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			f, w1 := pushFixture(t)
			q := c.setup(f, w1)
			before, remote := f.snapshot(f.main), f.remoteRefs()
			objects := f.git(f.remote, "count-objects")
			run := runStep(t, f.env, pushAction, q.Args()...)
			if c.reason == ReasonUnsafeConfig {
				assertUnsafe(t, run, Push)
			} else {
				assertError(t, run.document(t, Push), c.reason)
			}
			if strings.Contains(run.stdout, f.root) {
				t.Errorf("stdout %q holds a path of the fixture", run.stdout)
			}
			if got := f.remoteRefs(); got != remote {
				t.Errorf("remote refs %q, want %q", got, remote)
			}
			if c.reason == ReasonObjectError {
				if got := f.git(f.remote, "count-objects"); got != objects {
					t.Errorf("remote objects %q, want %q", got, objects)
				}
			}
			assertUnchanged(t, "main clone", before, f.snapshot(f.main))
		})
	}
}
