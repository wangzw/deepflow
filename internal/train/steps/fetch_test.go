package steps

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/config"
)

func fetchAction(r *runner) config.ClientAction { return r.fetch }

// upstream returns a clone of the remote with an identity, through which tests change the
// remote as another writer would; its objects are not in the main clone.
func (f *fixture) upstream() string {
	f.t.Helper()
	dir := filepath.Join(f.root, "upstream")
	if _, err := os.Stat(dir); err != nil {
		f.git(f.root, "clone", "-q", f.url, dir)
	}
	return dir
}

// advance commits on top of the remote's branch from the upstream clone and returns the
// new commit.
func (f *fixture) advance(branch, message string) string {
	f.t.Helper()
	up := f.upstream()
	f.git(up, "fetch", "-q", "origin")
	f.git(up, "switch", "-q", "--detach", "origin/"+targetBranch)
	if _, err := f.run(up, nil, "rev-parse", "--verify", "-q", "origin/"+branch); err == nil {
		f.git(up, "switch", "-q", "--detach", "origin/"+branch)
	}
	c := f.commit(up, message, map[string]string{"up.txt": message + "\n"})
	f.git(up, "push", "-q", "origin", "HEAD:refs/heads/"+branch)
	return c
}

// tag creates the annotated tag name on commit in the checkout dir with the fixture's
// identity.
func (f *fixture) tag(dir, name, commit string) {
	f.t.Helper()
	if _, err := f.run(dir, f.identity(), "tag", "-a", "-m", name, name, commit); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) fetchRequest(target string) FetchRequest {
	return FetchRequest{Repo: f.main, URL: f.url, Target: target, Build: "b-1"}
}

func (f *fixture) packs(repo string) []string {
	f.t.Helper()
	packs, err := filepath.Glob(filepath.Join(repo, ".git", "objects", "pack", "*.pack"))
	if err != nil {
		f.t.Fatal(err)
	}
	return packs
}

// looseObjects writes blobs into repo's object store until at least two of them are loose
// objects under objects/17, the directory git gc --auto counts.
func (f *fixture) looseObjects(repo string) {
	f.t.Helper()
	dir := filepath.Join(f.root, "loose")
	paths := make([]string, 1024)
	for i := range paths {
		name := strconv.Itoa(i)
		f.write(dir, name, "loose "+name+"\n")
		paths[i] = filepath.Join(dir, name)
	}
	ids := f.git(repo, append([]string{"hash-object", "-w", "--"}, paths...)...)
	if n := strings.Count("\n"+ids, "\n17"); n < 2 {
		f.t.Fatalf("%d loose objects under objects/17, want at least 2", n)
	}
}

func assertFetched(t *testing.T, d Document, target, commit, previous string) {
	t.Helper()
	want := FetchResult{Ref: "refs/remotes/origin/" + target, Commit: commit, Previous: previous, Changed: commit != previous}
	if d.Outcome != OutcomeOK || d.Build != "b-1" || d.Fetch == nil || *d.Fetch != want {
		t.Fatalf("document %+v, fetch %+v, want %+v", d, d.Fetch, want)
	}
}

// TestFetchUpdatesRemoteTrackingOnly checks that train-fetch moves the target's
// remote-tracking ref to the remote's branch, forwards and backwards, and changes nothing
// else in the main clone: no tag, no FETCH_HEAD, no use of origin, no gc.
func TestFetchUpdatesRemoteTrackingOnly(t *testing.T) {
	t.Parallel()

	t.Run("advance", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		up := f.upstream()
		f.tag(up, "t1", f.base)
		f.git(up, "push", "-q", "origin", "t1")
		before := f.snapshot(f.main, "refs/remotes/origin/")
		decoy := f.git(f.decoy, "for-each-ref")
		q := f.fetchRequest(targetBranch)

		run := runStep(t, f.env, fetchAction, q.Args()...)
		assertFetched(t, run.document(t, Fetch), targetBranch, f.base, "")
		c1 := f.advance(targetBranch, "c1")
		run = runStep(t, f.env, fetchAction, q.Args()...)
		assertFetched(t, run.document(t, Fetch), targetBranch, c1, f.base)
		run = runStep(t, f.env, fetchAction, q.Args()...)
		assertFetched(t, run.document(t, Fetch), targetBranch, c1, c1)

		if strings.Contains(run.stdout, f.remote) {
			t.Errorf("stdout %q holds the URL", run.stdout)
		}
		if got := f.git(f.main, "for-each-ref", "--format=%(refname) %(objectname)", "refs/remotes/"); got != "refs/remotes/origin/main "+c1 {
			t.Errorf("remote-tracking refs %q, want only origin/main at c1", got)
		}
		assertUnchanged(t, "main clone", before, f.snapshot(f.main, "refs/remotes/origin/"))
		if got := f.git(f.decoy, "for-each-ref"); got != decoy {
			t.Errorf("decoy refs %q, want %q", got, decoy)
		}
	})

	t.Run("forced backwards", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		c1 := f.advance(targetBranch, "c1")
		q := f.fetchRequest(targetBranch)
		assertFetched(t, runStep(t, f.env, fetchAction, q.Args()...).document(t, Fetch), targetBranch, c1, "")
		f.git(f.remote, "update-ref", "refs/heads/"+targetBranch, f.base)
		assertFetched(t, runStep(t, f.env, fetchAction, q.Args()...).document(t, Fetch), targetBranch, f.base, c1)
	})

	t.Run("target with a slash", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		c := f.advance("release/1.0", "r1")
		before := f.snapshot(f.main, "refs/remotes/origin/")
		q := f.fetchRequest("release/1.0")
		assertFetched(t, runStep(t, f.env, fetchAction, q.Args()...).document(t, Fetch), "release/1.0", c, "")
		assertUnchanged(t, "main clone", before, f.snapshot(f.main, "refs/remotes/origin/"))
	})

	t.Run("no gc", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		f.git(f.main, "config", "gc.auto", "1")
		f.git(f.main, "config", "gc.autoDetach", "false")
		f.looseObjects(f.main)
		packs := f.packs(f.main)
		c1 := f.advance(targetBranch, "c1")
		q := f.fetchRequest(targetBranch)
		assertFetched(t, runStep(t, f.env, fetchAction, q.Args()...).document(t, Fetch), targetBranch, c1, "")
		if got := f.packs(f.main); len(got) != len(packs) {
			t.Fatalf("packs %v after train-fetch, want %v", got, packs)
		}
		f.advance(targetBranch, "c2")
		// Below the unpack limit git explodes a fetch into loose objects and leaves no pack,
		// so the control keeps every fetched pack whatever the defaults are.
		f.git(f.main, "config", "transfer.unpackLimit", "1")
		f.git(f.main, "config", "fetch.unpackLimit", "1")
		f.git(f.main, "fetch", "-q", "--no-tags", f.url, "+refs/heads/main:refs/remotes/origin/main")
		if got := f.packs(f.main); len(got) == len(packs) {
			t.Fatalf("control: plain git fetch created no pack (packs %v)", got)
		}
	})
}

// TestFetchFailures checks the reasons of a failed fetch and that a failed fetch leaves
// the remote-tracking ref as it was.
func TestFetchFailures(t *testing.T) {
	t.Parallel()

	t.Run("target missing", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		q := f.fetchRequest(targetBranch)
		runStep(t, f.env, fetchAction, q.Args()...).document(t, Fetch)
		f.git(f.remote, "update-ref", "-d", "refs/heads/"+targetBranch)
		before := f.snapshot(f.main)
		run := runStep(t, f.env, fetchAction, q.Args()...)
		assertError(t, run.document(t, Fetch), ReasonTargetMissing)
		if !strings.Contains(run.stderr, "couldn't find remote ref") {
			t.Errorf("stderr %q lacks git's message", run.stderr)
		}
		assertUnchanged(t, "main clone", before, f.snapshot(f.main))
	})

	t.Run("target missing, a longer name ends like it", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		q := f.fetchRequest(targetBranch)
		runStep(t, f.env, fetchAction, q.Args()...).document(t, Fetch)
		other := "refs/heads/y/refs/heads/" + targetBranch
		f.git(f.remote, "update-ref", other, f.base)
		f.git(f.remote, "update-ref", "-d", "refs/heads/"+targetBranch)
		if _, err := f.run(f.main, nil, "ls-remote", "--exit-code", "--heads", f.url, "refs/heads/"+targetBranch); err != nil {
			t.Fatalf("control: ls-remote --exit-code failed: %v", err)
		}
		before := f.snapshot(f.main)
		assertError(t, runStep(t, f.env, fetchAction, q.Args()...).document(t, Fetch), ReasonTargetMissing)
		assertUnchanged(t, "main clone", before, f.snapshot(f.main))
	})

	t.Run("unreachable", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		q := f.fetchRequest(targetBranch)
		q.URL = "file://" + filepath.Join(f.root, "missing.git")
		before := f.snapshot(f.main)
		run := runStep(t, f.env, fetchAction, q.Args()...)
		assertError(t, run.document(t, Fetch), ReasonFetchFailed)
		if strings.Contains(run.stdout, "missing.git") {
			t.Errorf("stdout %q holds the URL", run.stdout)
		}
		assertUnchanged(t, "main clone", before, f.snapshot(f.main))
	})

	t.Run("held ref lock", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		q := f.fetchRequest(targetBranch)
		runStep(t, f.env, fetchAction, q.Args()...).document(t, Fetch)
		c1 := f.advance(targetBranch, "c1")
		lock := filepath.Join(f.main, ".git", "refs", "remotes", "origin", targetBranch+".lock")
		f.write(f.main, ".git/refs/remotes/origin/"+targetBranch+".lock", "")
		if _, err := f.run(f.main, nil, "update-ref", "refs/remotes/origin/"+targetBranch, c1); err == nil {
			t.Fatal("control: update-ref succeeded while the lock is held")
		}
		run := runStep(t, f.env, fetchAction, q.Args()...)
		assertError(t, run.document(t, Fetch), ReasonFetchFailed)
		if !strings.Contains(run.stderr, "cannot lock ref") {
			t.Errorf("stderr %q lacks git's message", run.stderr)
		}
		if got := f.git(f.main, "rev-parse", "refs/remotes/origin/"+targetBranch); got != f.base {
			t.Fatalf("tracking ref at %s, want %s", got, f.base)
		}
		if err := os.Remove(lock); err != nil {
			t.Fatal(err)
		}
		assertFetched(t, runStep(t, f.env, fetchAction, q.Args()...).document(t, Fetch), targetBranch, c1, f.base)
	})

	t.Run("invalid target", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		q := f.fetchRequest("a..b")
		before := f.snapshot(f.main)
		d := runStep(t, f.env, fetchAction, q.Args()...).document(t, Fetch)
		assertError(t, d, ReasonUsage)
		if !strings.Contains(d.Detail, "--target") {
			t.Errorf("detail %q does not name --target", d.Detail)
		}
		assertUnchanged(t, "main clone", before, f.snapshot(f.main))
	})

	t.Run("refused repository key", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		f.refuseKey(f.main)
		before := f.snapshot(f.main)
		run := runStep(t, f.env, fetchAction, f.fetchRequest(targetBranch).Args()...)
		assertUnsafe(t, run, Fetch)
		assertUnchanged(t, "main clone", before, f.snapshot(f.main))
	})
}

// assertError fails the test unless d is an error document with reason.
func assertError(t *testing.T, d Document, reason Reason) {
	t.Helper()
	if d.Outcome != OutcomeError || d.Reason != reason {
		t.Fatalf("outcome %q reason %q (detail %q), want error %q", d.Outcome, d.Reason, d.Detail, reason)
	}
}

// refusedValue is the value refuseKey gives the refused key; no output may show it.
const refusedValue = "refused-value-marker"

// refuseKey sets diff.external, a key stepkit refuses, in the repository scope of repo.
func (f *fixture) refuseKey(repo string) {
	f.t.Helper()
	f.git(repo, "config", "diff.external", refusedValue)
}

// assertUnsafe fails the test unless run reports unsafe-config naming diff.external and
// shows its value nowhere.
func assertUnsafe(t *testing.T, run stepRun, n Name) {
	t.Helper()
	d := run.document(t, n)
	assertError(t, d, ReasonUnsafeConfig)
	if !strings.Contains(d.Detail, "diff.external") {
		t.Errorf("detail %q does not name the key", d.Detail)
	}
	if strings.Contains(run.stdout+run.stderr, refusedValue) {
		t.Errorf("the output shows the key's value: stdout %q, stderr %q", run.stdout, run.stderr)
	}
}
