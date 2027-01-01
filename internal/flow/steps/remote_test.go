package steps

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// TestLsRemote checks that flow-ls-remote counts the remote's refs, that an empty remote
// lists none, and that an unreachable remote gives remote-unreachable with git's message
// on stderr.
func TestLsRemote(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.advance("release", map[string]string{"r.txt": "r\n"})
	want := len(strings.Split(f.git(f.repo, "ls-remote", f.url), "\n"))
	if d := f.ok(LsRemoteRequest{Repo: f.repo, URL: f.url}); d.LsRemote.Refs != want || want < 3 {
		t.Fatalf("refs %d, want %d", d.LsRemote.Refs, want)
	}

	empty := filepath.Join(f.root, "empty.git")
	f.git(f.root, "init", "-q", "--bare", empty)
	if d := f.ok(LsRemoteRequest{Repo: f.repo, URL: "file://" + empty}); d.LsRemote.Refs != 0 {
		t.Fatalf("refs of an empty remote %d", d.LsRemote.Refs)
	}

	q := LsRemoteRequest{Repo: f.repo, URL: "file://" + filepath.Join(f.root, "nowhere.git")}
	run := runStep(t, f.env, nil, q.Args()...)
	if d := run.document(t, LsRemote); d.Reason != ReasonRemoteUnreachable || !strings.Contains(run.stderr, "nowhere.git") {
		t.Fatalf("document %+v, stderr %q", d, run.stderr)
	}
}

// TestCheckTarget checks that flow-check-target fetches the target and looks the path up
// on its new tip, reports a missing target as absent, and fails on a failed fetch and on
// refused repository configuration.
func TestCheckTarget(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	before := f.mainState()
	tip := f.advance("main", map[string]string{"docs/design/new.md": "# new\n"})
	for path, exists := range map[string]bool{"docs/design/new.md": true, "docs": true, "docs/none.md": false, "": false} {
		d := f.ok(CheckTargetRequest{Repo: f.repo, URL: f.url, Target: "main", Path: path})
		want := CheckTargetResult{Target: "main", Exists: true, Commit: tip, Path: path, PathExists: exists}
		if *d.CheckTarget != want {
			t.Errorf("path %q: %+v, want %+v", path, *d.CheckTarget, want)
		}
	}
	if got := f.git(f.repo, "rev-parse", "refs/remotes/origin/main"); got != tip {
		t.Errorf("origin/main at %s, want %s", got, tip)
	}
	d := f.ok(CheckTargetRequest{Repo: f.repo, URL: f.url, Target: "nosuch", Path: "docs"})
	if want := (CheckTargetResult{Target: "nosuch", Path: "docs"}); *d.CheckTarget != want {
		t.Errorf("missing target: %+v", *d.CheckTarget)
	}
	if after := f.mainState(); after != before {
		t.Errorf("main clone changed:\n%s\n%s", before, after)
	}

	f.failed(CheckTargetRequest{Repo: f.repo, URL: "file://" + f.root + "/nowhere.git", Target: "main"}, ReasonFetchFailed)
	f.git(f.repo, "config", "filter.x.clean", "secret-program")
	if d := f.failed(CheckTargetRequest{Repo: f.repo, URL: f.url, Target: "main"}, ReasonUnsafeConfig); !strings.Contains(d.Detail, "filter.x.clean") || strings.Contains(d.Detail, "secret") {
		t.Fatalf("detail %q", d.Detail)
	}
}

// TestFetch checks that flow-fetch updates the remote-tracking refs of the targets the
// remote has, leaves the others, finds which tips are on each target, writes no
// FETCH_HEAD and changes nothing else in the main clone.
func TestFetch(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	before := f.mainState()
	side := f.commit(f.repo, "side", map[string]string{"side.txt": "s\n"})
	f.git(f.repo, "reset", "-q", "--hard", f.base)
	absent := strings.Repeat("0f", 20)
	release := f.advance("release", map[string]string{"r.txt": "r\n"})
	tip := f.advance("main", map[string]string{"b.txt": "b\n"})

	q := FetchRequest{Repo: f.repo, URL: f.url, Targets: []string{"main", "nosuch", "release"}, Tips: []string{side, tip, absent, f.base}}
	got := f.ok(q).Fetch.Targets
	want := []FetchedTarget{
		{Target: "main", Exists: true, Commit: tip, Previous: f.base, Changed: true, Contains: []string{tip, f.base}},
		{Target: "nosuch"},
		{Target: "release", Exists: true, Commit: release, Changed: true, Contains: []string{f.base}},
	}
	if !slices.EqualFunc(got, want, func(a, b FetchedTarget) bool {
		return a.Target == b.Target && a.Exists == b.Exists && a.Commit == b.Commit && a.Previous == b.Previous &&
			a.Changed == b.Changed && slices.Equal(a.Contains, b.Contains)
	}) {
		t.Fatalf("targets %+v\nwant    %+v", got, want)
	}
	if got := f.ok(q).Fetch.Targets[0]; got.Changed || got.Previous != tip {
		t.Errorf("second fetch: %+v", got)
	}
	if _, err := os.Lstat(f.path(".git/FETCH_HEAD")); err == nil {
		t.Error("FETCH_HEAD written")
	}
	if after := f.mainState(); after != before {
		t.Errorf("main clone changed:\n%s\n%s", before, after)
	}
	f.failed(FetchRequest{Repo: f.repo, URL: "file://" + f.root + "/nowhere.git", Targets: []string{"main"}}, ReasonFetchFailed)
}

// TestCheckout checks that flow-checkout creates the shared checkout at the target's tip,
// moves it to a new tip discarding changes and untracked files but keeping ignored ones,
// keeps going on a failed fetch, and refuses an occupied path and a target it never
// fetched.
func TestCheckout(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	before := f.mainState()
	path := f.path(".workflow/checkouts/main")
	q := CheckoutRequest{Repo: f.repo, URL: f.url, Target: "main", Checkout: path}

	d := f.ok(q)
	if want := (CheckoutResult{Target: "main", Path: path, Commit: f.base, Fetched: true, Created: true}); *d.Checkout != want {
		t.Fatalf("first run %+v", *d.Checkout)
	}
	f.write(path, "x.txt", "changed\n")
	f.write(path, "new/untracked.txt", "u\n")
	f.write(path, "kept.log", "ignored\n")
	tip := f.advance("main", map[string]string{"b.txt": "b\n"})
	d = f.ok(q)
	if want := (CheckoutResult{Target: "main", Path: path, Commit: tip, Fetched: true}); *d.Checkout != want {
		t.Fatalf("second run %+v", *d.Checkout)
	}
	if head := f.git(path, "rev-parse", "HEAD"); head != tip || f.git(path, "status", "--porcelain") != "" {
		t.Fatalf("checkout at %s with status %q", head, f.git(path, "status", "--porcelain"))
	}
	if _, err := os.Lstat(filepath.Join(path, "kept.log")); err != nil {
		t.Errorf("ignored file removed: %v", err)
	}

	f.advance("main", map[string]string{"c.txt": "c\n"})
	offline := q
	offline.URL = "file://" + f.root + "/nowhere.git"
	run := runStep(t, f.env, nil, offline.Args()...)
	if d := run.document(t, Checkout); d.Outcome != OutcomeOK || d.Checkout.Fetched || d.Checkout.Commit != tip || !strings.Contains(run.stderr, "nowhere.git") {
		t.Fatalf("offline run %+v, stderr %q", d, run.stderr)
	}

	f.write(f.repo, ".workflow/checkouts/other/file", "x\n")
	f.failed(CheckoutRequest{Repo: f.repo, URL: f.url, Target: "main", Checkout: f.path(".workflow/checkouts/other")}, ReasonPathOccupied)
	f.failed(CheckoutRequest{Repo: f.repo, URL: f.url, Target: "nosuch", Checkout: f.path(".workflow/checkouts/nosuch")}, ReasonTargetMissing)
	if after := f.mainState(); after != before {
		t.Errorf("main clone changed:\n%s\n%s", before, after)
	}
}
