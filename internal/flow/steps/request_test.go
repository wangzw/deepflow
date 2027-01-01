package steps

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

var (
	commitA = strings.Repeat("a1", 20)
	commitB = strings.Repeat("b2", 20)
	commitC = strings.Repeat("c3", 32)
	commitD = strings.Repeat("d4", 20)
	commitE = strings.Repeat("e5", 20)
)

const (
	repo     = "/srv/p/main"
	worktree = "/srv/p/main/.workflow/worktrees/u-1"
	httpsURL = "https://git.example.invalid/o/r.git"
	sshURL   = "git@git.example.invalid:o/r.git"
)

// fullRequests gives a valid request of every step with every field set and the
// arguments it must produce.
func fullRequests() []struct {
	q    request
	args []string
} {
	return []struct {
		q    request
		args []string
	}{
		{
			CheckTargetRequest{Repo: repo, URL: httpsURL, Target: "release/1.0", Path: "docs/design/a b.md"},
			[]string{"flow-check-target", "--repo=" + repo, "--url=" + httpsURL, "--target=release/1.0", "--path=docs/design/a b.md"},
		},
		{
			FetchRequest{Repo: repo, URL: sshURL, Targets: []string{"main", "release/1.0"}, Tips: []string{commitB, commitA}},
			[]string{
				"flow-fetch", "--repo=" + repo, "--url=" + sshURL, "--target=main", "--target=release/1.0",
				"--tip=" + commitB, "--tip=" + commitA,
			},
		},
		{
			CheckoutRequest{Repo: repo, URL: httpsURL, Target: "main", Checkout: "/srv/p/main/.workflow/checkouts/main"},
			[]string{"flow-checkout", "--repo=" + repo, "--url=" + httpsURL, "--target=main", "--checkout=/srv/p/main/.workflow/checkouts/main"},
		},
		{
			WorktreeCreateRequest{Repo: repo, Worktree: worktree, Branch: "unit/u-1", Target: "main", URL: httpsURL, Replace: commitA},
			[]string{
				"flow-worktree-create", "--repo=" + repo, "--worktree=" + worktree, "--branch=unit/u-1",
				"--target=main", "--url=" + httpsURL, "--replace=" + commitA,
			},
		},
		{
			WorktreeCheckRequest{Repo: repo, Worktree: worktree, Branch: "unit/u-1", Rebuild: true},
			[]string{"flow-worktree-check", "--repo=" + repo, "--worktree=" + worktree, "--branch=unit/u-1", "--rebuild=true"},
		},
		{
			WorktreeRemoveRequest{Repo: repo, Worktree: worktree, Branch: "unit/u-1"},
			[]string{"flow-worktree-remove", "--repo=" + repo, "--worktree=" + worktree, "--branch=unit/u-1"},
		},
		{
			VerifySubmissionRequest{
				Repo: repo, Worktree: worktree, Branch: "unit/u-1", Start: commitA, Tip: commitC,
				Export: "/srv/p/main/.workflow/exports/s-1.patch",
			},
			[]string{
				"flow-verify-submission", "--repo=" + repo, "--worktree=" + worktree, "--branch=unit/u-1",
				"--start=" + commitA, "--tip=" + commitC, "--export=/srv/p/main/.workflow/exports/s-1.patch",
			},
		},
		{
			ExportFixRequest{
				Repo: repo, Start: commitA, End: commitB, Base: commitC, Tip: commitD, Fixes: []string{commitE, commitD},
				Export: "/srv/p/main/.workflow/exports/fix-1.patch",
			},
			[]string{
				"flow-export-fix", "--repo=" + repo, "--start=" + commitA, "--end=" + commitB, "--base=" + commitC,
				"--tip=" + commitD, "--fix=" + commitE, "--fix=" + commitD, "--export=/srv/p/main/.workflow/exports/fix-1.patch",
			},
		},
		{
			ChangeSizeRequest{Repo: repo, Base: commitA, Tip: commitC},
			[]string{"flow-change-size", "--repo=" + repo, "--base=" + commitA, "--tip=" + commitC},
		},
		{
			LsRemoteRequest{Repo: repo, URL: "file:///srv/remotes/r.git"},
			[]string{"flow-ls-remote", "--repo=" + repo, "--url=file:///srv/remotes/r.git"},
		},
	}
}

// TestArgs checks that every valid request gives its subcommand name and one
// --name=value argument per set field, list element and true bool, in field order, and
// nothing for an unset field.
func TestArgs(t *testing.T) {
	t.Parallel()

	full := fullRequests()
	steps := map[Name]bool{}
	for _, c := range full {
		n := c.q.step()
		steps[n] = true
		if err := c.q.Validate(); err != nil {
			t.Errorf("%s: Validate: %v", n, err)
		}
		if got := c.q.Args(); !slices.Equal(got, c.args) {
			t.Errorf("%s: Args\n got %q\nwant %q", n, got, c.args)
		}
	}
	if len(steps) != len(columns) {
		t.Errorf("full requests cover %d of %d steps", len(steps), len(columns))
	}

	minimal := []struct {
		q    request
		args []string
	}{
		{
			CheckTargetRequest{Repo: repo, URL: httpsURL, Target: "main"},
			[]string{"flow-check-target", "--repo=" + repo, "--url=" + httpsURL, "--target=main"},
		},
		{
			FetchRequest{Repo: repo, URL: httpsURL, Targets: []string{"main"}},
			[]string{"flow-fetch", "--repo=" + repo, "--url=" + httpsURL, "--target=main"},
		},
		{
			WorktreeCreateRequest{Repo: repo, Worktree: worktree, Branch: "unit/u-1", Start: commitA},
			[]string{"flow-worktree-create", "--repo=" + repo, "--worktree=" + worktree, "--branch=unit/u-1", "--start=" + commitA},
		},
		{
			WorktreeCheckRequest{Repo: repo, Worktree: worktree, Branch: "unit/u-1"},
			[]string{"flow-worktree-check", "--repo=" + repo, "--worktree=" + worktree, "--branch=unit/u-1"},
		},
		{
			VerifySubmissionRequest{Repo: repo, Worktree: worktree, Branch: "unit/u-1", Start: commitA, NoCommits: true},
			[]string{
				"flow-verify-submission", "--repo=" + repo, "--worktree=" + worktree, "--branch=unit/u-1",
				"--start=" + commitA, "--no-commits=true",
			},
		},
		{
			VerifySubmissionRequest{Repo: repo, Worktree: worktree, Branch: "unit/u-1", Start: commitA, Tip: commitA},
			[]string{
				"flow-verify-submission", "--repo=" + repo, "--worktree=" + worktree, "--branch=unit/u-1",
				"--start=" + commitA, "--tip=" + commitA,
			},
		},
		{
			ExportFixRequest{Repo: repo, Start: commitA, End: commitB, Base: commitC, Tip: commitD, Export: "/srv/p/main/x"},
			[]string{
				"flow-export-fix", "--repo=" + repo, "--start=" + commitA, "--end=" + commitB, "--base=" + commitC,
				"--tip=" + commitD, "--export=/srv/p/main/x",
			},
		},
	}
	for _, c := range minimal {
		n := c.q.step()
		if err := c.q.Validate(); err != nil {
			t.Errorf("%s minimal: Validate: %v", n, err)
		}
		if got := c.q.Args(); !slices.Equal(got, c.args) {
			t.Errorf("%s minimal: Args\n got %q\nwant %q", n, got, c.args)
		}
	}
}

// flagsOf returns the flags err names, in order.
func flagsOf(t *testing.T, err error) []string {
	t.Helper()
	var p problems
	if !errors.As(err, &p) {
		t.Fatalf("error %v is not the invalid-arguments error", err)
	}
	flags := make([]string, len(p))
	for i, x := range p {
		flags[i] = x.flag
	}
	return flags
}

// TestValidate checks that Validate names every invalid field, in field order, without
// its value, and refuses the combinations a step does not accept.
func TestValidate(t *testing.T) {
	t.Parallel()

	fetch := func(f func(*FetchRequest)) request {
		q := FetchRequest{Repo: repo, URL: httpsURL, Targets: []string{"main"}}
		f(&q)
		return q
	}
	create := func(f func(*WorktreeCreateRequest)) request {
		q := WorktreeCreateRequest{Repo: repo, Worktree: worktree, Branch: "unit/u-1", Start: commitA}
		f(&q)
		return q
	}
	verify := func(f func(*VerifySubmissionRequest)) request {
		q := VerifySubmissionRequest{Repo: repo, Worktree: worktree, Branch: "unit/u-1", Start: commitA, Tip: commitB}
		f(&q)
		return q
	}
	exportFix := func(f func(*ExportFixRequest)) request {
		q := ExportFixRequest{Repo: repo, Start: commitA, End: commitB, Base: commitC, Tip: commitD, Export: "/srv/p/main/x"}
		f(&q)
		return q
	}
	tests := []struct {
		name  string
		q     request
		flags []string
		// secret is a value that must not appear in the error.
		secret string
	}{
		{"empty check-target", CheckTargetRequest{}, []string{"repo", "url", "target"}, ""},
		{"empty fetch", FetchRequest{}, []string{"repo", "url", "target"}, ""},
		{"empty checkout", CheckoutRequest{}, []string{"repo", "url", "target", "checkout"}, ""},
		{"empty worktree-create", WorktreeCreateRequest{}, []string{"repo", "worktree", "branch", "start"}, ""},
		{"empty worktree-check", WorktreeCheckRequest{}, []string{"repo", "worktree", "branch"}, ""},
		{"empty worktree-remove", WorktreeRemoveRequest{}, []string{"repo", "worktree", "branch"}, ""},
		{"empty verify-submission", VerifySubmissionRequest{}, []string{"repo", "worktree", "branch", "start", "tip"}, ""},
		{"empty export-fix", ExportFixRequest{}, []string{"repo", "start", "end", "base", "tip", "export"}, ""},
		{"empty change-size", ChangeSizeRequest{}, []string{"repo", "base", "tip"}, ""},
		{"empty ls-remote", LsRemoteRequest{}, []string{"repo", "url"}, ""},
		{"relative repo", LsRemoteRequest{Repo: "srv/p", URL: httpsURL}, []string{"repo"}, "srv/p"},
		{"unclean repo", ChangeSizeRequest{Repo: "/srv/p/../p", Base: commitA, Tip: commitB}, []string{"repo"}, "/srv/p/../p"},
		{"remote helper url", LsRemoteRequest{Repo: repo, URL: "ext::sh -c secret-cmd"}, []string{"url"}, "secret-cmd"},
		{"url with a password", LsRemoteRequest{Repo: repo, URL: "http://u:pw-secret@h/r.git"}, []string{"url"}, "pw-secret"},
		{"bad target", CheckTargetRequest{Repo: repo, URL: httpsURL, Target: "a..b"}, []string{"target"}, "a..b"},
		{"absolute path", CheckTargetRequest{Repo: repo, URL: httpsURL, Target: "main", Path: "/etc/x"}, []string{"path"}, "/etc/x"},
		{"dot-dot path", CheckTargetRequest{Repo: repo, URL: httpsURL, Target: "main", Path: "a/../b"}, []string{"path"}, ""},
		{"no targets", fetch(func(q *FetchRequest) { q.Targets = nil }), []string{"target"}, ""},
		{
			"bad and repeated targets", fetch(func(q *FetchRequest) { q.Targets = []string{"main", "x.lock", "main"} }),
			[]string{"target", "target"},
			"x.lock",
		},
		{
			"bad and repeated tips", fetch(func(q *FetchRequest) { q.Tips = []string{commitA, "HEAD", commitA} }),
			[]string{"tip", "tip"},
			"HEAD",
		},
		{
			"checkout outside repo",
			CheckoutRequest{Repo: repo, URL: httpsURL, Target: "main", Checkout: "/srv/p/other"},
			[]string{"checkout"},
			"/srv/p/other",
		},
		{
			"checkout is repo",
			CheckoutRequest{Repo: repo, URL: httpsURL, Target: "main", Checkout: repo},
			[]string{"checkout"},
			"",
		},
		{
			"checkout prefix of repo name",
			CheckoutRequest{Repo: repo, URL: httpsURL, Target: "main", Checkout: "/srv/p/main2/c"},
			[]string{"checkout"},
			"",
		},
		{"worktree in .git", create(func(q *WorktreeCreateRequest) { q.Worktree = repo + "/.git/w" }), []string{"worktree"}, ""},
		{"worktree is .git", create(func(q *WorktreeCreateRequest) { q.Worktree = repo + "/.git" }), []string{"worktree"}, ""},
		{"relative worktree", create(func(q *WorktreeCreateRequest) { q.Worktree = "w" }), []string{"worktree"}, ""},
		{"worktree under an invalid repo", create(func(q *WorktreeCreateRequest) { q.Repo = "p" }), []string{"repo"}, ""},
		{"bad branch", create(func(q *WorktreeCreateRequest) { q.Branch = "-x" }), []string{"branch"}, "-x"},
		{"start and target", create(func(q *WorktreeCreateRequest) { q.Target, q.URL = "main", httpsURL }), []string{"start"}, ""},
		{"url without target", create(func(q *WorktreeCreateRequest) { q.URL = httpsURL }), []string{"url"}, ""},
		{"target without url", create(func(q *WorktreeCreateRequest) { q.Start, q.Target = "", "main" }), []string{"url"}, ""},
		{"bad start", create(func(q *WorktreeCreateRequest) { q.Start = commitA[:39] }), []string{"start"}, commitA[:39]},
		{"bad replace", create(func(q *WorktreeCreateRequest) { q.Replace = "HEAD" }), []string{"replace"}, "HEAD"},
		{
			"no-commits with tip and export",
			verify(func(q *VerifySubmissionRequest) { q.NoCommits, q.Export = true, "/srv/p/main/x" }),
			[]string{"tip", "export"},
			"",
		},
		{"bad tip", verify(func(q *VerifySubmissionRequest) { q.Tip = strings.ToUpper(commitB) }), []string{"tip"}, ""},
		{"export inside worktree", verify(func(q *VerifySubmissionRequest) { q.Export = worktree + "/x" }), []string{"export"}, ""},
		{"export is worktree", verify(func(q *VerifySubmissionRequest) { q.Export = worktree }), []string{"export"}, ""},
		{"export outside repo", verify(func(q *VerifySubmissionRequest) { q.Export = "/srv/other/x" }), []string{"export"}, ""},
		{"bad and repeated fixes", exportFix(func(q *ExportFixRequest) { q.Fixes = []string{commitE, "x", commitE} }), []string{"fix", "fix"}, ""},
		{"export-fix export in .git", exportFix(func(q *ExportFixRequest) { q.Export = repo + "/.git/x" }), []string{"export"}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := tt.q.Validate()
			if err == nil {
				t.Fatal("Validate passed")
			}
			if got := flagsOf(t, err); !slices.Equal(got, tt.flags) {
				t.Errorf("flags %q, want %q (%v)", got, tt.flags, err)
			}
			if tt.secret != "" && strings.Contains(err.Error(), tt.secret) {
				t.Errorf("error %q contains the value %q", err, tt.secret)
			}
		})
	}

	t.Run("message", func(t *testing.T) {
		t.Parallel()
		err := LsRemoteRequest{Repo: "p"}.Validate()
		if want := "invalid arguments: --repo: not an absolute clean path; --url: missing"; err == nil || err.Error() != want {
			t.Errorf("error %v, want %q", err, want)
		}
	})
}
