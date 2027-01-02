package steps

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// isolatedGitEnv returns an environment in which git reads no system or global
// configuration.
func isolatedGitEnv(t *testing.T) []string {
	t.Helper()
	return []string{
		"HOME=" + t.TempDir(), "PATH=" + os.Getenv("PATH"), "LC_ALL=C",
		"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull,
	}
}

// TestNamesAndChecks checks the subcommand names, the commit and tree-path checks, and
// the branch-name check against git check-ref-format --branch.
func TestNamesAndChecks(t *testing.T) {
	t.Parallel()

	t.Run("subcommands", func(t *testing.T) {
		want := map[Name]string{
			CheckTarget: "flow-check-target", Fetch: "flow-fetch", Checkout: "flow-checkout",
			WorktreeCreate: "flow-worktree-create", WorktreeCheck: "flow-worktree-check",
			WorktreeRemove: "flow-worktree-remove", VerifySubmission: "flow-verify-submission",
			ExportFix: "flow-export-fix", ChangeSize: "flow-change-size", LsRemote: "flow-ls-remote",
		}
		if len(want) != 10 || len(columns) != len(want) {
			t.Fatalf("%d names, %d steps with columns", len(want), len(columns))
		}
		for n, s := range want {
			if string(n) != s {
				t.Errorf("%q, want %q", n, s)
			}
			if !n.DeclaresMainClone() {
				t.Errorf("%s: DeclaresMainClone false", n)
			}
			if _, ok := columns[n]; !ok {
				t.Errorf("%s has no columns", n)
			}
		}
	})

	t.Run("commits", func(t *testing.T) {
		valid := []string{strings.Repeat("0a", 20), strings.Repeat("f9", 32)}
		invalid := []string{
			"", strings.Repeat("a", 39), strings.Repeat("a", 41), strings.Repeat("a", 63), strings.Repeat("a", 65),
			strings.Repeat("A", 40), strings.Repeat("g", 40), "HEAD",
		}
		for _, s := range valid {
			if !validCommit(s) {
				t.Errorf("validCommit(%q) = false", s)
			}
		}
		for _, s := range invalid {
			if validCommit(s) {
				t.Errorf("validCommit(%q) = true", s)
			}
		}
	})

	t.Run("tree paths", func(t *testing.T) {
		valid := []string{"docs/design/a.md", "README", "a b/c", "x..y", ".github/ci.yml"}
		invalid := []string{"", ".", "/docs", "docs/", "a//b", "./a", "a/./b", "a/../b", "..", "a\x00b"}
		for _, s := range valid {
			if !ValidTreePath(s) {
				t.Errorf("ValidTreePath(%q) = false", s)
			}
		}
		for _, s := range invalid {
			if ValidTreePath(s) {
				t.Errorf("ValidTreePath(%q) = true", s)
			}
		}
	})

	t.Run("branch names agree with git", func(t *testing.T) {
		dir := t.TempDir()
		env := append(isolatedGitEnv(t), "GIT_CEILING_DIRECTORIES="+filepath.Dir(dir))
		names := []string{
			"release/1.0", "a..b", "x.lock", "-x", "-", "x/-y", "a b", "@", "a/", "a//b", "main", "unit/195-steps",
			"/a", "a.", ".a", "a/.b", "a/b.lock", "a.lock/b", ".lock", "a/.", "a@{b", "@{", "a@b",
			"x/@", "a{b", "a\\b", "a~b", "a^b", "a:b", "a?b", "a*b", "a[b", "a\tb", "a\x7fb", "a\x01b",
			"é", "HEAD", "HEAD/x", "x/HEAD", "", "a/b/c", "x..",
		}
		seen := map[bool]int{}
		for _, name := range names {
			cmd := exec.Command("git", "check-ref-format", "--branch", name)
			cmd.Dir, cmd.Env = dir, env
			err := cmd.Run()
			var exit *exec.ExitError
			if err != nil && !errors.As(err, &exit) {
				t.Fatalf("git check-ref-format %q: %v", name, err)
			}
			gitValid := err == nil
			seen[gitValid]++
			if got := ValidBranchName(name); got != gitValid {
				t.Errorf("ValidBranchName(%q) = %v, git check-ref-format says %v", name, got, gitValid)
			}
		}
		if seen[true] == 0 || seen[false] == 0 {
			t.Fatalf("the table needs names git accepts and names it refuses: %v", seen)
		}
	})
}
