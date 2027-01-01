package steps

import (
	"errors"
	"os/exec"
	"strings"
	"testing"
)

// TestNamesAndIDs checks the subcommand names, the id and commit checks, the branch-name
// check against git check-ref-format, and the ref and branch names of builds and entries.
func TestNamesAndIDs(t *testing.T) {
	t.Parallel()

	t.Run("subcommands", func(t *testing.T) {
		want := map[Name]string{
			Fetch: "train-fetch", Replay: "train-replay", BasicCheck: "train-basic-check",
			Restore: "train-restore", Push: "train-push", Hold: "train-hold", Drop: "train-drop",
			Sweep: "train-sweep",
		}
		for n, s := range want {
			if string(n) != s {
				t.Errorf("%q, want %q", n, s)
			}
			if got := n.DeclaresMainClone(); got != (n != BasicCheck) {
				t.Errorf("%s: DeclaresMainClone %v", n, got)
			}
		}
	})

	t.Run("ids", func(t *testing.T) {
		valid := []string{"3f2b8c1e-9d4a-4e6f-8b7c-1a2d3e4f5a6b", strings.Repeat("a", MaxIDLength), "b1", "0-x", "A"}
		invalid := []string{
			strings.Repeat("a", MaxIDLength+1), "", "-a", "b.lock", "a..b", ".x", "a/b", "a_b", "a b", "é",
		}
		for _, s := range valid {
			if !ValidID(s) {
				t.Errorf("ValidID(%q) = false", s)
			}
		}
		for _, s := range invalid {
			if ValidID(s) {
				t.Errorf("ValidID(%q) = true", s)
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

	t.Run("branch names agree with git", func(t *testing.T) {
		env := isolatedGitEnv(t, t.TempDir())
		names := []string{
			"release/1.0", "a..b", "x.lock", "-x", "a b", "@", "a/", "a//b", "main", "train/b-1",
			"/a", "a.", ".a", "a/.b", "a/b.lock", "a.lock/b", ".lock", "a/.", "a@{b", "@{", "a@b",
			"x/@", "a{b", "a\\b", "a~b", "a^b", "a:b", "a?b", "a*b", "a[b", "a\tb", "a\x7fb", "a\x01b",
			"é", "HEAD", "", "a/b/c", "x..",
		}
		seen := map[bool]int{}
		for _, name := range names {
			cmd := exec.Command("git", "check-ref-format", "refs/heads/"+name)
			cmd.Env = env
			err := cmd.Run()
			var exit *exec.ExitError
			if err != nil && !errors.As(err, &exit) {
				t.Fatalf("git check-ref-format %q: %v", name, err)
			}
			gitValid := err == nil
			seen[gitValid]++
			if got := validBranchName(name); got != gitValid {
				t.Errorf("validBranchName(%q) = %v, git check-ref-format says %v", name, got, gitValid)
			}
		}
		if seen[true] == 0 || seen[false] == 0 {
			t.Fatalf("the table needs names git accepts and names it refuses: %v", seen)
		}
	})

	t.Run("refs and branches", func(t *testing.T) {
		for got, want := range map[string]string{
			BuildRef("b-1"):      "refs/deepflow/train/build/b-1",
			FixedRef("e-1"):      "refs/deepflow/train/fixed/e-1",
			SegmentBranch("b-1"): "train/b-1",
		} {
			if got != want {
				t.Errorf("%q, want %q", got, want)
			}
		}
	})
}
