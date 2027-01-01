package steps

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// readExport reads the file e names and fails the test unless its digest and length are
// e's.
func readExport(t *testing.T, e *ExportFile) string {
	t.Helper()
	content, err := os.ReadFile(e.Path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(content)
	if hex.EncodeToString(sum[:]) != e.SHA256 || int64(len(content)) != e.Bytes {
		t.Fatalf("export %+v does not describe the %d bytes written", *e, len(content))
	}
	return string(content)
}

// TestVerifySubmission checks that flow-verify-submission passes a submission of commits
// with its size and export, passes a report without commits, lists every check that does
// not pass without writing an export, and fails on a missing branch or worktree.
func TestVerifySubmission(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	before := f.mainState()
	path := f.path(".workflow/worktrees/u-1")
	f.git(f.repo, "worktree", "add", "-q", "-b", "u-1", path, f.base)
	first := f.commit(path, "code", map[string]string{"a.go": "package a\n\nfunc A() {}\n"})
	tip := f.commit(path, "test", map[string]string{"a_test.go": "package a\n"})
	export := f.path(".workflow/exports/s-1.patch")
	q := VerifySubmissionRequest{Repo: f.repo, Worktree: path, Branch: "u-1", Start: f.base, Tip: tip, Export: export}

	v := f.ok(q).VerifySubmission
	want := VerifySubmissionResult{Branch: "u-1", Start: f.base, Tip: tip, Commits: 2, Size: &Size{Files: 2, CodeAdded: 2, TestAdded: 1}}
	if e := v.Export; e == nil || e.Path != export {
		t.Fatalf("export %+v", v.Export)
	}
	content := readExport(t, v.Export)
	v.Export = nil
	if !reflect.DeepEqual(*v, want) {
		t.Fatalf("result %+v, want %+v", *v, want)
	}
	if !strings.Contains(content, "diff --git a/a.go b/a.go\n") || !strings.Contains(content, "+func A() {}\n") || !strings.Contains(content, "a_test.go") {
		t.Fatalf("export %q", content)
	}

	unwritten := q
	unwritten.Export = f.path(".workflow/exports/s-2.patch")
	checkFailed := func(what string, q VerifySubmissionRequest, problems ...Problem) *VerifySubmissionResult {
		t.Helper()
		d := f.step(q)
		if d.Outcome != OutcomeCheckFailed || !slices.Equal(d.VerifySubmission.Problems, problems) {
			t.Fatalf("%s: outcome %s %s, problems %v, want %v", what, d.Outcome, d.Reason, d.VerifySubmission, problems)
		}
		if d.VerifySubmission.Size != nil || d.VerifySubmission.Export != nil {
			t.Fatalf("%s: size or export set: %+v", what, d.VerifySubmission)
		}
		return d.VerifySubmission
	}
	mismatch := unwritten
	mismatch.Tip = first
	checkFailed("tip mismatch", mismatch, ProblemTipMismatch)

	f.write(path, "a.go", "package a\n// dirty\n")
	f.write(path, "new.txt", "untracked\n")
	f.write(path, "build.log", "ignored\n")
	if v := checkFailed("dirty", mismatch, ProblemTipMismatch, ProblemWorktreeDirty); !slices.Equal(v.Dirty, []string{"a.go", "new.txt"}) || v.DirtyTotal != 2 {
		t.Fatalf("dirty %q, total %d", v.Dirty, v.DirtyTotal)
	}
	f.git(path, "checkout", "-q", "--", "a.go")
	if err := os.Remove(f.path(".workflow/worktrees/u-1/new.txt")); err != nil {
		t.Fatal(err)
	}

	f.git(path, "switch", "-q", "--detach", f.base)
	side := f.commit(path, "side", map[string]string{"s.txt": "s\n"})
	checkFailed("detached", unwritten, ProblemWorktreeNotOnBranch)
	f.git(path, "switch", "-q", "u-1")
	unrelated := unwritten
	unrelated.Start = side
	checkFailed("start not an ancestor", unrelated, ProblemStartNotAncestor)
	report := VerifySubmissionRequest{Repo: f.repo, Worktree: path, Branch: "u-1", Start: f.base, NoCommits: true}
	checkFailed("report with commits", report, ProblemHasCommits)
	if _, err := os.Lstat(unwritten.Export); err == nil {
		t.Fatal("a failed check wrote the export")
	}

	empty := f.path(".workflow/worktrees/u-2")
	f.git(f.repo, "worktree", "add", "-q", "-b", "u-2", empty, f.base)
	report.Worktree, report.Branch = empty, "u-2"
	if v := f.ok(report).VerifySubmission; v.Commits != 0 || v.Tip != f.base || v.Size != nil || v.Export != nil {
		t.Fatalf("report without commits %+v", v)
	}
	checkFailed("no commits", VerifySubmissionRequest{Repo: f.repo, Worktree: empty, Branch: "u-2", Start: f.base, Tip: f.base}, ProblemNoCommits)

	f.failed(VerifySubmissionRequest{Repo: f.repo, Worktree: path, Branch: "nosuch", Start: f.base, Tip: tip}, ReasonBranchMissing)
	f.failed(VerifySubmissionRequest{Repo: f.repo, Worktree: f.path(".workflow/worktrees/none"), Branch: "u-1", Start: f.base, Tip: tip}, ReasonWorktreeMissing)
	f.failed(VerifySubmissionRequest{Repo: f.repo, Worktree: path, Branch: "u-1", Start: strings.Repeat("0f", 20), Tip: tip}, ReasonObjectError)
	if after := f.mainState(); after != before {
		t.Errorf("main clone changed:\n%s\n%s", before, after)
	}
}

// TestChangeSize checks the classes of a change size: attributes from the tip's tree
// first, then names and directories unless the class's attribute is unset; a binary file
// counts without lines and a rename counts once.
func TestChangeSize(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	tip := f.commit(f.repo, "mixed", map[string]string{
		".gitattributes":  "gen/** linguist-generated\nnotes.txt linguist-documentation\ncheck/** devflow-test\ndocs/keep.md -linguist-documentation\n",
		"a.go":            "package a\n\nvar A = 1\n",
		"a_test.go":       "package a\n",
		"bin.dat":         "\x00\x01\x02",
		"check/run.sh":    "#!/bin/sh\n",
		"docs/d.md":       "# d\n\ntext\n",
		"docs/keep.md":    "k\n",
		"gen/x.pb.go":     "package gen\nvar X = 1\n",
		"go.sum":          "m v1 h1:x\n",
		"notes.txt":       "n\n",
		"testdata/in.txt": "in\n",
		"x.txt":           "1\n3\n",
	})
	want := Size{Files: 12, CodeAdded: 7, CodeDeleted: 1, TestAdded: 3, DocAdded: 3, GeneratedAdded: 3}
	if got := f.ok(ChangeSizeRequest{Repo: f.repo, Base: f.base, Tip: tip}).ChangeSize.Size; got != want {
		t.Fatalf("size %+v, want %+v", got, want)
	}
	f.git(f.repo, "mv", "x.txt", "z.txt")
	renamed := f.commit(f.repo, "rename", nil)
	if got := f.ok(ChangeSizeRequest{Repo: f.repo, Base: tip, Tip: renamed}).ChangeSize.Size; got != (Size{Files: 1}) {
		t.Fatalf("rename size %+v", got)
	}
	if got := f.ok(ChangeSizeRequest{Repo: f.repo, Base: tip, Tip: tip}).ChangeSize.Size; got != (Size{}) {
		t.Fatalf("empty change size %+v", got)
	}
	f.failed(ChangeSizeRequest{Repo: f.repo, Base: f.base, Tip: strings.Repeat("0f", 20)}, ReasonObjectError)
}

// TestExportFix checks that flow-export-fix writes the appended fixes and the conflict
// resolution against the mechanical replay of the approved range, and refuses an invalid
// range or segment, a fix outside the segment and an unwritable export.
func TestExportFix(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	before := f.mainState()
	wt := f.path(".workflow/worktrees/u-1")
	f.git(f.repo, "worktree", "add", "-q", "-b", "u-1", wt, f.base)
	approved := f.commit(wt, "unit change", map[string]string{"x.txt": "1\n2-unit\n3\n"})
	end := f.commit(wt, "unit file", map[string]string{"u.txt": "u\n"})
	target := f.advance("main", map[string]string{"x.txt": "1\n2-target\n3\n"})
	f.git(f.repo, "fetch", "-q", f.url, "+refs/heads/main:refs/remotes/origin/main")
	f.git(wt, "switch", "-q", "--detach", target)
	resolved := f.commit(wt, "unit change and file, conflict resolved", map[string]string{"x.txt": "1\n2-both\n3\n", "u.txt": "u\n"})
	fix := f.commit(wt, "fix the check", map[string]string{"y.txt": "fix\n"})
	export := f.path(".workflow/exports/fix-1.patch")
	q := ExportFixRequest{Repo: f.repo, Start: f.base, End: end, Base: target, Tip: fix, Fixes: []string{fix}, Export: export}

	e := f.ok(q).ExportFix.Export
	content := readExport(t, &e)
	fixes, resolution, ok := strings.Cut(content, "# Conflict resolution: from "+f.base+".."+end+" replayed onto "+target+" to "+resolved+"\n")
	if !ok || !strings.HasPrefix(fixes, "# Appended fixes: the commits after "+resolved+" up to "+fix+"\n") {
		t.Fatalf("export %q", content)
	}
	if !strings.Contains(fixes, "commit "+fix+"\n") || !strings.Contains(fixes, "fix the check") || !strings.Contains(fixes, "+fix\n") || strings.Contains(fixes, "2-both") {
		t.Fatalf("fixes part %q", fixes)
	}
	if !strings.Contains(resolution, "-<<<<<<< ") || !strings.Contains(resolution, "+2-both\n") || strings.Contains(resolution, "u.txt") || strings.Contains(resolution, "y.txt") {
		t.Fatalf("resolution part %q", resolution)
	}

	q.Tip, q.Fixes = resolved, nil
	e = f.ok(q).ExportFix.Export
	if content := readExport(t, &e); !strings.Contains(content, "after "+resolved+" up to "+resolved+"\n# Conflict resolution") {
		t.Fatalf("export without fixes %q", content)
	}

	q = ExportFixRequest{Repo: f.repo, Start: f.base, End: end, Base: target, Tip: fix, Fixes: []string{approved}, Export: export}
	f.failed(q, ReasonFixNotInSegment)
	q.Fixes = nil
	invalid := q
	invalid.Start, invalid.End = end, f.base
	f.failed(invalid, ReasonRangeInvalid)
	invalid = q
	invalid.Base, invalid.Tip = fix, target
	f.failed(invalid, ReasonSegmentInvalid)
	invalid = q
	invalid.End = strings.Repeat("0f", 20)
	f.failed(invalid, ReasonObjectError)
	f.write(f.repo, ".workflow/exports/dir/file", "x\n")
	invalid = q
	invalid.Export = f.path(".workflow/exports/dir")
	f.failed(invalid, ReasonExportFailed)
	if after := f.mainState(); after != before {
		t.Errorf("main clone changed:\n%s\n%s", before, after)
	}
}
