package steps

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// okDocuments gives an OutcomeOK document of every step with every result field set.
func okDocuments() []Document {
	export := ExportFile{Path: "/srv/p/main/.workflow/exports/s-1.patch", SHA256: strings.Repeat("0f", 32), Bytes: 4096}
	size := Size{
		Files: 7, CodeAdded: 120, CodeDeleted: 30, TestAdded: 80, TestDeleted: 5, DocAdded: 12, DocDeleted: 2,
		GeneratedAdded: 400, GeneratedDeleted: 390,
	}
	return []Document{
		{
			Schema: 1, Step: CheckTarget, Outcome: OutcomeOK,
			CheckTarget: &CheckTargetResult{Target: "main", Exists: true, Commit: commitA, Path: "docs/a.md", PathExists: true},
		},
		{
			Schema: 1, Step: Fetch, Outcome: OutcomeOK, Fetch: &FetchResult{Targets: []FetchedTarget{
				{Target: "main", Exists: true, Commit: commitB, Previous: commitA, Changed: true, Contains: []string{commitE, commitD}},
				{Target: "gone", Commit: commitC, Previous: commitC},
			}},
		},
		{
			Schema: 1, Step: Checkout, Outcome: OutcomeOK,
			Checkout: &CheckoutResult{Target: "main", Path: "/srv/p/main/.workflow/checkouts/main", Commit: commitA, Fetched: true, Created: true},
		},
		{
			Schema: 1, Step: WorktreeCreate, Outcome: OutcomeOK,
			WorktreeCreate: &WorktreeCreateResult{Branch: "unit/u-1", Path: worktree, Start: commitB, AlreadyPresent: true, Replaced: true},
		},
		{
			Schema: 1, Step: WorktreeCheck, Outcome: OutcomeOK,
			WorktreeCheck: &WorktreeCheckResult{Branch: "unit/u-1", Path: worktree, BranchExists: true, Tip: commitB, WorktreeExisted: true, Rebuilt: true},
		},
		{
			Schema: 1, Step: WorktreeRemove, Outcome: OutcomeOK,
			WorktreeRemove: &WorktreeRemoveResult{Branch: "unit/u-1", Path: worktree, WorktreeRemoved: true, BranchDeleted: true},
		},
		{
			Schema: 1, Step: VerifySubmission, Outcome: OutcomeOK, VerifySubmission: &VerifySubmissionResult{
				Branch: "unit/u-1", Start: commitA, Tip: commitC, Commits: 3, Problems: []Problem{},
				Dirty: []string{}, Size: &size, Export: &export,
			},
		},
		{Schema: 1, Step: ExportFix, Outcome: OutcomeOK, ExportFix: &ExportFixResult{Export: export}},
		{Schema: 1, Step: ChangeSize, Outcome: OutcomeOK, ChangeSize: &ChangeSizeResult{Size: size}},
		{Schema: 1, Step: LsRemote, Outcome: OutcomeOK, LsRemote: &LsRemoteResult{Refs: 12}},
	}
}

func encode(t *testing.T, d Document) []byte {
	t.Helper()
	b, err := encodeDocument(d)
	if err != nil {
		t.Fatalf("encode %s: %v", d.Step, err)
	}
	return b
}

// TestExitColumns checks each step's exit codes and error reasons against the table of
// the contract, and the exit code of each outcome.
func TestExitColumns(t *testing.T) {
	t.Parallel()

	base := []Reason{ReasonUsage, ReasonUnsafeConfig}
	want := map[Name]struct {
		codes   []int
		reasons []Reason
	}{
		CheckTarget:      {[]int{0, 1}, append(slices.Clone(base), "fetch-failed", "object-error")},
		Fetch:            {[]int{0, 1}, append(slices.Clone(base), "fetch-failed", "object-error")},
		Checkout:         {[]int{0, 1}, append(slices.Clone(base), "target-missing", "path-occupied", "checkout-failed")},
		WorktreeCreate:   {[]int{0, 1}, append(slices.Clone(base), "fetch-failed", "target-missing", "object-error", "branch-exists", "path-occupied", "ref-update-failed", "worktree-failed")},
		WorktreeCheck:    {[]int{0, 1}, append(slices.Clone(base), "path-occupied", "worktree-failed")},
		WorktreeRemove:   {[]int{0, 1}, append(slices.Clone(base), "path-occupied", "worktree-failed", "ref-delete-failed")},
		VerifySubmission: {[]int{0, 1, 12}, append(slices.Clone(base), "branch-missing", "worktree-missing", "object-error", "status-failed", "export-failed")},
		ExportFix:        {[]int{0, 1}, append(slices.Clone(base), "object-error", "range-invalid", "segment-invalid", "fix-not-in-segment", "export-failed")},
		ChangeSize:       {[]int{0, 1}, append(slices.Clone(base), "object-error")},
		LsRemote:         {[]int{0, 1}, append(slices.Clone(base), "remote-unreachable")},
	}
	if len(columns) != len(want) {
		t.Fatalf("%d steps have columns, want %d", len(columns), len(want))
	}
	for n, w := range want {
		cols := columns[n]
		codes := []int{int(exitCodes[OutcomeError])}
		for _, o := range cols.outcomes {
			codes = append(codes, int(exitCodes[o]))
		}
		slices.Sort(codes)
		if !slices.Equal(codes, w.codes) {
			t.Errorf("%s: exit codes %v, want %v", n, codes, w.codes)
		}
		if !slices.Equal(cols.reasons, w.reasons) {
			t.Errorf("%s: reasons %q, want %q", n, cols.reasons, w.reasons)
		}
	}
	for o, code := range map[Outcome]int{"ok": 0, "error": 1, "check_failed": 12} {
		if got, ok := exitCodes[o]; !ok || int(got) != code {
			t.Errorf("outcome %q: exit code %d (%v), want %d", o, got, ok, code)
		}
	}
	if len(exitCodes) != 3 {
		t.Errorf("%d outcomes have exit codes, want 3", len(exitCodes))
	}
}

// TestDecodeResult checks that the documents every step may write decode to what was
// written, that the wire form is one snake_case JSON object per line, and that any
// other exit code or output is ErrNoResult.
func TestDecodeResult(t *testing.T) {
	t.Parallel()

	t.Run("ok documents", func(t *testing.T) {
		t.Parallel()
		for _, d := range okDocuments() {
			got, err := Decode(d.Step, 0, encode(t, d))
			if err != nil {
				t.Errorf("%s: %v", d.Step, err)
				continue
			}
			if !reflect.DeepEqual(got, d) {
				t.Errorf("%s: decoded %+v\nwant %+v", d.Step, got, d)
			}
		}
	})

	t.Run("check_failed and error documents", func(t *testing.T) {
		t.Parallel()
		failed := Document{Schema: 1, Step: VerifySubmission, Outcome: OutcomeCheckFailed, VerifySubmission: &VerifySubmissionResult{
			Branch: "unit/u-1", Start: commitA, Tip: commitB, Commits: 2,
			Problems:   []Problem{ProblemTipMismatch, ProblemWorktreeNotOnBranch, ProblemWorktreeDirty},
			Dirty:      []string{"a.go", "b/c.md"},
			DirtyTotal: 9,
		}}
		got, err := Decode(VerifySubmission, 12, encode(t, failed))
		if err != nil || !reflect.DeepEqual(got, failed) {
			t.Errorf("check_failed: decoded %+v, %v", got, err)
		}
		for n, cols := range columns {
			for _, r := range cols.reasons {
				d := Document{Schema: 1, Step: n, Outcome: OutcomeError, Reason: r, Detail: "failed: <stderr> & more"}
				decoded, decodeErr := Decode(n, 1, encode(t, d))
				if decodeErr != nil || !reflect.DeepEqual(decoded, d) {
					t.Errorf("%s %s: decoded %+v, %v", n, r, decoded, decodeErr)
				}
			}
		}
	})

	t.Run("wire form", func(t *testing.T) {
		t.Parallel()
		for d, want := range map[*Document]string{
			&okDocuments()[1]: `{"schema":1,"step":"flow-fetch","outcome":"ok","targets":[` +
				`{"target":"main","exists":true,"commit":"` + commitB + `","previous":"` + commitA + `","changed":true,"contains":["` + commitE + `","` + commitD + `"]},` +
				`{"target":"gone","exists":false,"commit":"` + commitC + `","previous":"` + commitC + `","changed":false,"contains":null}]}` + "\n",
			&okDocuments()[6]: `{"schema":1,"step":"flow-verify-submission","outcome":"ok","branch":"unit/u-1","start":"` + commitA +
				`","tip":"` + commitC + `","commits":3,"problems":[],"dirty":[],"dirty_total":0,"size":{"files":7,"code_added":120,` +
				`"code_deleted":30,"test_added":80,"test_deleted":5,"doc_added":12,"doc_deleted":2,"generated_added":400,` +
				`"generated_deleted":390},"export":{"path":"/srv/p/main/.workflow/exports/s-1.patch","sha256":"` +
				strings.Repeat("0f", 32) + `","bytes":4096}}` + "\n",
			{Schema: 1, Step: Checkout, Outcome: OutcomeError, Reason: ReasonCheckoutFailed, Detail: "a<b&c"}: `{"schema":1,` +
				`"step":"flow-checkout","outcome":"error","reason":"checkout-failed","detail":"a<b&c"}` + "\n",
		} {
			if got := string(encode(t, *d)); got != want {
				t.Errorf("%s:\n got %s\nwant %s", d.Step, got, want)
			}
		}
	})

	t.Run("white space around the document", func(t *testing.T) {
		t.Parallel()
		d := okDocuments()[9]
		stdout := append([]byte(" \r\n\t"), encode(t, d)...)
		stdout = append(stdout, "\n\n "...)
		if got, err := Decode(LsRemote, 0, stdout); err != nil || !reflect.DeepEqual(got, d) {
			t.Errorf("decoded %+v, %v", got, err)
		}
	})

	const (
		lsOK    = `{"schema":1,"step":"flow-ls-remote","outcome":"ok","refs":1}`
		lsUsage = `{"schema":1,"step":"flow-ls-remote","outcome":"error","reason":"usage"}`
	)
	bad := []struct {
		name   string
		step   Name
		exit   int
		stdout string
	}{
		{"unknown step", "flow-nope", 0, `{"schema":1,"step":"flow-nope","outcome":"ok"}`},
		{"train step", "train-fetch", 1, `{"schema":1,"step":"train-fetch","outcome":"error","reason":"usage"}`},
		{"check_failed of a step without checks", LsRemote, 12, `{"schema":1,"step":"flow-ls-remote","outcome":"check_failed","refs":1}`},
		{"conflict exit code", Fetch, 10, `{"schema":1,"step":"flow-fetch","outcome":"conflict","targets":[]}`},
		{"no-change exit code", LsRemote, 11, lsOK},
		{"runtime exit code", LsRemote, 2, lsOK},
		{"credential helper exit code", LsRemote, 75, lsOK},
		{"negative exit code", LsRemote, -1, lsOK},
		{"empty output", LsRemote, 0, ""},
		{"white space only", LsRemote, 0, " \n"},
		{"array", LsRemote, 0, `[]`},
		{"null", LsRemote, 0, `null`},
		{"text after the document", LsRemote, 0, lsOK + "\nrefs: 1"},
		{"two documents", LsRemote, 0, lsOK + "\n" + lsOK},
		{"unknown field", LsRemote, 0, `{"schema":1,"step":"flow-ls-remote","outcome":"ok","refs":1,"extra":true}`},
		{"another step's field", LsRemote, 0, `{"schema":1,"step":"flow-ls-remote","outcome":"ok","refs":1,"targets":[]}`},
		{"build field", LsRemote, 1, `{"schema":1,"step":"flow-ls-remote","outcome":"error","reason":"usage","build":"b-1"}`},
		{"wrong type", LsRemote, 0, `{"schema":1,"step":"flow-ls-remote","outcome":"ok","refs":"1"}`},
		{"truncated", LsRemote, 0, lsOK[:len(lsOK)-1]},
		{"schema 2", LsRemote, 0, `{"schema":2,"step":"flow-ls-remote","outcome":"ok","refs":1}`},
		{"no schema", LsRemote, 0, `{"step":"flow-ls-remote","outcome":"ok","refs":1}`},
		{"another step's document", LsRemote, 1, `{"schema":1,"step":"flow-fetch","outcome":"error","reason":"usage"}`},
		{"ok with exit code 1", LsRemote, 1, lsOK},
		{"error with exit code 0", LsRemote, 0, lsUsage},
		{"reason of another step", LsRemote, 1, `{"schema":1,"step":"flow-ls-remote","outcome":"error","reason":"fetch-failed"}`},
		{"error without a reason", LsRemote, 1, `{"schema":1,"step":"flow-ls-remote","outcome":"error","detail":"x"}`},
		{"ok with a reason", LsRemote, 0, `{"schema":1,"step":"flow-ls-remote","outcome":"ok","reason":"usage","refs":1}`},
		{"ok with a detail", LsRemote, 0, `{"schema":1,"step":"flow-ls-remote","outcome":"ok","detail":"x","refs":1}`},
		{"ok without a result", LsRemote, 0, `{"schema":1,"step":"flow-ls-remote","outcome":"ok"}`},
		{"error with a result", LsRemote, 1, `{"schema":1,"step":"flow-ls-remote","outcome":"error","reason":"usage","refs":0}`},
		{"error with a null result field", ExportFix, 1, `{"schema":1,"step":"flow-export-fix","outcome":"error","reason":"export-failed","export":null}`},
		{"ok verification with problems", VerifySubmission, 0, `{"schema":1,"step":"flow-verify-submission","outcome":"ok","problems":["worktree-dirty"]}`},
		{"check_failed without problems", VerifySubmission, 12, `{"schema":1,"step":"flow-verify-submission","outcome":"check_failed","problems":[]}`},
		{"check_failed with an unknown problem", VerifySubmission, 12, `{"schema":1,"step":"flow-verify-submission","outcome":"check_failed","problems":["dirty"]}`},
		{"check_failed without a result", VerifySubmission, 12, `{"schema":1,"step":"flow-verify-submission","outcome":"check_failed"}`},
	}
	for _, tt := range bad {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			d, err := Decode(tt.step, tt.exit, []byte(tt.stdout))
			if !errors.Is(err, ErrNoResult) {
				t.Fatalf("Decode = %+v, %v; want ErrNoResult", d, err)
			}
			if !reflect.DeepEqual(d, Document{}) {
				t.Errorf("Decode returned %+v with the error", d)
			}
		})
	}
}
