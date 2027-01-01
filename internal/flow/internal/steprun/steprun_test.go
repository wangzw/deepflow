package steprun

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/steps"
)

const testProject ids.ProjectID = "0190c3a2-7b5e-7d6f-8a9b-0c1d2e3f4a5b"

const (
	testRepo     = "/srv/p/main"
	testWorktree = "/srv/p/main/.workflow/worktrees/u-1"
	testURL      = "https://git.example.invalid/o/r.git"
)

var (
	testCommitA = strings.Repeat("a1", 20)
	testCommitB = strings.Repeat("b2", 20)
)

// validSteps gives a valid request of each of the ten steps.
func validSteps() []Step {
	return []Step{
		steps.CheckTargetRequest{Repo: testRepo, URL: testURL, Target: "main"},
		steps.FetchRequest{Repo: testRepo, URL: testURL, Targets: []string{"main"}},
		steps.CheckoutRequest{Repo: testRepo, URL: testURL, Target: "main", Checkout: testRepo + "/.workflow/checkouts/main"},
		steps.WorktreeCreateRequest{Repo: testRepo, Worktree: testWorktree, Branch: "unit/u-1", Start: testCommitA},
		steps.WorktreeCheckRequest{Repo: testRepo, Worktree: testWorktree, Branch: "unit/u-1"},
		steps.WorktreeRemoveRequest{Repo: testRepo, Worktree: testWorktree, Branch: "unit/u-1"},
		steps.VerifySubmissionRequest{Repo: testRepo, Worktree: testWorktree, Branch: "unit/u-1", Start: testCommitA, Tip: testCommitB},
		steps.ExportFixRequest{
			Repo: testRepo, Start: testCommitA, End: testCommitB, Base: testCommitA, Tip: testCommitB,
			Export: testRepo + "/.workflow/exports/fix.patch",
		},
		steps.ChangeSizeRequest{Repo: testRepo, Base: testCommitA, Tip: testCommitB},
		steps.LsRemoteRequest{Repo: testRepo, URL: testURL},
	}
}

// validRequest returns a valid request that runs step.
func validRequest(step Step) Request {
	return Request{
		Project: testProject,
		Key:     "action-1#0",
		Origin:  "action-1",
		Timeout: 10 * time.Minute,
		Step:    step,
	}
}

// fakeStep is a Step with fixed arguments and validation error.
type fakeStep struct {
	args []string
	err  error
}

func (s fakeStep) Args() []string  { return s.args }
func (s fakeStep) Validate() error { return s.err }

// TestRequestValidate checks that Validate accepts a request of every step and refuses
// each invalid field with an error naming it.
func TestRequestValidate(t *testing.T) {
	t.Parallel()

	var names []steps.Name
	for _, step := range validSteps() {
		req := validRequest(step)
		req.Stderr = true
		if err := req.Validate(); err != nil {
			t.Errorf("Validate of a valid %s request: %v", step.Args()[0], err)
		}
		names = append(names, steps.Name(step.Args()[0]))
	}
	all := []steps.Name{
		steps.CheckTarget, steps.Fetch, steps.Checkout, steps.WorktreeCreate, steps.WorktreeCheck,
		steps.WorktreeRemove, steps.VerifySubmission, steps.ExportFix, steps.ChangeSize, steps.LsRemote,
	}
	if !slices.Equal(names, all) {
		t.Fatalf("the valid requests run %v, want every step %v", names, all)
	}

	longest := validRequest(steps.VerifySubmissionRequest{
		Repo: testRepo, Worktree: testWorktree, Branch: "unit/u-1", Start: testCommitA, Tip: testCommitB,
	})
	longest.Key = ids.IdempotencyKey(strings.Repeat("k", 232))
	if err := longest.Validate(); err != nil {
		t.Errorf("Validate of a 232-byte Key: %v", err)
	}

	changeSize := steps.ChangeSizeRequest{Repo: testRepo, Base: testCommitA, Tip: testCommitB}
	cases := []struct {
		name   string
		change func(*Request)
		fields []string
	}{
		{"empty project", func(r *Request) { r.Project = "" }, []string{"Project"}},
		{"uppercase project", func(r *Request) { r.Project = ids.ProjectID(strings.ToUpper(string(testProject))) }, []string{"Project"}},
		{"empty key", func(r *Request) { r.Key = "" }, []string{"Key"}},
		{"key with a blank", func(r *Request) { r.Key = "action 1" }, []string{"Key"}},
		{"key over 255 bytes", func(r *Request) { r.Key = ids.IdempotencyKey(strings.Repeat("k", 256)) }, []string{"Key"}},
		{"key without room for the longest step", func(r *Request) {
			r.Key = ids.IdempotencyKey(strings.Repeat("k", 233))
		}, []string{"Key"}},
		{"empty origin", func(r *Request) { r.Origin = "" }, []string{"Origin"}},
		{"zero timeout", func(r *Request) { r.Timeout = 0 }, []string{"Timeout"}},
		{"negative timeout", func(r *Request) { r.Timeout = -time.Second }, []string{"Timeout"}},
		{"nil step", func(r *Request) { r.Step = nil }, []string{"Step"}},
		{"step refused by its own validation", func(r *Request) {
			r.Step = steps.ChangeSizeRequest{Repo: testRepo, Base: testCommitA}
		}, []string{"Step"}},
		{"step without arguments", func(r *Request) { r.Step = fakeStep{} }, []string{"Step"}},
		{"step that is not a flow step", func(r *Request) {
			r.Step = fakeStep{args: []string{"train-fetch", "--repo=" + testRepo}}
		}, []string{"Step"}},
		{"step without --repo=", func(r *Request) {
			r.Step = fakeStep{args: []string{string(steps.LsRemote), "--url=" + testURL}}
		}, []string{"Step"}},
		{"step with two --repo=", func(r *Request) {
			r.Step = fakeStep{args: []string{string(steps.LsRemote), "--repo=" + testRepo, "--repo=/srv/q/main"}}
		}, []string{"Step"}},
		{"step with --repo= as the subcommand only", func(r *Request) {
			r.Step = fakeStep{args: []string{"--repo=" + testRepo}}
		}, []string{"Step"}},
		{"every field", func(r *Request) { *r = Request{} }, []string{"Project", "Key", "Origin", "Timeout", "Step"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := validRequest(changeSize)
			tc.change(&req)
			err := req.Validate()
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("Validate = %v, want an error wrapping ErrInvalid", err)
			}
			for _, field := range []string{"Project", "Key", "Origin", "Timeout", "Step"} {
				if named, want := strings.Contains(err.Error(), field+":"), slices.Contains(tc.fields, field); named != want {
					t.Errorf("Validate = %q: names %s %t, want %t", err, field, named, want)
				}
			}
		})
	}
}

// TestEndingTexts checks the texts of Ending, their order, parsing and validity.
func TestEndingTexts(t *testing.T) {
	t.Parallel()

	want := []struct {
		e    Ending
		text string
	}{
		{EndResult, "result"},
		{EndNoResult, "no-result"},
		{EndTimeout, "timeout"},
		{EndLost, "lost"},
		{EndLostNeverStarted, "lost-never-started"},
		{EndNoSandboxPlace, "no-sandbox-place"},
		{EndBackendUnreachable, "sandbox-backend-unreachable"},
		{EndStartUnknown, "start-unknown"},
		{EndSandboxUnusable, "project-sandbox-unusable"},
		{EndNotStarted, "not-started"},
	}
	values := Ending("").Values()
	if len(values) != len(want) {
		t.Fatalf("Values = %v, want %d values", values, len(want))
	}
	for i, w := range want {
		if values[i] != w.e || w.e.String() != w.text {
			t.Errorf("value %d = %q with text %q, want %q", i, values[i], values[i].String(), w.text)
		}
		if !w.e.Valid() {
			t.Errorf("%q is not valid", w.e)
		}
		if got, err := ParseEnding(w.text); err != nil || got != w.e {
			t.Errorf("ParseEnding(%q) = %q, %v, want %q", w.text, got, err, w.e)
		}
	}
	values[0] = EndNotStarted
	if Ending("").Values()[0] != EndResult {
		t.Error("changing the slice Values returned changed the values")
	}
	for _, text := range []string{"", "ended", "Result", "result "} {
		if Ending(text).Valid() {
			t.Errorf("Ending(%q) is valid", text)
		}
		if got, err := ParseEnding(text); !errors.Is(err, ErrInvalid) || got != "" {
			t.Errorf("ParseEnding(%q) = %q, %v, want an error wrapping ErrInvalid", text, got, err)
		}
	}
}

// TestResultDefaults checks Done, Counted and Cause against the rows of the table in
// design-flow "执行和结局".
func TestResultDefaults(t *testing.T) {
	t.Parallel()

	cases := []struct {
		row     string // the design table's row
		ending  Ending
		outcome steps.Outcome // the document's outcome, for EndResult
		done    bool
		counted bool
		cause   string
	}{
		{"有结果", EndResult, steps.OutcomeOK, true, false, ""},
		{"有结果", EndResult, steps.OutcomeCheckFailed, true, false, ""},
		{"有结果", EndResult, steps.OutcomeError, false, true, ""},
		{"没有结果", EndNoResult, "", false, true, ""},
		{"超时", EndTimeout, "", false, true, ""},
		{"丢失", EndLost, "", false, true, ""},
		{"丢失", EndLostNeverStarted, "", false, false, ""},
		{"没有名额", EndNoSandboxPlace, "", false, false, "sandbox-capacity"},
		{"后端连不上", EndBackendUnreachable, "", false, false, "sandbox-backend"},
		{"启动的结果未知", EndStartUnknown, "", false, false, "sandbox-backend"},
		{"专用沙箱不能用", EndSandboxUnusable, "", false, true, "project-sandbox:" + string(testProject)},
		{"没有启动", EndNotStarted, "", false, true, ""},
	}
	covered := map[Ending]bool{}
	for _, tc := range cases {
		covered[tc.ending] = true
		r := Result{Project: testProject, Step: steps.ChangeSize, Ending: tc.ending}
		if tc.outcome != "" {
			r.Document = &steps.Document{Schema: 1, Step: steps.ChangeSize, Outcome: tc.outcome}
		}
		if got := r.Done(); got != tc.done {
			t.Errorf("row %s (%s %s): Done = %t, want %t", tc.row, tc.ending, tc.outcome, got, tc.done)
		}
		if got := r.Counted(); got != tc.counted {
			t.Errorf("row %s (%s %s): Counted = %t, want %t", tc.row, tc.ending, tc.outcome, got, tc.counted)
		}
		if got := r.Cause(); got != tc.cause {
			t.Errorf("row %s (%s %s): Cause = %q, want %q", tc.row, tc.ending, tc.outcome, got, tc.cause)
		}
	}
	for _, e := range endings {
		if !covered[e] {
			t.Errorf("no row for ending %q", e)
		}
	}
}
