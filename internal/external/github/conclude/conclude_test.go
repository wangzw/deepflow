package conclude

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/external"
)

const appActions = 15368

func wf(id, suite int64, event, status, conclusion string) WorkflowRun {
	return WorkflowRun{
		ID: id, SuiteID: suite, Name: fmt.Sprintf("wf%d", id), Path: ".github/workflows/ci.yml", Event: event,
		Status: status, Conclusion: conclusion, URL: fmt.Sprintf("https://ci/runs/%d", id), Started: at(0), Updated: at(30),
	}
}

func done(id int64, name string, suite int64, conclusion string) CheckRun {
	r := running(id, name, suite)
	r.Status, r.Conclusion, r.Completed = "completed", conclusion, at(int(id)+1)
	return r
}

func running(id int64, name string, suite int64) CheckRun {
	return CheckRun{
		ID: id, Name: name, AppID: appActions, SuiteID: suite, Status: "in_progress", Started: at(int(id)),
		URL: fmt.Sprintf("https://ci/checks/%d", id),
	}
}

func mustConclude(t *testing.T, in Input) external.Conclusion {
	t.Helper()
	got, err := Conclude(in)
	if err != nil {
		t.Fatalf("Conclude: %v", err)
	}
	return got
}

func runNamesOf(c external.Conclusion) []string {
	var names []string
	for _, r := range c.Runs {
		names = append(names, r.Name)
	}
	return names
}

func evidenceNamesOf(c external.Conclusion) []string {
	var names []string
	for _, e := range c.Evidence {
		names = append(names, e.Check)
	}
	return names
}

// TestConcludeRequiredPassed checks that every passing value of the required checks makes the conclusion passed.
func TestConcludeRequiredPassed(t *testing.T) {
	for _, v := range []string{"success", "neutral", "skipped"} {
		in := Input{
			Scope: ScopeSegment,
			Required: Required{Checks: []RequiredCheck{
				{Context: "build", AppID: appActions}, {Context: "lint"}, {Context: "ext"},
			}},
			Runs:      []WorkflowRun{wf(1, 100, "pull_request", "completed", "success")},
			CheckRuns: []CheckRun{done(1, "build", 100, v), done(2, "lint", 100, "success")},
			Statuses:  []Status{{ID: 1, Context: "ext", State: "success", Created: at(5)}},
		}
		got := mustConclude(t, in)
		if got.State != external.ConclusionPassed || got.Evidence != nil {
			t.Errorf("%s: got %+v, want passed without evidence", v, got)
		}
		if names := runNamesOf(got); !slices.Equal(names, []string{"build", "ext", "lint"}) {
			t.Errorf("%s: runs = %v", v, names)
		}
	}
}

// TestConcludeRequiredFailureWins checks that a failing required check fails the conclusion although others are
// unfinished or missing.
func TestConcludeRequiredFailureWins(t *testing.T) {
	required := Required{Checks: []RequiredCheck{{Context: "a"}, {Context: "b"}, {Context: "missing"}}}
	for _, v := range []string{"failure", "cancelled", "timed_out", "action_required", "startup_failure", "stale"} {
		in := Input{
			Scope: ScopeSegment, Required: required,
			CheckRuns: []CheckRun{done(1, "a", 0, v), running(2, "b", 0)},
		}
		got := mustConclude(t, in)
		if got.State != external.ConclusionFailed || !slices.Equal(evidenceNamesOf(got), []string{"a"}) {
			t.Errorf("check run %s: got %+v, want failed with evidence of a", v, got)
		}
	}
	for _, v := range []string{"failure", "error"} {
		in := Input{
			Scope: ScopeTargetBranch, Required: required,
			CheckRuns: []CheckRun{running(2, "b", 0)},
			Statuses:  []Status{{ID: 1, Context: "a", State: v}},
		}
		if got := mustConclude(t, in); got.State != external.ConclusionFailed {
			t.Errorf("status %s: state = %s, want failed", v, got.State)
		}
	}
}

// TestConcludeRequiredMissingPending checks that a required check not present, present only from another app, or
// unfinished keeps the conclusion in progress.
func TestConcludeRequiredMissingPending(t *testing.T) {
	cases := []struct {
		name  string
		req   []RequiredCheck
		other CheckRun
	}{
		{"missing", []RequiredCheck{{Context: "a"}, {Context: "b"}}, done(9, "c", 0, "success")},
		{"other app", []RequiredCheck{{Context: "a"}, {Context: "b", AppID: 7}}, done(9, "b", 0, "failure")},
		{"unfinished", []RequiredCheck{{Context: "a"}, {Context: "b"}}, running(9, "b", 0)},
	}
	for _, tc := range cases {
		in := Input{
			Scope: ScopeSegment, Required: Required{Checks: tc.req},
			CheckRuns: []CheckRun{done(1, "a", 0, "success"), tc.other},
		}
		got := mustConclude(t, in)
		if got.State != external.ConclusionPending || got.Evidence != nil {
			t.Errorf("%s: got %+v, want pending without evidence", tc.name, got)
		}
	}
}

// TestConcludeRequiredIgnoresOthers checks that with required checks declared no other check, run or startup failure
// is judged or reported.
func TestConcludeRequiredIgnoresOthers(t *testing.T) {
	in := Input{
		Scope:    ScopeSegment,
		Required: Required{Checks: []RequiredCheck{{Context: "build", AppID: appActions}}},
		Runs: []WorkflowRun{
			wf(1, 100, "pull_request", "completed", "failure"),
			wf(2, 200, "pull_request", "queued", ""),
			wf(3, 300, "push", "completed", "startup_failure"),
		},
		CheckRuns: []CheckRun{done(1, "build", 100, "success"), done(2, "lint", 100, "failure")},
		Statuses:  []Status{{ID: 1, Context: "ext", State: "error"}},
	}
	got := mustConclude(t, in)
	if got.State != external.ConclusionPassed || !slices.Equal(runNamesOf(got), []string{"build"}) {
		t.Errorf("got %+v, want passed with the run of build only", got)
	}
}

// TestConcludeRequiredUnreadable checks that unreadable required checks are a refusal naming the admin permission,
// never judged as none declared.
func TestConcludeRequiredUnreadable(t *testing.T) {
	for _, req := range []Required{{Unreadable: true}, {Unreadable: true, Checks: []RequiredCheck{{Context: "a"}}}} {
		in := Input{
			Scope: ScopeTargetBranch, Required: req,
			Runs:      []WorkflowRun{wf(1, 100, "push", "completed", "failure")},
			CheckRuns: []CheckRun{done(1, "a", 100, "failure")},
		}
		got, err := Conclude(in)
		var rej *external.RejectedError
		if !errors.Is(err, external.ErrRejected) || !errors.As(err, &rej) {
			t.Fatalf("checks %v: err = %v, want a *RejectedError", req.Checks, err)
		}
		if !strings.Contains(rej.Text, "admin permission") || !strings.Contains(rej.Text, "required checks") {
			t.Errorf("text = %q, want it to name the admin permission", rej.Text)
		}
		if !reflect.DeepEqual(got, external.Conclusion{}) {
			t.Errorf("conclusion = %+v, want zero", got)
		}
		if ids := AnnotationsWanted(in); ids != nil {
			t.Errorf("AnnotationsWanted = %v, want nil", ids)
		}
	}
}

// TestConcludeNoneDeclaredWaitsForRuns checks that with no required checks a visible failure waits until every counted
// run, check run and status has finished.
func TestConcludeNoneDeclaredWaitsForRuns(t *testing.T) {
	failing := done(1, "a", 100, "failure")
	cases := []struct {
		name      string
		runs      []WorkflowRun
		checkRuns []CheckRun
		statuses  []Status
		want      external.ConclusionState
	}{
		{
			"run in progress",
			[]WorkflowRun{wf(1, 100, "pull_request", "completed", "failure"), wf(2, 200, "pull_request", "in_progress", "")},
			[]CheckRun{failing, done(2, "b", 200, "success")},
			nil, external.ConclusionPending,
		},
		{
			"run queued without check runs",
			[]WorkflowRun{wf(1, 100, "pull_request", "completed", "failure"), wf(2, 200, "push", "queued", "")},
			[]CheckRun{failing},
			nil, external.ConclusionPending,
		},
		{
			"check run in progress",
			[]WorkflowRun{wf(1, 100, "pull_request", "completed", "failure")},
			[]CheckRun{failing, running(2, "b", 0)},
			nil, external.ConclusionPending,
		},
		{
			"status pending",
			[]WorkflowRun{wf(1, 100, "pull_request", "completed", "failure")},
			[]CheckRun{failing},
			[]Status{{ID: 1, Context: "s", State: "pending"}},
			external.ConclusionPending,
		},
		{
			"all ended",
			[]WorkflowRun{wf(1, 100, "pull_request", "completed", "failure"), wf(2, 200, "pull_request", "completed", "success")},
			[]CheckRun{failing, done(2, "b", 200, "success")},
			nil, external.ConclusionFailed,
		},
	}
	for _, tc := range cases {
		in := Input{Scope: ScopeSegment, Runs: tc.runs, CheckRuns: tc.checkRuns, Statuses: tc.statuses}
		if got := mustConclude(t, in); got.State != tc.want {
			t.Errorf("%s: state = %s, want %s", tc.name, got.State, tc.want)
		}
	}
}

// TestConcludeNoneDeclaredNothingCounted checks that with no required checks and nothing counted the conclusion is in
// progress, not passed.
func TestConcludeNoneDeclaredNothingCounted(t *testing.T) {
	cases := []struct {
		name string
		in   Input
	}{
		{"empty segment", Input{Scope: ScopeSegment}},
		{"target branch without push", Input{
			Scope:     ScopeTargetBranch,
			Runs:      []WorkflowRun{wf(1, 100, "pull_request", "completed", "success")},
			CheckRuns: []CheckRun{done(1, "a", 100, "success"), done(2, "ext", 0, "success")},
		}},
		{"skipped run without check runs", Input{
			Scope: ScopeSegment,
			Runs:  []WorkflowRun{wf(1, 100, "pull_request", "completed", "skipped")},
		}},
	}
	for _, tc := range cases {
		got := mustConclude(t, tc.in)
		if got.State != external.ConclusionPending || got.Runs != nil {
			t.Errorf("%s: got %+v, want pending without runs", tc.name, got)
		}
	}
}

// TestConcludeNoneDeclaredSegment checks that on a segment every workflow run, other check run and status counts.
func TestConcludeNoneDeclaredSegment(t *testing.T) {
	build := func(prConclusion string) Input {
		pr := wf(2, 200, "pull_request", "completed", prConclusion)
		pr.Path = ".github/workflows/pr.yml"
		return Input{
			Scope:     ScopeSegment,
			Runs:      []WorkflowRun{wf(1, 100, "push", "completed", "success"), pr},
			CheckRuns: []CheckRun{done(1, "a", 100, "success"), done(2, "b", 200, prConclusion), done(3, "ext", 0, "success")},
			Statuses:  []Status{{ID: 1, Context: "s", State: "success"}},
		}
	}
	got := mustConclude(t, build("failure"))
	if got.State != external.ConclusionFailed || !slices.Equal(evidenceNamesOf(got), []string{"b"}) {
		t.Errorf("failing pull_request check: got %+v, want failed with evidence of b", got)
	}
	got = mustConclude(t, build("success"))
	if got.State != external.ConclusionPassed || !slices.Equal(runNamesOf(got), []string{"a", "b", "ext", "s"}) {
		t.Errorf("all passing: got %+v, want passed with four runs", got)
	}
}

// TestConcludeNoneDeclaredTargetBranch checks that on a target branch only push runs, their check runs and statuses
// count.
func TestConcludeNoneDeclaredTargetBranch(t *testing.T) {
	build := func(statusState string) Input {
		return Input{
			Scope: ScopeTargetBranch,
			Runs: []WorkflowRun{
				wf(1, 100, "push", "completed", "success"),
				wf(2, 200, "pull_request", "completed", "failure"),
				wf(3, 300, "schedule", "completed", "failure"),
				wf(4, 400, "pull_request", "in_progress", ""),
				wf(5, 500, "pull_request", "completed", "startup_failure"),
			},
			CheckRuns: []CheckRun{
				done(1, "a", 100, "success"), done(2, "b", 200, "failure"), done(3, "c", 300, "failure"),
				running(4, "d", 400), done(5, "ext", 0, "failure"),
			},
			Statuses: []Status{{ID: 1, Context: "s", State: statusState}},
		}
	}
	got := mustConclude(t, build("success"))
	if got.State != external.ConclusionPassed || !slices.Equal(runNamesOf(got), []string{"a", "s"}) {
		t.Errorf("got %+v, want passed with runs a and s", got)
	}
	got = mustConclude(t, build("failure"))
	if got.State != external.ConclusionFailed || !slices.Equal(evidenceNamesOf(got), []string{"s"}) {
		t.Errorf("failing status: got %+v, want failed with evidence of s", got)
	}
}

// TestConcludeStartupFailure checks that a counted workflow run that failed to start fails the conclusion with
// not-started evidence when no required check is declared, and leaves a missing required check in progress.
func TestConcludeStartupFailure(t *testing.T) {
	push := wf(2, 200, "push", "completed", "success")
	push.Path = ".github/workflows/push.yml"
	in := Input{
		Scope:     ScopeSegment,
		Runs:      []WorkflowRun{wf(1, 100, "pull_request", "completed", "failure"), push},
		CheckRuns: []CheckRun{done(1, "a", 200, "success")},
	}
	got := mustConclude(t, in)
	wantEv := []external.Evidence{{Check: "wf1", LogURL: "https://ci/runs/1", Class: external.FailureNotStarted}}
	if got.State != external.ConclusionFailed || !reflect.DeepEqual(got.Evidence, wantEv) {
		t.Errorf("got %+v, want failed with evidence %+v", got, wantEv)
	}
	wantRun := external.Run{Name: "wf1", URL: "https://ci/runs/1", Started: at(0), Ended: at(30)}
	if !slices.Contains(got.Runs, wantRun) {
		t.Errorf("runs = %+v, want %+v among them", got.Runs, wantRun)
	}

	in.Required = Required{Checks: []RequiredCheck{{Context: "a"}, {Context: "build"}}}
	if got := mustConclude(t, in); got.State != external.ConclusionPending {
		t.Errorf("required declared: state = %s, want pending", got.State)
	}

	in = Input{
		Scope:     ScopeTargetBranch,
		Runs:      []WorkflowRun{wf(1, 100, "pull_request", "completed", "startup_failure"), wf(2, 200, "push", "completed", "success")},
		CheckRuns: []CheckRun{done(1, "a", 200, "success")},
	}
	if got := mustConclude(t, in); got.State != external.ConclusionPassed {
		t.Errorf("pull_request startup failure on target branch: state = %s, want passed", got.State)
	}
}

// TestConcludeStartupFailureSuperseded checks that a workflow run that failed to start gives way to a counted run of
// the same workflow file with a higher id, whatever the input order, and to no other run.
func TestConcludeStartupFailureSuperseded(t *testing.T) {
	failedStart := WorkflowRun{
		ID: 1, SuiteID: 100, Name: "ci", Path: ".github/workflows/a.yml", Event: "pull_request",
		Status: "completed", Conclusion: "startup_failure", URL: "https://ci/runs/1",
	}
	later := failedStart
	later.ID, later.SuiteID, later.Conclusion, later.URL = 2, 200, "success", "https://ci/runs/2"
	laterFailedStart := later
	laterFailedStart.Conclusion = "startup_failure"
	otherFile := later
	otherFile.Path = ".github/workflows/b.yml"
	earlierPassed := failedStart
	earlierPassed.Conclusion = "success"
	pushFailedStart := failedStart
	pushFailedStart.Event = "push"

	cases := []struct {
		name      string
		scope     Scope
		runs      []WorkflowRun
		checkRuns []CheckRun
		want      external.ConclusionState
		runURLs   []string
		evURLs    []string
	}{
		{
			"later run passes", ScopeSegment,
			[]WorkflowRun{failedStart, later},
			[]CheckRun{done(1, "test", 200, "success")},
			external.ConclusionPassed,
			[]string{"https://ci/checks/1"},
			nil,
		},
		{
			"later run fails to start too", ScopeSegment,
			[]WorkflowRun{failedStart, laterFailedStart},
			nil,
			external.ConclusionFailed,
			[]string{"https://ci/runs/2"},
			[]string{"https://ci/runs/2"},
		},
		{
			"run of another workflow file", ScopeSegment,
			[]WorkflowRun{failedStart, otherFile},
			[]CheckRun{done(1, "test", 200, "success")},
			external.ConclusionFailed,
			[]string{"https://ci/runs/1", "https://ci/checks/1"},
			[]string{"https://ci/runs/1"},
		},
		{
			"earlier run passed", ScopeSegment,
			[]WorkflowRun{earlierPassed, laterFailedStart},
			[]CheckRun{done(1, "test", 100, "success")},
			external.ConclusionFailed,
			[]string{"https://ci/runs/2", "https://ci/checks/1"},
			[]string{"https://ci/runs/2"},
		},
		{
			"later run not counted", ScopeTargetBranch,
			[]WorkflowRun{pushFailedStart, later},
			[]CheckRun{done(1, "test", 200, "success")},
			external.ConclusionFailed,
			[]string{"https://ci/runs/1"},
			[]string{"https://ci/runs/1"},
		},
	}
	for _, tc := range cases {
		for _, reversed := range []bool{false, true} {
			runs := slices.Clone(tc.runs)
			if reversed {
				slices.Reverse(runs)
			}
			got := mustConclude(t, Input{Scope: tc.scope, Runs: runs, CheckRuns: tc.checkRuns})
			var runURLs, evURLs []string
			for _, r := range got.Runs {
				runURLs = append(runURLs, r.URL)
			}
			for _, e := range got.Evidence {
				evURLs = append(evURLs, e.LogURL)
			}
			if got.State != tc.want || !slices.Equal(runURLs, tc.runURLs) || !slices.Equal(evURLs, tc.evURLs) {
				t.Errorf("%s, reversed %v: state %s, runs %v, evidence %v; want %s, runs %v, evidence %v",
					tc.name, reversed, got.State, runURLs, evURLs, tc.want, tc.runURLs, tc.evURLs)
			}
		}
	}
}

// TestConcludeRerunReplacesFailure checks that a re-run attempt or a reopened request's new run replaces the failed
// check it repeats.
func TestConcludeRerunReplacesFailure(t *testing.T) {
	rerun := Input{
		Scope:     ScopeSegment,
		Runs:      []WorkflowRun{wf(1, 100, "pull_request", "completed", "success")},
		CheckRuns: []CheckRun{done(1, "test", 100, "failure"), done(2, "test", 100, "success")},
	}
	reopened := Input{
		Scope:     ScopeSegment,
		Runs:      []WorkflowRun{wf(1, 100, "pull_request", "completed", "failure"), wf(2, 200, "pull_request", "completed", "success")},
		CheckRuns: []CheckRun{done(1, "test", 100, "failure"), done(2, "test", 200, "success")},
	}
	for name, in := range map[string]Input{"rerun": rerun, "reopened": reopened} {
		for _, req := range []Required{{}, {Checks: []RequiredCheck{{Context: "test", AppID: appActions}}}} {
			in.Required = req
			got := mustConclude(t, in)
			want := []external.Run{{Name: "test", URL: "https://ci/checks/2", Started: at(2), Ended: at(3)}}
			if got.State != external.ConclusionPassed || !reflect.DeepEqual(got.Runs, want) {
				t.Errorf("%s, required %v: got %+v, want passed with runs %+v", name, req.Checks, got, want)
			}
		}
	}
}

// TestConcludeRuns checks the start and end of the runs of check runs and statuses, finished or not.
func TestConcludeRuns(t *testing.T) {
	in := Input{
		Scope:     ScopeSegment,
		Runs:      []WorkflowRun{wf(1, 100, "pull_request", "in_progress", "")},
		CheckRuns: []CheckRun{done(1, "build", 100, "success"), running(2, "test", 100)},
		Statuses: []Status{
			{ID: 1, Context: "deploy", State: "pending", URL: "https://d/1", Created: at(1)},
			{ID: 2, Context: "deploy", State: "success", URL: "https://d/2", Created: at(4)},
			{ID: 3, Context: "review", State: "pending", URL: "https://r/3", Created: at(3)},
			{ID: 4, Context: "review", State: "pending", URL: "https://r/4", Created: at(2)},
			{ID: 5, Context: "odd", State: "surprise", URL: "https://o/5", Created: at(5)},
		},
	}
	want := []external.Run{
		{Name: "build", URL: "https://ci/checks/1", Started: at(1), Ended: at(2)},
		{Name: "deploy", URL: "https://d/2", Started: at(1), Ended: at(4)},
		{Name: "odd", URL: "https://o/5", Started: at(5)},
		{Name: "review", URL: "https://r/3", Started: at(2)},
		{Name: "test", URL: "https://ci/checks/2", Started: at(2)},
	}
	got := mustConclude(t, in)
	if got.State != external.ConclusionPending || !reflect.DeepEqual(got.Runs, want) {
		t.Errorf("got %+v,\nwant pending with runs %+v", got, want)
	}
}

// TestConcludeEvidenceOnlyWhenFailed checks that evidence is given only for a failed conclusion, once per failed
// counted check.
func TestConcludeEvidenceOnlyWhenFailed(t *testing.T) {
	waiting := Input{
		Scope:     ScopeSegment,
		Runs:      []WorkflowRun{wf(1, 100, "pull_request", "completed", "failure"), wf(2, 200, "push", "in_progress", "")},
		CheckRuns: []CheckRun{done(1, "a", 100, "failure")},
	}
	if got := mustConclude(t, waiting); got.State != external.ConclusionPending || got.Evidence != nil || got.Runs == nil {
		t.Errorf("pending: got %+v, want runs and no evidence", got)
	}

	build := done(1, "build", 100, "failure")
	build.AnnotationsRead = true
	build.Annotations = []Annotation{
		{Path: ".github", Level: "failure", Message: "Process completed with exit code 1."},
		{Path: "x_test.go", Line: 7, Level: "failure", Message: "boom"},
	}
	in := Input{
		Scope:     ScopeSegment,
		Required:  Required{Checks: []RequiredCheck{{Context: "build", AppID: appActions}, {Context: "build"}}},
		Runs:      []WorkflowRun{wf(1, 100, "pull_request", "completed", "failure")},
		CheckRuns: []CheckRun{build, done(2, "lint", 100, "failure")},
	}
	got := mustConclude(t, in)
	want := []external.Evidence{{
		Check: "build", LogURL: "https://ci/checks/1", Retryable: true, Class: external.FailureCode,
		Locations: []external.Location{{Path: "x_test.go", Line: 7, Message: "boom"}},
	}}
	if got.State != external.ConclusionFailed || !reflect.DeepEqual(got.Evidence, want) || len(got.Runs) != 1 {
		t.Errorf("got %+v,\nwant failed, one run and evidence %+v", got, want)
	}
}

// TestConcludeDeterministicOrder checks that runs and evidence are sorted by name, then URL, and that the conclusion is
// the same with the workflow runs, check runs and statuses reversed, with several workflow runs in one suite, statuses
// created at the same time and a check run started when a status of the same required check was created.
func TestConcludeDeterministicOrder(t *testing.T) {
	counted := Input{
		Scope: ScopeSegment,
		Runs: []WorkflowRun{
			{ID: 1, SuiteID: 100, Path: "a.yml", Event: "push", Status: "completed", Conclusion: "failure"},
			{ID: 2, SuiteID: 200, Path: "b.yml", Event: "push", Status: "completed", Conclusion: "failure"},
			// Runs 3 and 4 share suite 300; run 4, of d.yml, owns check run 4, which check run 6 replaces.
			{ID: 3, SuiteID: 300, Path: "c.yml", Event: "pull_request", Status: "completed", Conclusion: "failure"},
			{ID: 4, SuiteID: 300, Path: "d.yml", Event: "pull_request", Status: "completed", Conclusion: "failure"},
			{ID: 5, SuiteID: 400, Path: "d.yml", Event: "pull_request", Status: "completed", Conclusion: "success"},
		},
		CheckRuns: []CheckRun{
			{ID: 1, Name: "zeta", SuiteID: 100, Status: "completed", Conclusion: "failure", URL: "https://ci/z"},
			{ID: 2, Name: "alpha", SuiteID: 100, Status: "completed", Conclusion: "failure", URL: "https://ci/a/2"},
			{ID: 3, Name: "alpha", SuiteID: 200, Status: "completed", Conclusion: "failure", URL: "https://ci/a/1"},
			{ID: 4, Name: "omega", SuiteID: 300, Status: "completed", Conclusion: "failure", URL: "https://ci/o/4"},
			{ID: 6, Name: "omega", SuiteID: 400, Status: "completed", Conclusion: "success", URL: "https://ci/o/6"},
		},
		Statuses: []Status{
			{ID: 1, Context: "mid", State: "success", URL: "https://s/m/1", Created: at(1)},
			{ID: 2, Context: "mid", State: "failure", URL: "https://s/m/2", Created: at(1)},
		},
	}
	required := Input{
		Scope:    ScopeSegment,
		Required: Required{Checks: []RequiredCheck{{Context: "gate"}}},
		CheckRuns: []CheckRun{{
			ID: 7, Name: "gate", Status: "completed", Conclusion: "success", URL: "https://ci/g",
			Started: at(9), Completed: at(10),
		}},
		Statuses: []Status{{ID: 8, Context: "gate", State: "failure", URL: "https://s/g", Created: at(9)}},
	}
	cases := []struct {
		name    string
		in      Input
		state   external.ConclusionState
		runURLs []string
		evURLs  []string
	}{
		{
			"counted", counted, external.ConclusionFailed,
			[]string{"https://ci/a/1", "https://ci/a/2", "https://s/m/2", "https://ci/o/6", "https://ci/z"},
			[]string{"https://ci/a/1", "https://ci/a/2", "https://s/m/2", "https://ci/z"},
		},
		{"required", required, external.ConclusionPassed, []string{"https://ci/g"}, nil},
	}
	for _, tc := range cases {
		got := mustConclude(t, tc.in)
		var runURLs, evURLs []string
		for _, r := range got.Runs {
			runURLs = append(runURLs, r.URL)
		}
		for _, e := range got.Evidence {
			evURLs = append(evURLs, e.LogURL)
		}
		if got.State != tc.state || !slices.Equal(runURLs, tc.runURLs) || !slices.Equal(evURLs, tc.evURLs) {
			t.Errorf("%s: state %s, runs %v, evidence %v; want %s, runs %v, evidence %v",
				tc.name, got.State, runURLs, evURLs, tc.state, tc.runURLs, tc.evURLs)
		}

		rev := tc.in
		rev.Runs, rev.CheckRuns, rev.Statuses = slices.Clone(tc.in.Runs), slices.Clone(tc.in.CheckRuns), slices.Clone(tc.in.Statuses)
		slices.Reverse(rev.Runs)
		slices.Reverse(rev.CheckRuns)
		slices.Reverse(rev.Statuses)
		if again := mustConclude(t, rev); !reflect.DeepEqual(again, got) {
			t.Errorf("%s, reversed input: got %+v, want %+v", tc.name, again, got)
		}
	}
}

// TestConcludeOrderTies checks that runs with the same name and URL are ordered by start, and evidence with the same
// name and log link by class, whatever the input order.
func TestConcludeOrderTies(t *testing.T) {
	failed := done(1, "dup", 0, "failure")
	failed.AppID, failed.URL = 5, "https://ci/dup"
	cancelled := done(2, "dup", 0, "cancelled")
	cancelled.AppID, cancelled.URL = 6, "https://ci/dup"
	wantRuns := []external.Run{
		{Name: "dup", URL: "https://ci/dup", Started: at(1), Ended: at(2)},
		{Name: "dup", URL: "https://ci/dup", Started: at(2), Ended: at(3)},
	}
	wantClasses := []external.FailureClass{external.FailureCancelled, external.FailureCode}
	for _, checkRuns := range [][]CheckRun{{failed, cancelled}, {cancelled, failed}} {
		got := mustConclude(t, Input{Scope: ScopeSegment, CheckRuns: checkRuns})
		var classes []external.FailureClass
		for _, e := range got.Evidence {
			classes = append(classes, e.Class)
		}
		if !reflect.DeepEqual(got.Runs, wantRuns) || !slices.Equal(classes, wantClasses) {
			t.Errorf("check runs %d, %d: runs %+v, classes %v; want runs %+v, classes %v",
				checkRuns[0].ID, checkRuns[1].ID, got.Runs, classes, wantRuns, wantClasses)
		}
	}
}

// TestConcludeInvalidScope checks that an unknown scope is an invalid argument, reported before unreadable rules.
func TestConcludeInvalidScope(t *testing.T) {
	for _, s := range []Scope{"", "merge"} {
		in := Input{Scope: s, Required: Required{Unreadable: true}, CheckRuns: []CheckRun{done(1, "a", 0, "failure")}}
		_, err := Conclude(in)
		if !errors.Is(err, external.ErrInvalid) || errors.Is(err, external.ErrRejected) {
			t.Errorf("scope %q: err = %v, want ErrInvalid", s, err)
		}
		in.Required = Required{}
		if ids := AnnotationsWanted(in); ids != nil {
			t.Errorf("scope %q: AnnotationsWanted = %v, want nil", s, ids)
		}
	}
}

// TestConcludeUnknownValuesPending checks that a status or conclusion without a listed meaning keeps the conclusion in
// progress.
func TestConcludeUnknownValuesPending(t *testing.T) {
	odd := done(1, "a", 0, "surprise")
	waiting := running(1, "a", 0)
	waiting.Status = "waiting_for_something"
	oddStatus := Status{ID: 1, Context: "a", State: "surprise"}
	for _, req := range []Required{{}, {Checks: []RequiredCheck{{Context: "a"}}}} {
		for name, in := range map[string]Input{
			"conclusion": {CheckRuns: []CheckRun{odd}},
			"status":     {CheckRuns: []CheckRun{waiting}},
			"state":      {Statuses: []Status{oddStatus}},
		} {
			in.Scope, in.Required = ScopeSegment, req
			if got := mustConclude(t, in); got.State != external.ConclusionPending {
				t.Errorf("%s, required %v: state = %s, want pending", name, req.Checks, got.State)
			}
		}
	}
}

// TestAnnotationsWanted checks which check runs' annotations are asked for, only once the conclusion would be failed,
// and that reading them gives the evidence its class and locations.
func TestAnnotationsWanted(t *testing.T) {
	in := Input{
		Scope: ScopeSegment,
		Runs:  []WorkflowRun{wf(1, 100, "pull_request", "completed", "failure"), wf(2, 200, "push", "in_progress", "")},
		CheckRuns: []CheckRun{
			done(6, "unit", 100, "failure"), done(3, "lint", 100, "cancelled"), done(4, "slow", 100, "timed_out"),
			done(2, "ok", 100, "success"), done(7, "flaky", 100, "failure"), done(8, "flaky", 100, "success"),
			done(1, "ext", 0, "failure"),
		},
		Statuses: []Status{{ID: 9, Context: "s", State: "failure"}},
	}
	if ids := AnnotationsWanted(in); ids != nil {
		t.Errorf("before the runs end: %v, want nil", ids)
	}
	in.Runs[1].Status = "completed"
	ids := AnnotationsWanted(in)
	if !slices.Equal(ids, []int64{1, 3, 6}) {
		t.Fatalf("after: %v, want [1 3 6]", ids)
	}

	for i := range in.CheckRuns {
		r := &in.CheckRuns[i]
		r.AnnotationsRead = slices.Contains(ids, r.ID)
		switch r.Name {
		case "unit":
			r.Annotations = []Annotation{{Path: "a.go", Line: 3, Level: "failure", Message: "bad"}}
		case "lint":
			r.Annotations = []Annotation{{Level: "failure", Message: "The job has exceeded the maximum execution time of 5m0s"}}
		}
	}
	got := mustConclude(t, in)
	classes := map[string]external.FailureClass{}
	for _, e := range got.Evidence {
		classes[e.Check] = e.Class
		if e.Check == "unit" && (len(e.Locations) != 1 || e.LocationsUnreadable) {
			t.Errorf("unit evidence %+v, want one location", e)
		}
	}
	if classes["lint"] != external.FailureTimedOut || classes["slow"] != external.FailureTimedOut {
		t.Errorf("classes = %v, want lint and slow timed out", classes)
	}

	in.Required = Required{Checks: []RequiredCheck{{Context: "unit"}}}
	if ids := AnnotationsWanted(in); !slices.Equal(ids, []int64{6}) {
		t.Errorf("required unit: %v, want [6]", ids)
	}
	in.CheckRuns[0].Conclusion = "success"
	if ids := AnnotationsWanted(in); ids != nil {
		t.Errorf("passed: %v, want nil", ids)
	}
}
