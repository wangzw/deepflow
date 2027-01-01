package github

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/github/conclude"
	"github.com/wangzw/deepflow/internal/external/github/reads"
)

// TestJudgeMapsCheckData checks every field of the mapping onto conclude's
// input, the details link of a check run without a page, and that
// annotations not read give unreadable locations.
func TestJudgeMapsCheckData(t *testing.T) {
	t0, t1, t2 := testNow, testNow.Add(time.Minute), testNow.Add(2*time.Minute)
	const (
		page7, page9 = "https://github.com/o/r/runs/7", "https://github.com/o/r/runs/9"
		details8     = "https://ci.example/8"
		lintURL      = "https://ci.example/lint"
		runURL       = "https://github.com/o/r/actions/runs/5"
	)
	data := reads.CheckData{
		Scope: reads.ScopeSegment,
		Head:  testHead,
		Required: []reads.RequiredCheck{
			{Context: "build", AppID: 15368}, {Context: "external"}, {Context: "lint"}, {Context: "unread"},
		},
		CheckRuns: []reads.CheckRun{
			{
				ID: 7, Name: "build", AppID: 15368, SuiteID: 3, Status: "completed", Conclusion: "failure",
				Started: t0, Completed: t1, HTMLURL: page7, DetailsURL: "https://ci.example/7", AnnotationsCount: 1,
				Annotations: []reads.Annotation{{
					Path: "main.go", StartLine: 12, EndLine: 14, Level: "failure", Title: "vet", Message: "undefined: x",
				}},
			},
			{ID: 8, Name: "external", AppID: 99, Status: "in_progress", Started: t1, DetailsURL: details8},
			{
				ID: 9, Name: "unread", AppID: 99, Status: "completed", Conclusion: "failure",
				Started: t0, Completed: t2, HTMLURL: page9, AnnotationsCount: 1,
				Annotations:           []reads.Annotation{{Path: "a.go", StartLine: 3, Level: "failure", Message: "m"}},
				AnnotationsUnreadable: true,
			},
		},
		Runs: []reads.WorkflowRun{{
			ID: 5, Name: "ci", Path: ".github/workflows/ci.yml", Event: "push", HeadBranch: "main",
			Status: "completed", Conclusion: "failure", SuiteID: 3, Attempt: 2, HTMLURL: runURL, Started: t0, Updated: t2,
		}},
		Statuses: []reads.CommitStatus{{Context: "lint", State: "success", TargetURL: lintURL, Created: t1, Updated: t2}},
	}
	wantInput := conclude.Input{
		Scope: conclude.ScopeSegment,
		Required: conclude.Required{Checks: []conclude.RequiredCheck{
			{Context: "build", AppID: 15368}, {Context: "external"}, {Context: "lint"}, {Context: "unread"},
		}},
		CheckRuns: []conclude.CheckRun{
			{
				ID: 7, Name: "build", AppID: 15368, SuiteID: 3, Status: "completed", Conclusion: "failure",
				Started: t0, Completed: t1, URL: page7, AnnotationsRead: true,
				Annotations: []conclude.Annotation{{Path: "main.go", Line: 12, Level: "failure", Message: "undefined: x"}},
			},
			{ID: 8, Name: "external", AppID: 99, Status: "in_progress", Started: t1, URL: details8, AnnotationsRead: true},
			{
				ID: 9, Name: "unread", AppID: 99, Status: "completed", Conclusion: "failure",
				Started: t0, Completed: t2, URL: page9,
				Annotations: []conclude.Annotation{{Path: "a.go", Line: 3, Level: "failure", Message: "m"}},
			},
		},
		Statuses: []conclude.Status{{Context: "lint", State: "success", URL: lintURL, Created: t1}},
		Runs: []conclude.WorkflowRun{{
			ID: 5, SuiteID: 3, Name: "ci", Path: ".github/workflows/ci.yml", Event: "push",
			Status: "completed", Conclusion: "failure", URL: runURL, Started: t0, Updated: t2,
		}},
	}
	in, err := input(data)
	if err != nil || !reflect.DeepEqual(in, wantInput) {
		t.Errorf("input =\n%+v, %v\nwant\n%+v", in, err, wantInput)
	}

	want := external.Conclusion{
		State: external.ConclusionFailed,
		Runs: []external.Run{
			{Name: "build", URL: page7, Started: t0, Ended: t1},
			{Name: "external", URL: details8, Started: t1},
			{Name: "lint", URL: lintURL, Started: t1, Ended: t1},
			{Name: "unread", URL: page9, Started: t0, Ended: t2},
		},
		Evidence: []external.Evidence{
			{
				Check: "build", LogURL: page7, Retryable: true, Class: external.FailureCode,
				Locations: []external.Location{{Path: "main.go", Line: 12, Message: "undefined: x"}},
			},
			{Check: "unread", LogURL: page9, Class: external.FailureCode, LocationsUnreadable: true},
		},
	}
	got, err := judge(data)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("judge =\n%+v, %v\nwant\n%+v", got, err, want)
	}
}

// TestJudgeScopes checks that a segment counts every check, a target branch
// only those of push runs, and that another scope is invalid.
func TestJudgeScopes(t *testing.T) {
	data := reads.CheckData{
		Head: testHead,
		CheckRuns: []reads.CheckRun{
			{ID: 1, Name: "test", SuiteID: 10, Status: "completed", Conclusion: "success", HTMLURL: "https://github.com/o/r/runs/1"},
			{ID: 2, Name: "nightly", SuiteID: 20, Status: "completed", Conclusion: "failure", HTMLURL: "https://github.com/o/r/runs/2"},
		},
		Runs: []reads.WorkflowRun{
			{ID: 100, Name: "ci", Path: ".github/workflows/ci.yml", Event: "push", Status: "completed", Conclusion: "success", SuiteID: 10},
			{ID: 200, Name: "nightly", Path: ".github/workflows/nightly.yml", Event: "schedule", Status: "completed", Conclusion: "failure", SuiteID: 20},
		},
	}
	for _, tt := range []struct {
		scope reads.CheckScope
		state external.ConclusionState
		runs  int
	}{
		{reads.ScopeSegment, external.ConclusionFailed, 2},
		{reads.ScopeBranch, external.ConclusionPassed, 1},
	} {
		d := data
		d.Scope = tt.scope
		c, err := judge(d)
		if err != nil || c.State != tt.state || len(c.Runs) != tt.runs {
			t.Errorf("scope %s: judge = %s with %d runs, %v; want %s with %d runs", tt.scope, c.State, len(c.Runs), err, tt.state, tt.runs)
		}
	}
	for _, s := range []reads.CheckScope{"", reads.CheckScope(conclude.ScopeTargetBranch), "tag"} {
		d := data
		d.Scope = s
		if _, err := judge(d); !errors.Is(err, external.ErrInvalid) {
			t.Errorf("scope %q: judge error = %v, want ErrInvalid", s, err)
		}
	}
}
