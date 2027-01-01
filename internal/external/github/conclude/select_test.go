package conclude

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

var t0 = time.Date(2027, 1, 1, 10, 0, 0, 0, time.UTC)

func at(min int) time.Time { return t0.Add(time.Duration(min) * time.Minute) }

func runNames(cs []check) map[string]int64 {
	m := map[string]int64{}
	for _, c := range cs {
		if c.run != nil {
			m[c.run.Name] = c.run.ID
		} else {
			m["status:"+c.status.Context] = c.status.ID
		}
	}
	return m
}

func TestSelectRequired(t *testing.T) {
	in := Input{
		Scope: ScopeSegment,
		Required: Required{Checks: []RequiredCheck{
			{Context: "build", AppID: 15368},
			{Context: "lint"},
			{Context: "deploy", AppID: 7},
			{Context: "missing"},
			{Context: "mixed"},
		}},
		CheckRuns: []CheckRun{
			{ID: 1, Name: "build", AppID: 15368, Started: at(1)},
			{ID: 2, Name: "build", AppID: 99, Started: at(2)},
			{ID: 3, Name: "lint", AppID: 5, Started: at(1)},
			{ID: 4, Name: "mixed", AppID: 5, Started: at(5)},
			{ID: 5, Name: "other", AppID: 5},
		},
		Statuses: []Status{
			{ID: 10, Context: "lint", State: "success", Created: at(3)},
			{ID: 11, Context: "deploy", State: "success", Created: at(3)},
			{ID: 12, Context: "mixed", State: "success", Created: at(4)},
		},
	}
	picked, found := selectRequired(in)
	wantFound := []bool{true, true, false, false, true}
	for i, w := range wantFound {
		if found[i] != w {
			t.Fatalf("required %d: found = %v, want %v", i, found[i], w)
		}
	}
	if picked[0].run == nil || picked[0].run.ID != 1 {
		t.Errorf("build: picked %+v, want check run 1 (name and app)", picked[0])
	}
	if picked[1].status == nil || picked[1].status.ID != 10 {
		t.Errorf("lint: picked %+v, want status 10 (any source, status is newer)", picked[1])
	}
	if picked[4].run == nil || picked[4].run.ID != 4 {
		t.Errorf("mixed: picked %+v, want check run 4 (started after the status)", picked[4])
	}
}

func TestSelectRequiredUnstartedRunIsNewest(t *testing.T) {
	in := Input{
		Required:  Required{Checks: []RequiredCheck{{Context: "c"}}},
		CheckRuns: []CheckRun{{ID: 1, Name: "c"}},
		Statuses:  []Status{{ID: 2, Context: "c", State: "success", Created: at(9)}},
	}
	picked, _ := selectRequired(in)
	if picked[0].run == nil {
		t.Fatalf("picked %+v, want the unstarted check run", picked[0])
	}
}

func permutations(n int) [][]int {
	if n == 0 {
		return [][]int{{}}
	}
	var out [][]int
	for _, p := range permutations(n - 1) {
		for i := 0; i <= len(p); i++ {
			out = append(out, slices.Insert(slices.Clone(p), i, n-1))
		}
	}
	return out
}

func label(c check) string {
	if c.run != nil {
		return fmt.Sprintf("check run %d", c.run.ID)
	}
	return fmt.Sprintf("status %d", c.status.ID)
}

// TestNewestOrderIndependent checks that the deciding candidate is the same in every order of the candidates.
func TestNewestOrderIndependent(t *testing.T) {
	cases := []struct {
		name  string
		cands []check
		want  string
	}{
		{
			"check run started when the status was created",
			[]check{{run: &CheckRun{ID: 1, Started: at(5)}}, {status: &Status{ID: 2, Created: at(5)}}},
			"check run 1",
		},
		{
			"status created after the check run with the highest id started",
			[]check{
				{run: &CheckRun{ID: 5, Started: at(1)}},
				{run: &CheckRun{ID: 3, Started: at(4)}},
				{status: &Status{ID: 1, Created: at(2)}},
			},
			"status 1",
		},
		{
			"unstarted check run",
			[]check{{run: &CheckRun{ID: 1}}, {status: &Status{ID: 2, Created: at(5)}}, {status: &Status{ID: 3, Created: at(5)}}},
			"check run 1",
		},
	}
	for _, tc := range cases {
		for _, p := range permutations(len(tc.cands)) {
			cands := make([]check, len(p))
			for i, j := range p {
				cands[i] = tc.cands[j]
			}
			if got, ok := newest(cands); !ok || label(got) != tc.want {
				t.Errorf("%s, order %v: newest = %s, want %s", tc.name, p, label(got), tc.want)
			}
		}
	}
}

func TestSelectNewestPerKey(t *testing.T) {
	in := Input{
		Scope: ScopeSegment,
		Runs: []WorkflowRun{
			{ID: 1, SuiteID: 100, Path: ".github/workflows/a.yml", Event: "pull_request", Status: "completed", Conclusion: "failure"},
			{ID: 2, SuiteID: 200, Path: ".github/workflows/a.yml", Event: "pull_request", Status: "completed", Conclusion: "success"},
			{ID: 3, SuiteID: 300, Path: ".github/workflows/b.yml", Event: "pull_request", Status: "completed", Conclusion: "success"},
		},
		CheckRuns: []CheckRun{
			// attempt 1 and re-run attempt 2 of the same run
			{ID: 11, Name: "test", SuiteID: 100, Conclusion: "failure"},
			{ID: 12, Name: "test", SuiteID: 100, Conclusion: "success"},
			// reopened check request: a new run of the same workflow
			{ID: 21, Name: "unit", SuiteID: 100, Conclusion: "success"},
			{ID: 22, Name: "unit", SuiteID: 200, Conclusion: "failure"},
			// same job name in another workflow
			{ID: 31, Name: "test", SuiteID: 300, Conclusion: "success"},
			// not from a workflow run
			{ID: 41, Name: "ext", AppID: 7},
			{ID: 42, Name: "ext", AppID: 7},
			{ID: 43, Name: "ext", AppID: 8},
		},
	}
	got := selectCounted(in)
	ids := map[int64]bool{}
	for _, c := range got.checks {
		ids[c.run.ID] = true
	}
	for _, id := range []int64{12, 22, 31, 42, 43} {
		if !ids[id] {
			t.Errorf("check run %d not selected; got %v", id, ids)
		}
	}
	if len(got.checks) != 5 {
		t.Errorf("selected %d checks, want 5: %v", len(got.checks), ids)
	}
}

// TestSelectNewestRunPerSuite checks that a check run belongs to the workflow run with the highest id in its suite,
// whatever the input order.
func TestSelectNewestRunPerSuite(t *testing.T) {
	older := WorkflowRun{ID: 1, SuiteID: 100, Path: "a.yml", Event: "push", Status: "completed", Conclusion: "success"}
	newer := WorkflowRun{ID: 2, SuiteID: 100, Path: "b.yml", Event: "pull_request", Status: "completed", Conclusion: "success"}
	for _, runs := range [][]WorkflowRun{{older, newer}, {newer, older}} {
		if got := workflowsBySuite(runs)[100]; got == nil || got.ID != 2 {
			t.Errorf("runs %d, %d: workflow run of suite 100 = %+v, want run 2", runs[0].ID, runs[1].ID, got)
		}
		in := Input{
			Scope:     ScopeTargetBranch,
			Runs:      runs,
			CheckRuns: []CheckRun{{ID: 1, Name: "a", SuiteID: 100, Status: "completed", Conclusion: "success"}},
		}
		if got := selectCounted(in); len(got.checks) != 0 {
			t.Errorf("runs %d, %d: selected %v, want none (the check run belongs to the pull_request run)",
				runs[0].ID, runs[1].ID, runNames(got.checks))
		}
	}
}

func TestSelectPushOnlyOnTargetBranch(t *testing.T) {
	in := Input{
		Scope: ScopeTargetBranch,
		Runs: []WorkflowRun{
			{ID: 1, SuiteID: 100, Event: "push", Status: "completed", Conclusion: "success"},
			{ID: 2, SuiteID: 200, Event: "pull_request", Status: "in_progress"},
			{ID: 3, SuiteID: 300, Event: "schedule", Status: "completed", Conclusion: "failure"},
		},
		CheckRuns: []CheckRun{
			{ID: 1, Name: "a", SuiteID: 100},
			{ID: 2, Name: "b", SuiteID: 200},
			{ID: 3, Name: "c", AppID: 5},
		},
		Statuses: []Status{{ID: 4, Context: "ci", State: "success"}},
	}
	got := selectCounted(in)
	if len(got.runs) != 1 || got.runs[0].ID != 1 {
		t.Errorf("counted runs = %+v, want only the push run", got.runs)
	}
	if n := runNames(got.checks); len(n) != 2 || n["a"] != 1 || n["status:ci"] != 4 {
		t.Errorf("selected = %v, want a and status ci", n)
	}
	if len(got.startupFailures) != 0 {
		t.Errorf("startup failures = %+v, want none (schedule run not counted)", got.startupFailures)
	}
}

func TestSelectCountsAllOnSegment(t *testing.T) {
	in := Input{
		Scope: ScopeSegment,
		Runs: []WorkflowRun{
			{ID: 1, SuiteID: 100, Path: "p", Event: "push"},
			{ID: 2, SuiteID: 200, Path: "q", Event: "pull_request"},
			{ID: 3, SuiteID: 300, Path: "r", Event: "workflow_dispatch"},
			{ID: 4, SuiteID: 400, Path: "s", Event: "schedule"},
		},
		CheckRuns: []CheckRun{
			{ID: 1, Name: "a", SuiteID: 100},
			{ID: 2, Name: "a", SuiteID: 200},
			{ID: 3, Name: "a", SuiteID: 300},
			{ID: 4, Name: "a", SuiteID: 400},
			{ID: 5, Name: "x", AppID: 3},
		},
	}
	got := selectCounted(in)
	if len(got.runs) != 4 {
		t.Errorf("counted runs = %d, want 4", len(got.runs))
	}
	if len(got.checks) != 5 {
		t.Errorf("selected checks = %d, want 5 (four workflows and one other app)", len(got.checks))
	}
}

func TestSelectLatestStatusPerContext(t *testing.T) {
	in := Input{
		Scope: ScopeSegment,
		Statuses: []Status{
			{ID: 1, Context: "ci", State: "failure", Created: at(1)},
			{ID: 2, Context: "ci", State: "success", Created: at(3)},
			{ID: 3, Context: "ci", State: "pending", Created: at(2)},
			{ID: 5, Context: "same", State: "pending", Created: at(1)},
			{ID: 4, Context: "same", State: "success", Created: at(1)},
			{ID: 6, Context: "same", State: "failure", Created: at(1)},
		},
	}
	n := runNames(selectCounted(in).checks)
	if n["status:ci"] != 2 || n["status:same"] != 6 {
		t.Errorf("selected = %v, want ci 2 and same 6", n)
	}
}

func TestSelectStartupFailure(t *testing.T) {
	in := Input{
		Scope: ScopeSegment,
		Runs: []WorkflowRun{
			{ID: 1, SuiteID: 100, Path: "a", Status: "completed", Conclusion: "failure"},
			{ID: 2, SuiteID: 200, Path: "b", Status: "completed", Conclusion: "failure"},
			{ID: 3, SuiteID: 300, Path: "c", Status: "completed", Conclusion: "skipped"},
			{ID: 4, SuiteID: 400, Path: "d", Status: "completed", Conclusion: "startup_failure"},
			{ID: 5, SuiteID: 500, Path: "e", Status: "in_progress"},
		},
		CheckRuns: []CheckRun{{ID: 1, Name: "a", SuiteID: 200, Conclusion: "failure"}},
	}
	got := selectCounted(in)
	var ids []int64
	for _, r := range got.startupFailures {
		ids = append(ids, r.ID)
	}
	if len(ids) != 2 || ids[0] != 1 || ids[1] != 4 {
		t.Errorf("startup failures = %v, want [1 4]", ids)
	}
	if got.empty() {
		t.Error("empty() = true with startup failures")
	}
	if !(counted{}).empty() {
		t.Error("empty() = false with nothing counted")
	}
}

func TestCheckFinished(t *testing.T) {
	cases := []struct {
		name string
		c    check
		want bool
	}{
		{"completed success", check{run: &CheckRun{Status: "completed", Conclusion: "success"}}, true},
		{"completed unknown", check{run: &CheckRun{Status: "completed", Conclusion: "new_value"}}, false},
		{"completed empty", check{run: &CheckRun{Status: "completed"}}, false},
		{"in progress", check{run: &CheckRun{Status: "in_progress"}}, false},
		{"status pending", check{status: &Status{State: "pending"}}, false},
		{"status error", check{status: &Status{State: "error"}}, true},
	}
	for _, tc := range cases {
		if got := tc.c.finished(); got != tc.want {
			t.Errorf("%s: finished = %v, want %v", tc.name, got, tc.want)
		}
	}
}
