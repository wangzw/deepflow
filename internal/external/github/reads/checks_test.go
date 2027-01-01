package reads

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const (
	commitAPI   = repoAPI + "/commits/" + headSHA
	checkRunsEP = commitAPI + "/check-runs"
	runsEP      = repoAPI + "/actions/runs"
	statusEP    = commitAPI + "/status"
	pullEP      = repoAPI + "/pulls/1"

	getCheckRuns = "GET " + checkRunsEP + "?filter=latest&page=1&per_page=100"
	getRuns      = "GET " + runsEP + "?head_sha=" + headSHA + "&page=1&per_page=100"
	getStatus    = "GET " + statusEP + "?page=1&per_page=100"
	getPull      = "GET " + pullEP
)

var (
	checkRunsQuery = func(page string) map[string][]string {
		return values("filter", "latest", "per_page", "100", "page", page)
	}
	runsQuery = func(page string) map[string][]string {
		return values("head_sha", headSHA, "per_page", "100", "page", page)
	}

	stubConclusion = external.Conclusion{State: external.ConclusionFailed}
)

// stubJudge records the check data it is given and returns a fixed result.
type stubJudge struct {
	calls []CheckData
	c     external.Conclusion
	err   error
}

func (j *stubJudge) judge(d CheckData) (external.Conclusion, error) {
	j.calls = append(j.calls, d)
	return j.c, j.err
}

// scriptRequired scripts a branch main protected by a ruleset alone that
// requires probe-required from app 15368.
func scriptRequired(f *fakeTransport) {
	f.replyJSON(branchAPI, nil, map[string]any{"protected": true, "protection": map[string]any{"enabled": false}})
	f.replyJSON(rulesAPI, firstPage, []any{map[string]any{
		"type": "required_status_checks",
		"parameters": map[string]any{"required_status_checks": []any{
			map[string]any{"context": "probe-required", "integration_id": 15368},
		}},
	}})
}

// scriptSamples scripts the three check data reads of headSHA from the
// samples.
func scriptSamples(f *fakeTransport) {
	f.replyFile(checkRunsEP, checkRunsQuery("1"), "q2-f6b-admin-checks")
	f.replyFile(runsEP, runsQuery("1"), "q5-broken-runs")
	f.replyFile(statusEP, statusQuery("1"), "q5-commit-status")
}

func TestBranchConclusion(t *testing.T) {
	f := newFake(t)
	scriptRequired(f)
	scriptSamples(f)
	f.replyJSON(repoAPI+"/check-runs/164393008592/annotations", nil, nil)
	j := &stubJudge{c: stubConclusion}
	got, err := New(f, j.judge).BranchConclusion(t.Context(), probeRepo, "main", headSHA)
	if err != nil {
		t.Fatalf("BranchConclusion: %v", err)
	}
	if !reflect.DeepEqual(got, stubConclusion) {
		t.Errorf("conclusion = %+v; want the judge's %+v", got, stubConclusion)
	}
	if len(j.calls) != 1 {
		t.Fatalf("judge called %d times; want 1", len(j.calls))
	}
	d := j.calls[0]
	if d.Scope != ScopeBranch || d.Head != headSHA || !d.Scope.Valid() {
		t.Errorf("scope %q head %q", d.Scope, d.Head)
	}
	if want := []RequiredCheck{probeRequired}; !reflect.DeepEqual(d.Required, want) {
		t.Errorf("Required = %+v; want %+v", d.Required, want)
	}
	if len(d.CheckRuns) != 1 || len(d.Runs) != 2 || len(d.Statuses) != 1 {
		t.Errorf("data holds %d check runs, %d workflow runs, %d statuses; want 1, 2, 1",
			len(d.CheckRuns), len(d.Runs), len(d.Statuses))
	}
	wantRequests(t, f, getBranch, getRules, getCheckRuns, getRuns, getStatus)
}

func TestBranchConclusionRejectsInvalidArguments(t *testing.T) {
	f := newFake(t)
	j := &stubJudge{}
	r := New(f, j.judge)
	for name, call := range map[string]func() error{
		"repo":   func() error { _, err := r.BranchConclusion(t.Context(), forgeRepo("x"), "main", headSHA); return err },
		"branch": func() error { _, err := r.BranchConclusion(t.Context(), probeRepo, "a//b", headSHA); return err },
		"head":   func() error { _, err := r.BranchConclusion(t.Context(), probeRepo, "main", "abc"); return err },
		"ref": func() error {
			_, err := r.SegmentConclusion(t.Context(), probeRepo, external.CheckRequestRef{Ref: "01"}, headSHA, "main")
			return err
		},
	} {
		if err := call(); !errors.Is(err, external.ErrInvalid) {
			t.Errorf("%s: err = %v; want ErrInvalid", name, err)
		}
	}
	wantRequests(t, f)
	if len(j.calls) != 0 {
		t.Error("judge called")
	}
}

func TestSegmentConclusion(t *testing.T) {
	t.Run("open", func(t *testing.T) {
		f := newFake(t)
		f.replyJSON(branchAPI, nil, map[string]any{"protected": false})
		f.replyFile(checkRunsEP, checkRunsQuery("1"), "q2-f6b-admin-checks")
		f.replyFile(runsEP, runsQuery("1"), "q5-broken-runs")
		f.replyFile(statusEP, statusQuery("1"), "q5-commit-status")
		f.replyJSON(pullEP, nil, map[string]any{"state": "open"})
		j := &stubJudge{c: stubConclusion}
		got, err := New(f, j.judge).SegmentConclusion(t.Context(), probeRepo, external.CheckRequestRef{Ref: "1"}, headSHA, "main")
		if err != nil {
			t.Fatalf("SegmentConclusion: %v", err)
		}
		if !got.RequestOpen || !reflect.DeepEqual(got.Conclusion, stubConclusion) {
			t.Errorf("result = %+v", got)
		}
		if len(j.calls) != 1 || j.calls[0].Scope != ScopeSegment || j.calls[0].Head != headSHA || len(j.calls[0].Required) != 0 {
			t.Errorf("judge calls = %+v", j.calls)
		}
		wantRequests(t, f, getBranch, getCheckRuns, getRuns, getStatus, getPull)
	})
	t.Run("required checks of the target", func(t *testing.T) {
		f := newFake(t)
		scriptRequired(f)
		scriptSamples(f)
		f.replyJSON(repoAPI+"/check-runs/164393008592/annotations", nil, nil)
		f.replyJSON(pullEP, nil, map[string]any{"state": "open"})
		j := &stubJudge{}
		if _, err := New(f, j.judge).SegmentConclusion(t.Context(), probeRepo, external.CheckRequestRef{Ref: "1"}, headSHA, "main"); err != nil {
			t.Fatalf("SegmentConclusion: %v", err)
		}
		if want := []RequiredCheck{probeRequired}; !reflect.DeepEqual(j.calls[0].Required, want) {
			t.Errorf("Required = %+v; want %+v", j.calls[0].Required, want)
		}
	})
	t.Run("merged pull request sample", func(t *testing.T) {
		f := newFake(t)
		f.replyJSON(branchAPI, nil, map[string]any{"protected": false})
		scriptSamples(f)
		f.replyFile(pullEP, nil, "q2-setup-pr1")
		j := &stubJudge{}
		got, err := New(f, j.judge).SegmentConclusion(t.Context(), probeRepo, external.CheckRequestRef{Ref: "1"}, headSHA, "main")
		if err != nil {
			t.Fatalf("SegmentConclusion: %v", err)
		}
		if got.RequestOpen {
			t.Error("closed and merged pull request reads as open")
		}
	})
}

func TestCheckDataPaging(t *testing.T) {
	f := newFake(t)
	f.replyJSON(branchAPI, nil, map[string]any{"protected": false})
	page := func(n int) map[string]any {
		var runs []any
		for i := range 100 {
			runs = append(runs, map[string]any{"id": n*1000 + i, "name": "c", "status": "queued"})
		}
		return map[string]any{"check_runs": runs}
	}
	f.replyJSON(checkRunsEP, checkRunsQuery("1"), page(1))
	f.replyJSON(checkRunsEP, checkRunsQuery("2"), map[string]any{"check_runs": []any{map[string]any{"id": 5, "name": "last", "status": "queued"}}})
	wf := func(id int) any { return map[string]any{"id": id, "name": "w", "event": "push", "run_attempt": 1} }
	var first []any
	for i := range 100 {
		first = append(first, wf(i+1))
	}
	f.replyJSON(runsEP, runsQuery("1"), map[string]any{"workflow_runs": first})
	f.replyJSON(runsEP, runsQuery("2"), map[string]any{"workflow_runs": []any{wf(1000)}})
	f.replyJSON(statusEP, statusQuery("1"), map[string]any{"total_count": 0, "statuses": []any{}})
	j := &stubJudge{}
	if _, err := New(f, j.judge).BranchConclusion(t.Context(), probeRepo, "main", headSHA); err != nil {
		t.Fatalf("BranchConclusion: %v", err)
	}
	d := j.calls[0]
	if len(d.CheckRuns) != 101 || len(d.Runs) != 101 {
		t.Errorf("read %d check runs and %d workflow runs; want 101 and 101", len(d.CheckRuns), len(d.Runs))
	}
	if d.CheckRuns[100].Name != "last" || d.Runs[100].ID != 1000 {
		t.Errorf("last entries = %+v, %+v", d.CheckRuns[100], d.Runs[100])
	}
	wantRequests(t, f, getBranch,
		getCheckRuns, "GET "+checkRunsEP+"?filter=latest&page=2&per_page=100",
		getRuns, "GET "+runsEP+"?head_sha="+headSHA+"&page=2&per_page=100",
		getStatus)
}

func TestCheckDataStatusIncomplete(t *testing.T) {
	f := newFake(t)
	f.replyJSON(branchAPI, nil, map[string]any{"protected": false})
	f.replyJSON(checkRunsEP, checkRunsQuery("1"), map[string]any{"check_runs": []any{}})
	f.replyJSON(runsEP, runsQuery("1"), map[string]any{"workflow_runs": []any{}})
	f.replyJSON(statusEP, statusQuery("1"), map[string]any{"total_count": 2, "statuses": []any{map[string]any{"context": "a", "state": "success"}}})
	f.replyJSON(statusEP, statusQuery("2"), map[string]any{"total_count": 2, "statuses": []any{}})
	j := &stubJudge{}
	if _, err := New(f, j.judge).BranchConclusion(t.Context(), probeRepo, "main", headSHA); err == nil {
		t.Error("status pages holding fewer statuses than the total_count were accepted")
	}
	if len(j.calls) != 0 {
		t.Error("judge called")
	}
}

func statusQuery(page string) url.Values { return values("per_page", "100", "page", page) }

func statusEntries(from, to int) []any {
	var s []any
	for i := from; i < to; i++ {
		s = append(s, map[string]any{"context": fmt.Sprint("ctx-", i), "state": "success"})
	}
	return s
}

func scriptEmptyChecks(f *fakeTransport) {
	f.replyJSON(branchAPI, nil, map[string]any{"protected": false})
	f.replyJSON(checkRunsEP, checkRunsQuery("1"), map[string]any{"check_runs": []any{}})
	f.replyJSON(runsEP, runsQuery("1"), map[string]any{"workflow_runs": []any{}})
}

func TestCommitStatusesPaging(t *testing.T) {
	f := newFake(t)
	scriptEmptyChecks(f)
	f.replyJSON(statusEP, statusQuery("1"), map[string]any{"total_count": 101, "statuses": statusEntries(0, 100)})
	f.replyJSON(statusEP, statusQuery("2"), map[string]any{"total_count": 101, "statuses": statusEntries(100, 101)})
	j := &stubJudge{}
	if _, err := New(f, j.judge).BranchConclusion(t.Context(), probeRepo, "main", headSHA); err != nil {
		t.Fatalf("BranchConclusion: %v", err)
	}
	if len(j.calls) != 1 || len(j.calls[0].Statuses) != 101 {
		t.Fatalf("judge calls = %d, statuses = %d; want 1 call with 101 statuses", len(j.calls), len(j.calls[0].Statuses))
	}
	if last := j.calls[0].Statuses[100]; last.Context != "ctx-100" {
		t.Errorf("last status = %+v", last)
	}
	wantRequests(t, f, getBranch, getCheckRuns, getRuns,
		getStatus, "GET "+statusEP+"?page=2&per_page=100")
}

func TestCommitStatusesEmptyPageBeforeTotal(t *testing.T) {
	f := newFake(t)
	scriptEmptyChecks(f)
	f.replyJSON(statusEP, statusQuery("1"), map[string]any{"total_count": 150, "statuses": statusEntries(0, 100)})
	f.replyJSON(statusEP, statusQuery("2"), map[string]any{"total_count": 150, "statuses": []any{}})
	j := &stubJudge{}
	if _, err := New(f, j.judge).BranchConclusion(t.Context(), probeRepo, "main", headSHA); err == nil {
		t.Error("an empty status page before total_count was accepted")
	}
	if len(j.calls) != 0 {
		t.Error("judge called")
	}
}

func TestCommitStatusesTooManyPages(t *testing.T) {
	f := newFake(t)
	scriptEmptyChecks(f)
	for p := 1; p <= 11; p++ {
		f.replyJSON(statusEP, statusQuery(fmt.Sprint(p)), map[string]any{"total_count": 1100, "statuses": statusEntries(0, 100)})
	}
	j := &stubJudge{}
	if _, err := New(f, j.judge).BranchConclusion(t.Context(), probeRepo, "main", headSHA); err == nil {
		t.Error("a status list beyond ten pages was accepted")
	}
	if n := len(f.requests()); n != 3+10 {
		t.Errorf("%d requests; want 13 (three others and ten status pages)", n)
	}
}

// scriptRuns scripts check runs with the given id, status, conclusion and
// annotation count, in the order given.
func scriptRuns(f *fakeTransport, runs ...[4]any) {
	var list []any
	for _, r := range runs {
		list = append(list, map[string]any{
			"id": r[0], "name": fmt.Sprint("run-", r[0]), "status": r[1], "conclusion": r[2],
			"output": map[string]any{"annotations_count": r[3]},
		})
	}
	f.replyJSON(branchAPI, nil, map[string]any{"protected": false})
	f.replyJSON(checkRunsEP, checkRunsQuery("1"), map[string]any{"check_runs": list})
	f.replyJSON(runsEP, runsQuery("1"), map[string]any{"workflow_runs": []any{}})
	f.replyJSON(statusEP, statusQuery("1"), map[string]any{"total_count": 0, "statuses": []any{}})
}

func forgeRepo(path string) forge.Repo { return forge.Repo{Path: path} }

func annotationsPath(id int) string { return fmt.Sprintf("%s/check-runs/%d/annotations", repoAPI, id) }

func TestAnnotationsOnlyForUnsuccessfulRuns(t *testing.T) {
	f := newFake(t)
	scriptRuns(f,
		[4]any{1, "completed", "success", 1},
		[4]any{2, "completed", "neutral", 1},
		[4]any{3, "completed", "skipped", 1},
		[4]any{4, "in_progress", nil, 1},
		[4]any{5, "completed", "failure", 0},
		[4]any{6, "completed", "failure", 2},
		[4]any{7, "completed", "cancelled", 1},
	)
	f.replyFile(annotationsPath(6), values("per_page", "100", "page", "1"), "q5-annotations-annotate")
	f.replyJSON(annotationsPath(7), values("per_page", "100", "page", "1"), []any{})
	j := &stubJudge{}
	if _, err := New(f, j.judge).BranchConclusion(t.Context(), probeRepo, "main", headSHA); err != nil {
		t.Fatalf("BranchConclusion: %v", err)
	}
	wantRequests(t, f, getBranch, getCheckRuns, getRuns, getStatus,
		"GET "+annotationsPath(6)+"?page=1&per_page=100", "GET "+annotationsPath(7)+"?page=1&per_page=100")
	for _, c := range j.calls[0].CheckRuns {
		if want := c.ID == 6; (len(c.Annotations) > 0) != want || c.AnnotationsUnreadable {
			t.Errorf("run %d: annotations %d, unreadable %v", c.ID, len(c.Annotations), c.AnnotationsUnreadable)
		}
	}
}

func TestAnnotationsUnreadable(t *testing.T) {
	q := values("per_page", "100", "page", "1")
	for name, tc := range map[string]struct {
		err      error
		status   int
		wantFail bool
	}{
		"not found":    {errNotFound, http.StatusNotFound, false},
		"rejected":     {errRejected, http.StatusForbidden, false},
		"rate limited": {errRateLimited, http.StatusForbidden, true},
		"unreachable":  {errUnreachable, 0, true},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake(t)
			scriptRuns(f, [4]any{1, "completed", "failure", 1}, [4]any{2, "completed", "failure", 1})
			f.replyFile(annotationsPath(1), q, "q5-annotations-annotate")
			f.fail(annotationsPath(2), q, tc.status, tc.err)
			j := &stubJudge{}
			_, err := New(f, j.judge).BranchConclusion(t.Context(), probeRepo, "main", headSHA)
			if tc.wantFail {
				if !errors.Is(err, tc.err) || len(j.calls) != 0 {
					t.Errorf("err = %v, judge calls %d; want the transport's error and no judge call", err, len(j.calls))
				}
				return
			}
			if err != nil {
				t.Fatalf("BranchConclusion: %v", err)
			}
			runs := j.calls[0].CheckRuns
			if runs[0].AnnotationsUnreadable || len(runs[0].Annotations) != 2 {
				t.Errorf("readable run = %+v", runs[0])
			}
			if !runs[1].AnnotationsUnreadable || len(runs[1].Annotations) != 0 {
				t.Errorf("unreadable run = %+v", runs[1])
			}
		})
	}
}

func TestConclusionReturnsJudgeError(t *testing.T) {
	judgeErr := errors.New("cannot judge")
	f := newFake(t)
	f.replyJSON(branchAPI, nil, map[string]any{"protected": false})
	scriptSamples(f)
	f.replyJSON(repoAPI+"/check-runs/164393008592/annotations", nil, nil)
	f.replyJSON(pullEP, nil, map[string]any{"state": "open"})
	j := &stubJudge{err: judgeErr}
	r := New(f, j.judge)
	if _, err := r.BranchConclusion(t.Context(), probeRepo, "main", headSHA); !errors.Is(err, judgeErr) {
		t.Errorf("BranchConclusion err = %v; want the judge's", err)
	}
	if _, err := r.SegmentConclusion(t.Context(), probeRepo, external.CheckRequestRef{Ref: "1"}, headSHA, "main"); !errors.Is(err, judgeErr) {
		t.Errorf("SegmentConclusion err = %v; want the judge's", err)
	}
}

func TestConclusionRefusalSkipsJudge(t *testing.T) {
	f := newFake(t)
	f.replyJSON(branchAPI, nil, map[string]any{"protected": true, "protection": map[string]any{"enabled": true}})
	f.replyJSON(rulesAPI, firstPage, []any{})
	f.replyJSON(repoAPI, nil, map[string]any{"permissions": map[string]any{"admin": false}})
	j := &stubJudge{}
	r := New(f, j.judge)
	var rejected *external.RejectedError
	_, err := r.BranchConclusion(t.Context(), probeRepo, "main", headSHA)
	if !errors.Is(err, external.ErrRejected) || !errors.As(err, &rejected) {
		t.Errorf("BranchConclusion err = %v; want a refusal", err)
	}
	_, err = r.SegmentConclusion(t.Context(), probeRepo, external.CheckRequestRef{Ref: "1"}, headSHA, "main")
	if !errors.Is(err, external.ErrRejected) {
		t.Errorf("SegmentConclusion err = %v; want a refusal", err)
	}
	if len(j.calls) != 0 {
		t.Error("judge called")
	}
	for _, c := range f.requests() {
		if c != getBranch && c != getRules && c != getRepo {
			t.Errorf("unexpected request after the refusal: %s", c)
		}
	}
}

func TestCheckDataSamples(t *testing.T) {
	f := newFake(t)
	f.replyJSON(branchAPI, nil, map[string]any{"protected": false})
	scriptSamples(f)
	f.replyFile(repoAPI+"/check-runs/164393008592/annotations", nil, "q5-annotations-annotate")
	j := &stubJudge{}
	if _, err := New(f, j.judge).BranchConclusion(t.Context(), probeRepo, "main", headSHA); err != nil {
		t.Fatalf("BranchConclusion: %v", err)
	}
	d := j.calls[0]
	ts := func(s string) time.Time {
		v, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	wantRun := CheckRun{
		ID: 164393008592, Name: "probe-required", AppID: 15368, SuiteID: 143597674030,
		Status: "completed", Conclusion: "success",
		Started: ts("2027-01-01T04:24:19Z"), Completed: ts("2027-01-01T04:24:24Z"),
		HTMLURL:          d.CheckRuns[0].HTMLURL,
		DetailsURL:       d.CheckRuns[0].DetailsURL,
		AnnotationsCount: 1,
	}
	if !reflect.DeepEqual(d.CheckRuns, []CheckRun{wantRun}) || wantRun.HTMLURL == "" || wantRun.DetailsURL == "" {
		t.Errorf("check runs = %+v; want %+v", d.CheckRuns, wantRun)
	}
	if len(d.Runs) != 2 {
		t.Fatalf("workflow runs = %d; want 2", len(d.Runs))
	}
	wantFirst := WorkflowRun{
		ID: 53086873702, Name: "probe-required", Path: ".github/workflows/probe-required.yml",
		Event: "push", HeadBranch: "probe/broken", Status: "completed", Conclusion: "success",
		SuiteID: 143594400903, Attempt: 1, HTMLURL: d.Runs[0].HTMLURL,
		Started: ts("2027-01-01T04:12:47Z"), Updated: ts("2027-01-01T04:12:56Z"),
	}
	if d.Runs[0] != wantFirst || wantFirst.HTMLURL == "" {
		t.Errorf("first workflow run = %+v; want %+v", d.Runs[0], wantFirst)
	}
	if r := d.Runs[1]; r.Conclusion != "failure" || r.SuiteID != 143594397082 || r.Name != ".github/workflows/probe-broken.yml" {
		t.Errorf("run without check runs = %+v", r)
	}
	wantStatus := CommitStatus{
		Context: "probe-status", State: "success", TargetURL: "",
		Created: ts("2027-01-01T04:04:55Z"), Updated: ts("2027-01-01T04:04:55Z"),
	}
	if !reflect.DeepEqual(d.Statuses, []CommitStatus{wantStatus}) {
		t.Errorf("statuses = %+v; want %+v", d.Statuses, wantStatus)
	}
}

func TestAnnotationSample(t *testing.T) {
	f := newFake(t)
	scriptRuns(f, [4]any{9, "completed", "failure", 2})
	f.replyFile(annotationsPath(9), values("per_page", "100", "page", "1"), "q5-annotations-annotate")
	j := &stubJudge{}
	if _, err := New(f, j.judge).BranchConclusion(t.Context(), probeRepo, "main", headSHA); err != nil {
		t.Fatalf("BranchConclusion: %v", err)
	}
	want := []Annotation{
		{Path: ".github", StartLine: 7, EndLine: 7, Level: "failure", Message: "Process completed with exit code 1."},
		{Path: "probe/state.txt", StartLine: 1, EndLine: 1, Level: "failure", Message: "probe annotation"},
	}
	if got := j.calls[0].CheckRuns[0].Annotations; !reflect.DeepEqual(got, want) {
		t.Errorf("annotations = %+v; want %+v", got, want)
	}
}
