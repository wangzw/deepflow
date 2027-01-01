package writes

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const (
	repoPath   = "/repos/probe-owner/probe-repo"
	pullsPath  = repoPath + "/pulls"
	runsPath   = repoPath + "/actions/runs"
	headSHA    = "1782ec833afa44d365b93ccea65a256b052137e3"
	otherSHA   = "aa0d3e589e98cd8fb3fb6fcd79acfec26eb596d0"
	branchName = "probe/runs"
	targetName = "main"
)

func pullQuery() url.Values {
	return values("head", "probe-owner:"+branchName, "base", targetName, "state", "all", "per_page", "100", "page", "1")
}

func pullJSON(n int64, state, sha string) map[string]any {
	return map[string]any{
		"number":   n,
		"html_url": "https://github.com/probe-owner/probe-repo/pull/" + strconv.FormatInt(n, 10),
		"state":    state,
		"head":     map[string]any{"ref": branchName, "sha": sha},
	}
}

func pullPath(n int64) string { return pullsPath + "/" + strconv.FormatInt(n, 10) }

func runPath(id int64) string { return runsPath + "/" + strconv.FormatInt(id, 10) }

func runQuery() url.Values {
	return values("head_sha", headSHA, "branch", branchName, "per_page", "100", "page", "1")
}

func tipQuery() url.Values {
	return values("head_sha", headSHA, "branch", targetName, "per_page", "100", "page", "1")
}

type runSpec struct {
	id                 int64
	status, conclusion string
	attempt            int
}

// runEvents are the events scriptRuns gives the runs it scripts, in turn.
var runEvents = []string{"push", "schedule", "workflow_dispatch", "pull_request"}

// scriptRuns scripts the run list of query, with made-up values that must
// not be used, and each run by id.
func scriptRuns(t *testing.T, tr *fakeTransport, query url.Values, specs ...runSpec) {
	t.Helper()
	list := make([]map[string]any, 0, len(specs))
	for i, s := range specs {
		list = append(list, map[string]any{"id": s.id, "status": "completed", "conclusion": "success", "run_attempt": 1})
		tr.on(http.MethodGet, runPath(s.id), nil, replyJSON(t, http.StatusOK, map[string]any{
			"id": s.id, "status": s.status, "conclusion": s.conclusion, "run_attempt": s.attempt, "event": runEvents[i%len(runEvents)],
		}))
	}
	tr.on(http.MethodGet, runsPath, query, replyJSON(t, http.StatusOK, map[string]any{"total_count": len(list), "workflow_runs": list}))
}

// scriptRequest scripts the reads of the runs of pull request n: the pull
// request and the runs of its head on its branch.
func scriptRequest(t *testing.T, tr *fakeTransport, n int64, specs ...runSpec) {
	t.Helper()
	tr.on(http.MethodGet, pullPath(n), nil, replyJSON(t, http.StatusOK, pullJSON(n, "open", headSHA)))
	scriptRuns(t, tr, runQuery(), specs...)
}

func newCheckWriter(t *testing.T) (*Writer, *fakeTransport) {
	t.Helper()
	tr := newFakeTransport(t)
	return New(tr, nil, nil), tr
}

func startOp() forge.Op {
	return forge.Op{Kind: forge.OpStartCheck, Branch: branchName, Target: targetName, Head: headSHA}
}

func requestOp(kind forge.OpKind, n int64) forge.Op {
	ref := external.CheckRequestRef{Ref: strconv.FormatInt(n, 10)}
	return forge.Op{Kind: kind, Request: ref}
}

func tipOp() forge.Op {
	return forge.Op{Kind: forge.OpRetryBranchCheck, Branch: targetName, Head: headSHA}
}

func unknownSend() fakeReply {
	return failure(0, fmt.Errorf("fake transport: %w", external.ErrUnknown))
}

// applyCheck and verifyCheck stand in for the dispatch of Writer until it
// exists: they call the check kind's method directly.
func applyCheck(w *Writer, ctx context.Context, repo forge.Repo, op forge.Op) (forge.Outcome, error) {
	switch op.Kind {
	case forge.OpStartCheck:
		return w.applyStartCheck(ctx, repo, op)
	case forge.OpRetryCheck:
		return w.applyRetryCheck(ctx, repo, op)
	case forge.OpRetryBranchCheck:
		return w.applyRetryBranchCheck(ctx, repo, op)
	case forge.OpCancelCheck:
		return w.applyCancelCheck(ctx, repo, op)
	case forge.OpCloseCheckRequest:
		return w.applyCloseCheckRequest(ctx, repo, op)
	}
	panic("not a check kind: " + string(op.Kind))
}

func verifyCheck(w *Writer, ctx context.Context, repo forge.Repo, op forge.Op, sent *forge.Sent) (forge.Verdict, error) {
	switch op.Kind {
	case forge.OpStartCheck:
		return w.verifyStartCheck(ctx, repo, op)
	case forge.OpRetryCheck:
		return w.verifyRetryCheck(ctx, repo, op, sent)
	case forge.OpRetryBranchCheck:
		return w.verifyRetryBranchCheck(ctx, repo, op, sent)
	case forge.OpCancelCheck:
		return w.verifyCancelCheck(ctx, repo, op)
	case forge.OpCloseCheckRequest:
		return w.verifyCloseCheckRequest(ctx, repo, op)
	}
	panic("not a check kind: " + string(op.Kind))
}

func writePaths(tr *fakeTransport) []string {
	var paths []string
	for _, c := range tr.writes() {
		paths = append(paths, c.method+" "+c.path)
	}
	return paths
}

func TestFindPullRequest(t *testing.T) {
	ctx := context.Background()
	target := checkTarget{r: repository{owner: "probe-owner", name: "probe-repo"}, branch: branchName, target: targetName}
	find := func(t *testing.T, replies ...fakeReply) (pullReply, bool, *fakeTransport) {
		t.Helper()
		w, tr := newCheckWriter(t)
		tr.on(http.MethodGet, pullsPath, pullQuery(), replies...)
		p, ok, err := w.findPullRequest(ctx, target)
		if err != nil {
			t.Fatal(err)
		}
		return p, ok, tr
	}

	t.Run("sample", func(t *testing.T) {
		p, ok, tr := find(t, replyFile(t, http.StatusOK, "q5-pr-find"))
		if !ok || p.Number != 1 || p.State != "open" || p.Head.Ref != branchName || p.Head.SHA != headSHA ||
			p.HTMLURL != "https://github.com/probe-owner/probe-repo/pull/1" {
			t.Errorf("found %v, %+v", ok, p)
		}
		calls := tr.recorded()
		if len(calls) != 1 || calls[0].path != pullsPath || calls[0].query.Get("head") != "probe-owner:"+branchName ||
			calls[0].query.Get("base") != targetName || calls[0].query.Get("state") != "all" {
			t.Errorf("calls = %+v", calls)
		}
	})
	t.Run("open preferred", func(t *testing.T) {
		p, _, _ := find(t, replyJSON(t, http.StatusOK, []any{pullJSON(5, "closed", headSHA), pullJSON(2, "open", headSHA), pullJSON(7, "closed", headSHA)}))
		if p.Number != 2 {
			t.Errorf("number = %d, want the open 2", p.Number)
		}
	})
	t.Run("newest otherwise", func(t *testing.T) {
		p, _, _ := find(t, replyJSON(t, http.StatusOK, []any{pullJSON(3, "closed", headSHA), pullJSON(9, "closed", headSHA), pullJSON(4, "closed", headSHA)}))
		if p.Number != 9 {
			t.Errorf("number = %d, want 9", p.Number)
		}
	})
	t.Run("none", func(t *testing.T) {
		if _, ok, _ := find(t, reply(http.StatusOK, "[]")); ok {
			t.Error("found a request in an empty list")
		}
	})
	t.Run("all pages", func(t *testing.T) {
		w, tr := newCheckWriter(t)
		full := make([]any, 100)
		for i := range full {
			full[i] = pullJSON(int64(i+1), "closed", headSHA)
		}
		q2 := pullQuery()
		q2.Set("page", "2")
		tr.on(http.MethodGet, pullsPath, pullQuery(), replyJSON(t, http.StatusOK, full))
		tr.on(http.MethodGet, pullsPath, q2, replyJSON(t, http.StatusOK, []any{pullJSON(150, "closed", headSHA)}))
		p, ok, err := w.findPullRequest(ctx, target)
		if err != nil || !ok || p.Number != 150 {
			t.Errorf("found %v, %d, %v; want 150 from page 2", ok, p.Number, err)
		}
	})
}

func TestStartCheckReusesPullRequest(t *testing.T) {
	for _, state := range []string{"open", "closed"} {
		t.Run(state, func(t *testing.T) {
			w, tr := newCheckWriter(t)
			tr.on(http.MethodGet, pullsPath, pullQuery(), replyJSON(t, http.StatusOK, []any{pullJSON(4, state, headSHA)}))
			out, err := applyCheck(w, context.Background(), testRepo, startOp())
			if err != nil {
				t.Fatal(err)
			}
			want := external.CheckRequestRef{Ref: "4", URL: "https://github.com/probe-owner/probe-repo/pull/4"}
			if out.Request != want {
				t.Errorf("request = %+v, want %+v", out.Request, want)
			}
			if got := tr.writes(); len(got) != 0 {
				t.Errorf("sent %+v, want nothing", got)
			}
		})
	}
}

func TestStartCheckCreatesPullRequest(t *testing.T) {
	w, tr := newCheckWriter(t)
	tr.on(http.MethodGet, pullsPath, pullQuery(), reply(http.StatusOK, "[]"))
	tr.on(http.MethodPost, pullsPath, nil, replyJSON(t, http.StatusCreated, pullJSON(6, "open", headSHA)))
	out, err := applyCheck(w, context.Background(), testRepo, startOp())
	if err != nil {
		t.Fatal(err)
	}
	want := external.CheckRequestRef{Ref: "6", URL: "https://github.com/probe-owner/probe-repo/pull/6"}
	if out.Request != want {
		t.Errorf("request = %+v, want %+v", out.Request, want)
	}
	writes := tr.writes()
	if len(writes) != 1 {
		t.Fatalf("writes = %+v, want one", writes)
	}
	obj := writes[0].object(t)
	title, _ := obj["title"].(string)
	body, _ := obj["body"].(string)
	if obj["head"] != branchName || obj["base"] != targetName || !strings.Contains(title, branchName) ||
		!strings.Contains(title, targetName) || !strings.Contains(body, "deepflow") || len(obj) != 4 {
		t.Errorf("payload = %v", obj)
	}
}

func TestStartCheckHeadMismatch(t *testing.T) {
	t.Run("existing", func(t *testing.T) {
		w, tr := newCheckWriter(t)
		tr.on(http.MethodGet, pullsPath, pullQuery(), replyJSON(t, http.StatusOK, []any{pullJSON(4, "open", otherSHA)}))
		if _, err := applyCheck(w, context.Background(), testRepo, startOp()); !errors.Is(err, external.ErrMismatch) {
			t.Errorf("err = %v, want ErrMismatch", err)
		}
		if got := tr.writes(); len(got) != 0 {
			t.Errorf("sent %+v, want nothing", got)
		}
	})
	t.Run("created", func(t *testing.T) {
		w, tr := newCheckWriter(t)
		tr.on(http.MethodGet, pullsPath, pullQuery(), reply(http.StatusOK, "[]"))
		tr.on(http.MethodPost, pullsPath, nil, replyJSON(t, http.StatusCreated, pullJSON(6, "open", otherSHA)))
		if _, err := applyCheck(w, context.Background(), testRepo, startOp()); !errors.Is(err, external.ErrMismatch) {
			t.Errorf("err = %v, want ErrMismatch", err)
		}
	})
}

func TestStartCheckRefindsAfterRefusal(t *testing.T) {
	const text = "Validation Failed"
	t.Run("found", func(t *testing.T) {
		w, tr := newCheckWriter(t)
		tr.on(http.MethodGet, pullsPath, pullQuery(), reply(http.StatusOK, "[]"), replyJSON(t, http.StatusOK, []any{pullJSON(6, "open", headSHA)}))
		tr.on(http.MethodPost, pullsPath, nil, refusal(http.StatusUnprocessableEntity, text))
		out, err := applyCheck(w, context.Background(), testRepo, startOp())
		if err != nil || out.Request.Ref != "6" {
			t.Errorf("outcome %+v, err %v; want request 6", out, err)
		}
		if got := len(tr.writes()); got != 1 {
			t.Errorf("sent %d writes, want 1", got)
		}
	})
	t.Run("found with another head", func(t *testing.T) {
		w, tr := newCheckWriter(t)
		tr.on(http.MethodGet, pullsPath, pullQuery(), reply(http.StatusOK, "[]"), replyJSON(t, http.StatusOK, []any{pullJSON(6, "open", otherSHA)}))
		tr.on(http.MethodPost, pullsPath, nil, refusal(http.StatusUnprocessableEntity, text))
		if _, err := applyCheck(w, context.Background(), testRepo, startOp()); !errors.Is(err, external.ErrMismatch) {
			t.Errorf("err = %v, want ErrMismatch", err)
		}
	})
	t.Run("not found", func(t *testing.T) {
		w, tr := newCheckWriter(t)
		tr.on(http.MethodGet, pullsPath, pullQuery(), reply(http.StatusOK, "[]"))
		tr.on(http.MethodPost, pullsPath, nil, refusal(http.StatusUnprocessableEntity, text))
		_, err := applyCheck(w, context.Background(), testRepo, startOp())
		var rejected *external.RejectedError
		if !errors.As(err, &rejected) || rejected.Text != text {
			t.Errorf("err = %v, want the refusal %q", err, text)
		}
	})
	t.Run("lookup fails", func(t *testing.T) {
		w, tr := newCheckWriter(t)
		boom := errors.New("boom")
		tr.on(http.MethodGet, pullsPath, pullQuery(), reply(http.StatusOK, "[]"), failure(http.StatusInternalServerError, boom))
		tr.on(http.MethodPost, pullsPath, nil, refusal(http.StatusUnprocessableEntity, text))
		_, err := applyCheck(w, context.Background(), testRepo, startOp())
		if !errors.Is(err, external.ErrRejected) || errors.Is(err, boom) {
			t.Errorf("err = %v, want the refusal", err)
		}
	})
	t.Run("unknown is not refound", func(t *testing.T) {
		w, tr := newCheckWriter(t)
		tr.on(http.MethodGet, pullsPath, pullQuery(), reply(http.StatusOK, "[]"))
		tr.on(http.MethodPost, pullsPath, nil, unknownSend())
		if _, err := applyCheck(w, context.Background(), testRepo, startOp()); !errors.Is(err, external.ErrUnknown) {
			t.Errorf("err = %v, want ErrUnknown", err)
		}
		if got := len(tr.recorded()); got != 2 {
			t.Errorf("%d calls, want the first lookup and the send", got)
		}
	})
}

func TestCloseCheckRequest(t *testing.T) {
	ctx := context.Background()
	w, tr := newCheckWriter(t)
	tr.on(http.MethodPatch, pullPath(7), nil, replyJSON(t, http.StatusOK, pullJSON(7, "closed", headSHA)))
	if _, err := applyCheck(w, ctx, testRepo, requestOp(forge.OpCloseCheckRequest, 7)); err != nil {
		t.Fatal(err)
	}
	writes := tr.writes()
	if len(writes) != 1 || writes[0].path != pullPath(7) || writes[0].object(t)["state"] != "closed" || len(writes[0].object(t)) != 1 {
		t.Errorf("writes = %+v", writes)
	}

	w, tr = newCheckWriter(t)
	tr.on(http.MethodPatch, pullPath(8), nil, notFound())
	if _, err := applyCheck(w, ctx, testRepo, requestOp(forge.OpCloseCheckRequest, 8)); !errors.Is(err, external.ErrNotFound) {
		t.Errorf("err = %v, want ErrNotFound", err)
	}

	w, tr = newCheckWriter(t)
	op := forge.Op{Kind: forge.OpCloseCheckRequest, Request: external.CheckRequestRef{Ref: "x"}}
	if _, err := applyCheck(w, ctx, testRepo, op); !errors.Is(err, external.ErrInvalid) || len(tr.recorded()) != 0 {
		t.Errorf("err = %v, calls %d; want ErrInvalid and no call", err, len(tr.recorded()))
	}
}

func TestRerunFailedJobs(t *testing.T) {
	ctx := context.Background()
	specs := []runSpec{
		{10, "completed", "failure", 1},
		{11, "completed", "success", 1},
		{12, "completed", "cancelled", 1},
		{13, "in_progress", "", 1},
		{14, "completed", "timed_out", 1},
		{15, "completed", "skipped", 1},
		{16, "completed", "startup_failure", 1},
	}
	rerun := func(id int64) string { return http.MethodPost + " " + runPath(id) + "/rerun-failed-jobs" }

	t.Run("one accepted", func(t *testing.T) {
		w, tr := newCheckWriter(t)
		scriptRequest(t, tr, 7, specs...)
		tr.on(http.MethodPost, runPath(10)+"/rerun-failed-jobs", nil, reply(http.StatusCreated, "{}"))
		tr.on(http.MethodPost, runPath(12)+"/rerun-failed-jobs", nil, refusal(http.StatusForbidden, "Workflow run cannot be retried"))
		tr.on(http.MethodPost, runPath(14)+"/rerun-failed-jobs", nil, reply(http.StatusCreated, "{}"))
		tr.on(http.MethodPost, runPath(16)+"/rerun-failed-jobs", nil, refusal(http.StatusForbidden, "no"))
		if _, err := applyCheck(w, ctx, testRepo, requestOp(forge.OpRetryCheck, 7)); err != nil {
			t.Fatal(err)
		}
		want := []string{rerun(10), rerun(12), rerun(14), rerun(16)}
		if got := writePaths(tr); strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("writes = %v, want %v", got, want)
		}
		if p := tr.writes()[0].payload; p != nil {
			t.Errorf("payload = %v, want none", p)
		}
	})
	t.Run("all refused", func(t *testing.T) {
		w, tr := newCheckWriter(t)
		scriptRequest(t, tr, 7, specs[:3]...)
		tr.on(http.MethodPost, runPath(10)+"/rerun-failed-jobs", nil, refusal(http.StatusForbidden, "first"))
		tr.on(http.MethodPost, runPath(12)+"/rerun-failed-jobs", nil, refusal(http.StatusForbidden, "second"))
		_, err := applyCheck(w, ctx, testRepo, requestOp(forge.OpRetryCheck, 7))
		var rejected *external.RejectedError
		if !errors.As(err, &rejected) || rejected.Text != "first" {
			t.Errorf("err = %v, want the first refusal", err)
		}
	})
	t.Run("unknown with none accepted", func(t *testing.T) {
		w, tr := newCheckWriter(t)
		scriptRequest(t, tr, 7, specs[:3]...)
		tr.on(http.MethodPost, runPath(10)+"/rerun-failed-jobs", nil, refusal(http.StatusForbidden, "first"))
		tr.on(http.MethodPost, runPath(12)+"/rerun-failed-jobs", nil, unknownSend())
		if _, err := applyCheck(w, ctx, testRepo, requestOp(forge.OpRetryCheck, 7)); !errors.Is(err, external.ErrUnknown) {
			t.Errorf("err = %v, want ErrUnknown", err)
		}
	})
	t.Run("unknown with one accepted", func(t *testing.T) {
		w, tr := newCheckWriter(t)
		scriptRequest(t, tr, 7, specs[:3]...)
		tr.on(http.MethodPost, runPath(10)+"/rerun-failed-jobs", nil, reply(http.StatusCreated, "{}"))
		tr.on(http.MethodPost, runPath(12)+"/rerun-failed-jobs", nil, unknownSend())
		if _, err := applyCheck(w, ctx, testRepo, requestOp(forge.OpRetryCheck, 7)); err != nil {
			t.Errorf("err = %v, want success", err)
		}
	})
}

func TestRerunCount(t *testing.T) {
	ctx := context.Background()
	const sampleRun = 53086054697
	build := func(t *testing.T) (*Writer, *fakeTransport) {
		w, tr := newCheckWriter(t)
		scriptRequest(t, tr, 1, runSpec{20, "completed", "failure", 3}, runSpec{21, "completed", "success", 2})
		tr.on(http.MethodGet, runPath(sampleRun), nil, replyFile(t, http.StatusOK, "q5-run-pr-behaviours"))
		// The run list also names the sample run, with a value that must
		// be ignored.
		tr.replies[fakeKey(http.MethodGet, runsPath, runQuery())] = []fakeReply{replyJSON(t, http.StatusOK, map[string]any{"workflow_runs": []any{
			map[string]any{"id": 20, "run_attempt": 9}, map[string]any{"id": sampleRun, "run_attempt": 9}, map[string]any{"id": 21, "run_attempt": 9},
		}})}
		return w, tr
	}
	op := requestOp(forge.OpRetryCheck, 1)

	for _, tc := range []struct {
		name    string
		sent    *forge.Sent
		applied bool
	}{
		{"count above the earlier one", &forge.Sent{Reruns: 2}, true},
		{"count equal", &forge.Sent{Reruns: 3}, false},
		{"no send", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, _ := build(t)
			v, err := verifyCheck(w, ctx, testRepo, op, tc.sent)
			if err != nil {
				t.Fatal(err)
			}
			if v.Reruns != 3 || v.Applied != tc.applied {
				t.Errorf("verdict = %+v, want Reruns 3, Applied %v", v, tc.applied)
			}
		})
	}
}

func TestRerunNothingFailed(t *testing.T) {
	testNothingFailed(t, requestOp(forge.OpRetryCheck, 7), func(t *testing.T, tr *fakeTransport, specs ...runSpec) {
		scriptRequest(t, tr, 7, specs...)
	})
}

func TestRerunBranchNothingFailed(t *testing.T) {
	testNothingFailed(t, tipOp(), func(t *testing.T, tr *fakeTransport, specs ...runSpec) {
		scriptRuns(t, tr, tipQuery(), specs...)
	})
}

// testNothingFailed checks that op over runs none of which failed sends
// nothing, returns nil and is applied before a send.
func testNothingFailed(t *testing.T, op forge.Op, script func(*testing.T, *fakeTransport, ...runSpec)) {
	ctx := context.Background()
	for name, specs := range map[string][]runSpec{
		"no runs":     nil,
		"none failed": {{10, "completed", "success", 2}, {11, "in_progress", "", 1}, {12, "completed", "skipped", 1}},
	} {
		t.Run(name, func(t *testing.T) {
			w, tr := newCheckWriter(t)
			script(t, tr, specs...)
			if _, err := applyCheck(w, ctx, testRepo, op); err != nil {
				t.Errorf("err = %v, want nil", err)
			}
			if got := tr.writes(); len(got) != 0 {
				t.Errorf("sent %+v, want nothing", got)
			}
			if v, err := verifyCheck(w, ctx, testRepo, op, nil); err != nil || !v.Applied {
				t.Errorf("verdict %+v, err %v; want applied", v, err)
			}
		})
	}
}

func TestRerunBranchFailedJobs(t *testing.T) {
	w, tr := newCheckWriter(t)
	// scriptRuns gives 10 to 13 the events push, schedule, workflow_dispatch
	// and pull_request, and 14 push.
	specs := []runSpec{
		{10, "completed", "failure", 1},
		{11, "completed", "cancelled", 1},
		{12, "completed", "timed_out", 1},
		{13, "completed", "startup_failure", 1},
		{14, "completed", "success", 1},
		{15, "in_progress", "", 1},
		{16, "completed", "skipped", 1},
	}
	scriptRuns(t, tr, tipQuery(), specs...)
	tr.on(http.MethodPost, runPath(10)+"/rerun-failed-jobs", nil, refusal(http.StatusForbidden, "This workflow run cannot be retried"))
	tr.on(http.MethodPost, runPath(11)+"/rerun-failed-jobs", nil, reply(http.StatusCreated, "{}"))
	tr.on(http.MethodPost, runPath(12)+"/rerun-failed-jobs", nil, refusal(http.StatusForbidden, "This workflow is already running"))
	tr.on(http.MethodPost, runPath(13)+"/rerun-failed-jobs", nil, reply(http.StatusCreated, "{}"))
	if _, err := applyCheck(w, context.Background(), testRepo, tipOp()); err != nil {
		t.Fatal(err)
	}
	calls := tr.recorded()
	if len(calls) == 0 || calls[0].path != runsPath || calls[0].query.Get("head_sha") != headSHA || calls[0].query.Get("branch") != targetName {
		t.Fatalf("calls = %+v, want the run list of the head on the target first", calls)
	}
	var reads, want []string
	for _, c := range calls[1:] {
		if c.method == http.MethodGet {
			reads = append(reads, c.path)
		}
	}
	for _, s := range specs {
		want = append(want, runPath(s.id))
	}
	if strings.Join(reads, "\n") != strings.Join(want, "\n") {
		t.Errorf("reads = %v, want each run by id %v", reads, want)
	}
	want = nil
	for _, id := range []int64{10, 11, 12, 13} {
		want = append(want, http.MethodPost+" "+runPath(id)+"/rerun-failed-jobs")
	}
	if got := writePaths(tr); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("writes = %v, want %v", got, want)
	}
}

func TestRerunBranchRefused(t *testing.T) {
	const first = "This workflow run cannot be retried"
	for _, tc := range []struct {
		name   string
		second fakeReply
		check  func(error) bool
	}{
		{"all refused", refusal(http.StatusForbidden, "This workflow is already running"), func(err error) bool {
			var rejected *external.RejectedError
			return errors.As(err, &rejected) && rejected.Text == first
		}},
		{"one without result", unknownSend(), func(err error) bool { return errors.Is(err, external.ErrUnknown) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, tr := newCheckWriter(t)
			scriptRuns(t, tr, tipQuery(), runSpec{10, "completed", "failure", 1}, runSpec{11, "completed", "cancelled", 2})
			tr.on(http.MethodPost, runPath(10)+"/rerun-failed-jobs", nil, refusal(http.StatusForbidden, first))
			tr.on(http.MethodPost, runPath(11)+"/rerun-failed-jobs", nil, tc.second)
			if _, err := applyCheck(w, context.Background(), testRepo, tipOp()); !tc.check(err) {
				t.Errorf("err = %v", err)
			}
		})
	}
}

func TestRerunBranchCount(t *testing.T) {
	failed := []runSpec{{20, "completed", "failure", 3}, {21, "completed", "success", 2}, {22, "in_progress", "", 2}}
	passed := failed[1:]
	for _, tc := range []struct {
		name    string
		specs   []runSpec
		sent    *forge.Sent
		reruns  int
		applied bool
	}{
		{"failed, no send", failed, nil, 4, false},
		{"failed, count grew", failed, &forge.Sent{Reruns: 3}, 4, true},
		{"failed, count equal", failed, &forge.Sent{Reruns: 4}, 4, false},
		{"none failed, no send", passed, nil, 2, true},
		{"none failed, count equal", passed, &forge.Sent{Reruns: 2}, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, tr := newCheckWriter(t)
			scriptRuns(t, tr, tipQuery(), tc.specs...)
			v, err := verifyCheck(w, context.Background(), testRepo, tipOp(), tc.sent)
			if err != nil || v.Reruns != tc.reruns || v.Applied != tc.applied {
				t.Errorf("verdict %+v, err %v; want Reruns %d, Applied %v", v, err, tc.reruns, tc.applied)
			}
			if got := tr.writes(); len(got) != 0 {
				t.Errorf("sent %+v, want nothing", got)
			}
		})
	}
}

func TestCancelRun(t *testing.T) {
	ctx := context.Background()
	specs := []runSpec{
		{10, "completed", "failure", 1},
		{11, "in_progress", "", 1},
		{12, "queued", "", 1},
		{13, "waiting", "", 1},
		{14, "requested", "", 1},
		{15, "pending", "", 1},
		{16, "completed", "success", 1},
	}
	cancel := func(id int64) string { return http.MethodPost + " " + runPath(id) + "/cancel" }

	t.Run("refusal ignored", func(t *testing.T) {
		w, tr := newCheckWriter(t)
		scriptRequest(t, tr, 7, specs...)
		tr.on(http.MethodPost, runPath(11)+"/cancel", nil, reply(http.StatusAccepted, "{}"))
		tr.on(http.MethodPost, runPath(12)+"/cancel", nil, refusal(http.StatusConflict, "Cannot cancel a workflow run that is completed."))
		for _, id := range []int64{13, 14, 15} {
			tr.on(http.MethodPost, runPath(id)+"/cancel", nil, reply(http.StatusAccepted, "{}"))
		}
		if _, err := applyCheck(w, ctx, testRepo, requestOp(forge.OpCancelCheck, 7)); err != nil {
			t.Fatal(err)
		}
		want := []string{cancel(11), cancel(12), cancel(13), cancel(14), cancel(15)}
		if got := writePaths(tr); strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("writes = %v, want %v", got, want)
		}
	})
	t.Run("no permission returned", func(t *testing.T) {
		w, tr := newCheckWriter(t)
		scriptRequest(t, tr, 7, specs[1:3]...)
		tr.on(http.MethodPost, runPath(11)+"/cancel", nil, refusal(http.StatusForbidden, "Resource not accessible by integration"))
		tr.on(http.MethodPost, runPath(12)+"/cancel", nil, reply(http.StatusAccepted, "{}"))
		_, err := applyCheck(w, ctx, testRepo, requestOp(forge.OpCancelCheck, 7))
		var rejected *external.RejectedError
		if !errors.Is(err, external.ErrRejected) || !errors.As(err, &rejected) || rejected.Text != "Resource not accessible by integration" {
			t.Errorf("err = %v, want the 403 refusal", err)
		}
	})
	t.Run("unknown first", func(t *testing.T) {
		w, tr := newCheckWriter(t)
		scriptRequest(t, tr, 7, specs[1:4]...)
		boom := errors.New("boom")
		tr.on(http.MethodPost, runPath(11)+"/cancel", nil, failure(http.StatusInternalServerError, boom))
		tr.on(http.MethodPost, runPath(12)+"/cancel", nil, unknownSend())
		tr.on(http.MethodPost, runPath(13)+"/cancel", nil, reply(http.StatusAccepted, "{}"))
		if _, err := applyCheck(w, ctx, testRepo, requestOp(forge.OpCancelCheck, 7)); !errors.Is(err, external.ErrUnknown) {
			t.Errorf("err = %v, want ErrUnknown", err)
		}
	})
	t.Run("other error", func(t *testing.T) {
		w, tr := newCheckWriter(t)
		scriptRequest(t, tr, 7, specs[1:3]...)
		boom := errors.New("boom")
		tr.on(http.MethodPost, runPath(11)+"/cancel", nil, failure(http.StatusInternalServerError, boom))
		tr.on(http.MethodPost, runPath(12)+"/cancel", nil, reply(http.StatusAccepted, "{}"))
		if _, err := applyCheck(w, ctx, testRepo, requestOp(forge.OpCancelCheck, 7)); !errors.Is(err, boom) {
			t.Errorf("err = %v, want boom", err)
		}
	})
}

func TestVerifyCheckStates(t *testing.T) {
	ctx := context.Background()

	t.Run("start-check", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			list    []any
			applied bool
			err     error
		}{
			{"none", []any{}, false, nil},
			{"open", []any{pullJSON(4, "open", headSHA)}, true, nil},
			{"closed", []any{pullJSON(4, "closed", headSHA)}, true, nil},
			{"another head", []any{pullJSON(4, "open", otherSHA)}, false, external.ErrMismatch},
		} {
			t.Run(tc.name, func(t *testing.T) {
				w, tr := newCheckWriter(t)
				tr.on(http.MethodGet, pullsPath, pullQuery(), replyJSON(t, http.StatusOK, tc.list))
				v, err := verifyCheck(w, ctx, testRepo, startOp(), nil)
				if !errors.Is(err, tc.err) || (tc.err == nil && err != nil) || v.Applied != tc.applied {
					t.Errorf("verdict %+v, err %v; want applied %v, err %v", v, err, tc.applied, tc.err)
				}
				if tc.applied && v.Outcome.Request.Ref != "4" {
					t.Errorf("request = %+v, want 4", v.Outcome.Request)
				}
				if got := tr.writes(); len(got) != 0 {
					t.Errorf("sent %+v, want nothing", got)
				}
			})
		}
	})

	t.Run("retry-check", func(t *testing.T) {
		w, tr := newCheckWriter(t)
		scriptRequest(t, tr, 7, runSpec{10, "completed", "failure", 2})
		if v, err := verifyCheck(w, ctx, testRepo, requestOp(forge.OpRetryCheck, 7), &forge.Sent{Reruns: 0}); err != nil || !v.Applied || v.Reruns != 1 {
			t.Errorf("verdict %+v, err %v; want applied with 1 re-run", v, err)
		}
		if v, _ := verifyCheck(w, ctx, testRepo, requestOp(forge.OpRetryCheck, 7), &forge.Sent{Reruns: 1}); v.Applied {
			t.Errorf("verdict %+v, want not applied", v)
		}
	})

	t.Run("cancel-check", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			status  string
			applied bool
		}{
			{"running", "in_progress", false},
			{"queued", "queued", false},
			{"completed", "completed", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				w, tr := newCheckWriter(t)
				scriptRequest(t, tr, 7, runSpec{10, tc.status, "", 1}, runSpec{11, "completed", "success", 1})
				v, err := verifyCheck(w, ctx, testRepo, requestOp(forge.OpCancelCheck, 7), nil)
				if err != nil || v.Applied != tc.applied {
					t.Errorf("verdict %+v, err %v; want applied %v", v, err, tc.applied)
				}
			})
		}
	})

	t.Run("close-check-request", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			state   string
			applied bool
		}{
			{"open", "open", false},
			{"closed", "closed", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				w, tr := newCheckWriter(t)
				p := pullJSON(7, tc.state, headSHA)
				p["merged"] = tc.state == "closed"
				tr.on(http.MethodGet, pullPath(7), nil, replyJSON(t, http.StatusOK, p))
				v, err := verifyCheck(w, ctx, testRepo, requestOp(forge.OpCloseCheckRequest, 7), nil)
				if err != nil || v.Applied != tc.applied {
					t.Errorf("verdict %+v, err %v; want applied %v", v, err, tc.applied)
				}
			})
		}
		w, tr := newCheckWriter(t)
		tr.on(http.MethodGet, pullPath(9), nil, notFound())
		if _, err := verifyCheck(w, ctx, testRepo, requestOp(forge.OpCloseCheckRequest, 9), nil); !errors.Is(err, external.ErrNotFound) {
			t.Errorf("err = %v, want ErrNotFound", err)
		}
	})
}
