package writes

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
)

func TestWriterImplementsForgeWriter(t *testing.T) {
	var _ forge.Writer = (*Writer)(nil)
}

func newDispatchWriter(t *testing.T) (*Writer, *fakeTransport, *forgetest.Forge) {
	t.Helper()
	tr := newFakeTransport(t)
	fg := forgetest.NewForge("https://github.com", clocktest.New(t0))
	return New(tr, fg, clocktest.New(t0)), tr, fg
}

// requestKeys returns "METHOD path" of the calls tr recorded after the first
// skip ones.
func requestKeys(tr *fakeTransport, skip int) []string {
	var keys []string
	for _, c := range tr.recorded()[skip:] {
		keys = append(keys, c.method+" "+c.path)
	}
	return keys
}

func readerCalls(fg *forgetest.Forge, skip int) []forgetest.Method {
	var ms []forgetest.Method
	for _, c := range fg.Calls()[skip:] {
		ms = append(ms, c.Method)
	}
	return ms
}

// TestApplyAndVerifyEveryKind checks that Apply and Verify reach, for each of
// the twelve kinds, the requests of that kind: on the transport, and on the
// reader where the kind reads through it.
func TestApplyAndVerifyEveryKind(t *testing.T) {
	ctx := context.Background()
	link := forge.Op{Kind: forge.OpLinkSubIssue, Parent: external.IssueRef{Ref: "26"}, Child: external.IssueRef{Ref: "27"}}
	unlink := link
	unlink.Kind = forge.OpUnlinkSubIssue
	subList := values("page", "1", "per_page", "100")
	child := issuesPath + "/27"
	childReply := reply(http.StatusOK, `{"id":7424070059,"number":27}`)

	cases := []struct {
		name         string
		op           forge.Op
		sent         *forge.Sent
		script       func(tr *fakeTransport, fg *forgetest.Forge)
		applyReqs    []string
		verifyReqs   []string
		verifyReader []forgetest.Method
	}{
		{
			name: "open-issue", op: openOp(), sent: &forge.Sent{At: t0.Add(-time.Minute)},
			script: func(tr *fakeTransport, _ *forgetest.Forge) {
				tr.on(http.MethodPost, issuesPath, nil, reply(http.StatusCreated, `{"number":5,"html_url":"https://github.com/probe-owner/probe-repo/issues/5"}`))
			},
			applyReqs:    []string{"POST " + issuesPath},
			verifyReader: []forgetest.Method{forgetest.MethodListIssues},
		},
		{
			name: "close-issue", op: closeOp(external.CloseCompleted),
			script: func(tr *fakeTransport, _ *forgetest.Forge) {
				tr.on(http.MethodPatch, issuesPath+"/2", nil, reply(http.StatusOK, `{"number":2}`))
				tr.on(http.MethodGet, issuesPath+"/2", nil, reply(http.StatusOK, `{"number":2,"state":"closed","state_reason":"completed"}`))
			},
			applyReqs:  []string{"PATCH " + issuesPath + "/2"},
			verifyReqs: []string{"GET " + issuesPath + "/2"},
		},
		{
			name: "reopen-issue", op: forge.Op{Kind: forge.OpReopenIssue, Issue: external.IssueRef{Ref: "2"}},
			script: func(tr *fakeTransport, _ *forgetest.Forge) {
				tr.on(http.MethodPatch, issuesPath+"/2", nil, reply(http.StatusOK, `{"number":2}`))
				tr.on(http.MethodGet, issuesPath+"/2", nil, reply(http.StatusOK, `{"number":2,"state":"open"}`))
			},
			applyReqs:  []string{"PATCH " + issuesPath + "/2"},
			verifyReqs: []string{"GET " + issuesPath + "/2"},
		},
		{
			name: "link-sub-issue", op: link,
			script: func(tr *fakeTransport, _ *forgetest.Forge) {
				tr.on(http.MethodGet, child, nil, childReply)
				tr.on(http.MethodPost, issuesPath+"/26/sub_issues", nil, reply(http.StatusCreated, "{}"))
				tr.on(http.MethodGet, issuesPath+"/26/sub_issues", subList, reply(http.StatusOK, `[{"number":27}]`))
			},
			applyReqs:  []string{"GET " + child, "POST " + issuesPath + "/26/sub_issues"},
			verifyReqs: []string{"GET " + issuesPath + "/26/sub_issues"},
		},
		{
			name: "unlink-sub-issue", op: unlink,
			script: func(tr *fakeTransport, _ *forgetest.Forge) {
				tr.on(http.MethodGet, child, nil, childReply)
				tr.on(http.MethodDelete, issuesPath+"/26/sub_issue", nil, reply(http.StatusOK, "{}"))
				tr.on(http.MethodGet, issuesPath+"/26/sub_issues", subList, reply(http.StatusOK, `[]`))
			},
			applyReqs:  []string{"GET " + child, "DELETE " + issuesPath + "/26/sub_issue"},
			verifyReqs: []string{"GET " + issuesPath + "/26/sub_issues"},
		},
		{
			name: "start-check", op: startOp(),
			script: func(tr *fakeTransport, _ *forgetest.Forge) {
				tr.on(http.MethodGet, pullsPath, pullQuery(), reply(http.StatusOK, `[]`), replyJSON(t, http.StatusOK, []any{pullJSON(5, "open", headSHA)}))
				tr.on(http.MethodPost, pullsPath, nil, replyJSON(t, http.StatusCreated, pullJSON(5, "open", headSHA)))
			},
			applyReqs:  []string{"GET " + pullsPath, "POST " + pullsPath},
			verifyReqs: []string{"GET " + pullsPath},
		},
		{
			name: "retry-check", op: requestOp(forge.OpRetryCheck, 5), sent: &forge.Sent{},
			script: func(tr *fakeTransport, _ *forgetest.Forge) {
				scriptRequest(t, tr, 5, runSpec{id: 11, status: "completed", conclusion: "failure", attempt: 2})
				tr.on(http.MethodPost, runPath(11)+"/rerun-failed-jobs", nil, reply(http.StatusCreated, "{}"))
			},
			applyReqs:  []string{"GET " + pullPath(5), "GET " + runsPath, "GET " + runPath(11), "POST " + runPath(11) + "/rerun-failed-jobs"},
			verifyReqs: []string{"GET " + pullPath(5), "GET " + runsPath, "GET " + runPath(11)},
		},
		{
			name: "retry-branch-check", op: tipOp(), sent: &forge.Sent{},
			script: func(tr *fakeTransport, _ *forgetest.Forge) {
				scriptRuns(t, tr, tipQuery(), runSpec{id: 11, status: "completed", conclusion: "failure", attempt: 2})
				tr.on(http.MethodPost, runPath(11)+"/rerun-failed-jobs", nil, reply(http.StatusCreated, "{}"))
			},
			applyReqs:  []string{"GET " + runsPath, "GET " + runPath(11), "POST " + runPath(11) + "/rerun-failed-jobs"},
			verifyReqs: []string{"GET " + runsPath, "GET " + runPath(11)},
		},
		{
			name: "cancel-check", op: requestOp(forge.OpCancelCheck, 5),
			script: func(tr *fakeTransport, _ *forgetest.Forge) {
				scriptRequest(t, tr, 5, runSpec{id: 12, status: "in_progress", attempt: 1})
				tr.on(http.MethodPost, runPath(12)+"/cancel", nil, reply(http.StatusAccepted, "{}"))
			},
			applyReqs:  []string{"GET " + pullPath(5), "GET " + runsPath, "GET " + runPath(12), "POST " + runPath(12) + "/cancel"},
			verifyReqs: []string{"GET " + pullPath(5), "GET " + runsPath, "GET " + runPath(12)},
		},
		{
			name: "close-check-request", op: requestOp(forge.OpCloseCheckRequest, 5),
			script: func(tr *fakeTransport, _ *forgetest.Forge) {
				tr.on(http.MethodPatch, pullPath(5), nil, replyJSON(t, http.StatusOK, pullJSON(5, "closed", headSHA)))
				tr.on(http.MethodGet, pullPath(5), nil, replyJSON(t, http.StatusOK, pullJSON(5, "closed", headSHA)))
			},
			applyReqs:  []string{"PATCH " + pullPath(5)},
			verifyReqs: []string{"GET " + pullPath(5)},
		},
		{
			name: "fast-forward", op: ffOp(),
			script: func(tr *fakeTransport, fg *forgetest.Forge) {
				tr.on(http.MethodPatch, ffRefPath, nil, replyFile(t, http.StatusOK, "q2-setup-ff"))
				fg.SetHead(testRepo, ffBranch, ffNext)
			},
			applyReqs:    []string{"PATCH " + ffRefPath},
			verifyReader: []forgetest.Method{forgetest.MethodHead},
		},
		{
			name: "delete-branch", op: deleteOp(),
			script: func(tr *fakeTransport, _ *forgetest.Forge) {
				tr.on(http.MethodDelete, delRefPath, nil, reply(http.StatusNoContent, ""))
			},
			applyReqs:    []string{"DELETE " + delRefPath},
			verifyReader: []forgetest.Method{forgetest.MethodHead},
		},
	}
	if len(cases) != 12 {
		t.Fatalf("%d cases, want one per kind", len(cases))
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w, tr, fg := newDispatchWriter(t)
			tc.script(tr, fg)

			if _, err := w.Apply(ctx, testRepo, tc.op); err != nil {
				t.Fatalf("Apply: %v", err)
			}
			got := requestKeys(tr, 0)
			for _, want := range tc.applyReqs {
				if !slices.Contains(got, want) {
					t.Errorf("Apply requests = %v, missing %s", got, want)
				}
			}

			skip, skipReads := len(tr.recorded()), len(fg.Calls())
			if _, err := w.Verify(ctx, testRepo, tc.op, tc.sent); err != nil {
				t.Fatalf("Verify: %v", err)
			}
			got = requestKeys(tr, skip)
			for _, want := range tc.verifyReqs {
				if !slices.Contains(got, want) {
					t.Errorf("Verify requests = %v, missing %s", got, want)
				}
			}
			reads := readerCalls(fg, skipReads)
			for _, want := range tc.verifyReader {
				if !slices.Contains(reads, want) {
					t.Errorf("Verify reader calls = %v, missing %s", reads, want)
				}
			}
			if len(tc.verifyReader) == 0 && len(reads) != 0 {
				t.Errorf("Verify reader calls = %v, want none", reads)
			}
		})
	}
}

// TestInvalidOpSendsNothing checks that an op failing Validate, a bad
// repository path, a non-numeric ref and a bad branch or head give ErrInvalid
// and reach neither the transport nor the reader.
func TestInvalidOpSendsNothing(t *testing.T) {
	ctx := context.Background()
	bad := external.IssueRef{Ref: "abc"}
	cases := []struct {
		name string
		repo forge.Repo
		op   forge.Op
	}{
		{"missing field", testRepo, forge.Op{Kind: forge.OpOpenIssue, Item: testItem}},
		{"unused field", testRepo, forge.Op{Kind: forge.OpDeleteBranch, Branch: delBranch, Title: "x"}},
		{"unknown kind", testRepo, forge.Op{Kind: "merge"}},
		{"no slash in repository", forge.Repo{Path: "probe-repo"}, deleteOp()},
		{"empty repository", forge.Repo{}, openOp()},
		{"close-issue ref", testRepo, forge.Op{Kind: forge.OpCloseIssue, Issue: bad, Reason: external.CloseCompleted}},
		{"reopen-issue ref", testRepo, forge.Op{Kind: forge.OpReopenIssue, Issue: bad}},
		{"link parent ref", testRepo, forge.Op{Kind: forge.OpLinkSubIssue, Parent: bad, Child: external.IssueRef{Ref: "27"}}},
		{"unlink child ref", testRepo, forge.Op{Kind: forge.OpUnlinkSubIssue, Parent: external.IssueRef{Ref: "26"}, Child: bad}},
		{"retry request ref", testRepo, forge.Op{Kind: forge.OpRetryCheck, Request: external.CheckRequestRef{Ref: "abc"}}},
		{"cancel request ref", testRepo, forge.Op{Kind: forge.OpCancelCheck, Request: external.CheckRequestRef{Ref: "-1"}}},
		{"close request ref", testRepo, forge.Op{Kind: forge.OpCloseCheckRequest, Request: external.CheckRequestRef{Ref: "5x"}}},
		{"retry-branch head", testRepo, forge.Op{Kind: forge.OpRetryBranchCheck, Branch: targetName, Head: "HEAD"}},
		{"retry-branch segment", testRepo, forge.Op{Kind: forge.OpRetryBranchCheck, Branch: "main/../x", Head: headSHA}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w, tr, fg := newDispatchWriter(t)
			if _, err := w.Apply(ctx, tc.repo, tc.op); !errors.Is(err, external.ErrInvalid) {
				t.Errorf("Apply err = %v, want ErrInvalid", err)
			}
			if _, err := w.Verify(ctx, tc.repo, tc.op, &forge.Sent{At: t0.Add(-time.Minute)}); !errors.Is(err, external.ErrInvalid) {
				t.Errorf("Verify err = %v, want ErrInvalid", err)
			}
			if calls := tr.recorded(); len(calls) != 0 {
				t.Errorf("transport calls = %v", calls)
			}
			if calls := fg.Calls(); len(calls) != 0 {
				t.Errorf("reader calls = %v", calls)
			}
		})
	}
}
