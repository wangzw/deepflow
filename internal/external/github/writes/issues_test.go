package writes

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const testItem ids.ItemID = "01234567-89ab-7def-8123-456789abcdef"

var (
	testRepo = forge.Repo{Path: "probe-owner/probe-repo"}
	t0       = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
)

const issuesPath = "/repos/probe-owner/probe-repo/issues"

// stubReader is a forge.Reader that answers ListIssues from a script of pages
// and records the queries; every other method panics through the nil
// embedded Reader.
type stubReader struct {
	forge.Reader
	mu    sync.Mutex
	pages []forge.IssuePage
	calls []forge.ListQuery
}

func (s *stubReader) ListIssues(_ context.Context, _ forge.Repo, q forge.ListQuery) (forge.IssuePage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, q)
	if q.Page < 1 || q.Page > len(s.pages) {
		return forge.IssuePage{}, nil
	}
	return s.pages[q.Page-1], nil
}

func (s *stubReader) queries() []forge.ListQuery {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]forge.ListQuery(nil), s.calls...)
}

func issue(n string, open bool, created time.Duration) forge.Issue {
	return forge.Issue{Ref: external.IssueRef{Ref: n}, Item: testItem, Open: open, Created: t0.Add(created)}
}

func newIssueWriter(t *testing.T, pages ...forge.IssuePage) (*Writer, *fakeTransport, *stubReader, *clocktest.Manual) {
	t.Helper()
	tr := newFakeTransport(t)
	rd := &stubReader{pages: pages}
	c := clocktest.New(t0)
	return New(tr, rd, c), tr, rd, c
}

func openOp() forge.Op {
	return forge.Op{Kind: forge.OpOpenIssue, Item: testItem, Title: "title", Body: "text"}
}

func TestOpenIssueMarker(t *testing.T) {
	w, tr, _, _ := newIssueWriter(t)
	tr.on(http.MethodPost, issuesPath, nil, replyFile(t, http.StatusCreated, "q3-lag-t1-create"))
	out, err := applyIssue(w, context.Background(), testRepo, openOp())
	if err != nil {
		t.Fatal(err)
	}
	want := external.IssueRef{Ref: "2", URL: "https://github.com/probe-owner/probe-repo/issues/2"}
	if out.Issue != want {
		t.Errorf("issue = %+v, want %+v", out.Issue, want)
	}
	obj := tr.writes()[0].object(t)
	if obj["title"] != "title" || obj["body"] != "text\n\n<!-- deepflow-item: "+string(testItem)+" -->" {
		t.Errorf("payload = %v", obj)
	}
	if !strings.HasSuffix(obj["body"].(string), markerLine(testItem)) {
		t.Errorf("body does not end with the marker line: %v", obj["body"])
	}
}

// waitForTimer blocks until the manual clock has an armed timer.
func waitForTimer(t *testing.T, c *clocktest.Manual) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for c.Waiters() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no timer armed")
		}
		time.Sleep(time.Millisecond)
	}
}

type verifyResult struct {
	v   forge.Verdict
	err error
}

func TestFindByMarkerWaitsFifteenSeconds(t *testing.T) {
	w, _, rd, c := newIssueWriter(t, forge.IssuePage{Issues: []forge.Issue{issue("7", true, 0)}})
	sent := &forge.Sent{At: t0}
	c.Advance(3 * time.Second)

	done := make(chan verifyResult, 1)
	go func() {
		v, err := verifyIssue(w, context.Background(), testRepo, openOp(), sent)
		done <- verifyResult{v, err}
	}()
	waitForTimer(t, c)
	if n := len(rd.queries()); n != 0 {
		t.Fatalf("%d list calls before the 15 s point", n)
	}
	c.Advance(11 * time.Second)
	time.Sleep(20 * time.Millisecond)
	if n := len(rd.queries()); n != 0 {
		t.Fatalf("%d list calls at 14 s", n)
	}
	c.Advance(time.Second)
	r := <-done
	if r.err != nil || !r.v.Applied || r.v.Outcome.Issue.Ref != "7" {
		t.Fatalf("verdict = %+v, %v", r.v, r.err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	c2 := clocktest.New(t0)
	w2 := New(newFakeTransport(t), rd, c2)
	before := len(rd.queries())
	go func() {
		_, err := verifyIssue(w2, ctx, testRepo, openOp(), sent)
		done <- verifyResult{err: err}
	}()
	waitForTimer(t, c2)
	cancel()
	if r := <-done; !errors.Is(r.err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", r.err)
	}
	if len(rd.queries()) != before {
		t.Error("listed after the context ended")
	}

	c.Advance(20 * time.Second)
	if v, err := verifyIssue(w, context.Background(), testRepo, openOp(), sent); err != nil || !v.Applied {
		t.Errorf("verify at 20 s after the send = %+v, %v", v, err)
	}
	if c.Waiters() != 0 {
		t.Error("a timer is still armed")
	}
}

func TestFindByMarkerLooksBackFiveMinutes(t *testing.T) {
	w, _, rd, c := newIssueWriter(t,
		forge.IssuePage{Full: true},
		forge.IssuePage{Full: true},
		forge.IssuePage{Issues: []forge.Issue{issue("3", true, 0)}},
	)
	c.Advance(time.Minute)
	v, err := verifyIssue(w, context.Background(), testRepo, openOp(), &forge.Sent{At: t0})
	if err != nil || !v.Applied {
		t.Fatalf("verdict = %+v, %v", v, err)
	}
	qs := rd.queries()
	if len(qs) != 3 {
		t.Fatalf("%d list calls, want 3", len(qs))
	}
	for i, q := range qs {
		if q.Page != i+1 || !q.Fresh || !q.Since.Equal(t0.Add(-5*time.Minute)) {
			t.Errorf("call %d = %+v", i, q)
		}
	}
}

func TestDuplicateMarkersKeepEarliest(t *testing.T) {
	w, tr, _, c := newIssueWriter(t, forge.IssuePage{Issues: []forge.Issue{
		issue("5", true, time.Second),
		issue("4", true, 0),
		issue("3", true, 0),
		issue("9", false, 2*time.Second),
	}})
	c.Advance(time.Minute)
	tr.on(http.MethodPatch, issuesPath+"/4", nil, reply(http.StatusOK, "{}"))
	tr.on(http.MethodPatch, issuesPath+"/5", nil, reply(http.StatusOK, "{}"))
	v, err := verifyIssue(w, context.Background(), testRepo, openOp(), &forge.Sent{At: t0})
	if err != nil || !v.Applied || v.Outcome.Issue.Ref != "3" {
		t.Fatalf("verdict = %+v, %v", v, err)
	}
	ws := tr.writes()
	if len(ws) != 2 {
		t.Fatalf("writes = %+v", ws)
	}
	for _, c := range ws {
		if c.path != issuesPath+"/4" && c.path != issuesPath+"/5" {
			t.Errorf("unexpected write to %s", c.path)
		}
		obj := c.object(t)
		if obj["state"] != "closed" || obj["state_reason"] != "not_planned" {
			t.Errorf("payload = %v", obj)
		}
	}

	t.Run("failed close is returned", func(t *testing.T) {
		w, tr, _, c := newIssueWriter(t, forge.IssuePage{Issues: []forge.Issue{issue("3", true, 0), issue("4", true, time.Second)}})
		c.Advance(time.Minute)
		tr.on(http.MethodPatch, issuesPath+"/4", nil, failure(0, external.ErrUnknown))
		if _, err := verifyIssue(w, context.Background(), testRepo, openOp(), &forge.Sent{At: t0}); !errors.Is(err, external.ErrUnknown) {
			t.Errorf("err = %v, want ErrUnknown", err)
		}
	})
	t.Run("not found is ignored", func(t *testing.T) {
		w, tr, _, c := newIssueWriter(t, forge.IssuePage{Issues: []forge.Issue{issue("3", true, 0), issue("4", true, time.Second)}})
		c.Advance(time.Minute)
		tr.on(http.MethodPatch, issuesPath+"/4", nil, notFound())
		if v, err := verifyIssue(w, context.Background(), testRepo, openOp(), &forge.Sent{At: t0}); err != nil || !v.Applied {
			t.Errorf("verdict = %+v, %v", v, err)
		}
	})
}

func TestFindByMarkerNotFound(t *testing.T) {
	w, tr, rd, c := newIssueWriter(t, forge.IssuePage{})
	c.Advance(time.Minute)
	v, err := verifyIssue(w, context.Background(), testRepo, openOp(), &forge.Sent{At: t0})
	if err != nil || v.Applied || v.Outcome.Issue != (external.IssueRef{}) {
		t.Errorf("verdict = %+v, %v", v, err)
	}
	if len(rd.queries()) != 1 || len(tr.recorded()) != 0 {
		t.Errorf("reader calls %d, transport calls %d", len(rd.queries()), len(tr.recorded()))
	}
}

func TestOpenIssueVerifyBeforeSend(t *testing.T) {
	w, tr, rd, _ := newIssueWriter(t)
	v, err := verifyIssue(w, context.Background(), testRepo, openOp(), nil)
	if err != nil || v.Applied {
		t.Errorf("verdict = %+v, %v", v, err)
	}
	if len(rd.queries()) != 0 || len(tr.recorded()) != 0 {
		t.Error("a call was made")
	}
}

func closeOp(reason external.CloseReason) forge.Op {
	return forge.Op{Kind: forge.OpCloseIssue, Issue: external.IssueRef{Ref: "2"}, Reason: reason}
}

func TestCloseReason(t *testing.T) {
	for reason, want := range map[external.CloseReason]string{
		external.CloseCompleted:  "completed",
		external.CloseNotPlanned: "not_planned",
	} {
		w, tr, _, _ := newIssueWriter(t)
		tr.on(http.MethodPatch, issuesPath+"/2", nil, replyFile(t, http.StatusOK, "q3-state-t1-close"))
		if _, err := applyIssue(w, context.Background(), testRepo, closeOp(reason)); err != nil {
			t.Fatal(err)
		}
		obj := tr.writes()[0].object(t)
		if obj["state"] != "closed" || obj["state_reason"] != want {
			t.Errorf("%s: payload = %v", reason, obj)
		}
	}

	w, tr, _, _ := newIssueWriter(t)
	tr.on(http.MethodGet, issuesPath+"/2", nil, replyFile(t, http.StatusOK, "q3-state-t1-close"))
	for reason, applied := range map[external.CloseReason]bool{external.CloseCompleted: true, external.CloseNotPlanned: false} {
		v, err := verifyIssue(w, context.Background(), testRepo, closeOp(reason), nil)
		if err != nil || v.Applied != applied {
			t.Errorf("verify %s = %+v, %v; want applied %v", reason, v, err, applied)
		}
	}

	if _, err := applyIssue(w, context.Background(), testRepo, closeOp("bogus")); !errors.Is(err, external.ErrInvalid) {
		t.Errorf("bogus reason: err = %v", err)
	}
}

func TestReopenIssue(t *testing.T) {
	w, tr, _, _ := newIssueWriter(t)
	op := forge.Op{Kind: forge.OpReopenIssue, Issue: external.IssueRef{Ref: "2"}}
	tr.on(http.MethodPatch, issuesPath+"/2", nil, reply(http.StatusOK, "{}"))
	if _, err := applyIssue(w, context.Background(), testRepo, op); err != nil {
		t.Fatal(err)
	}
	obj := tr.writes()[0].object(t)
	if obj["state"] != "open" || len(obj) != 1 {
		t.Errorf("payload = %v", obj)
	}
	tr.on(http.MethodGet, issuesPath+"/2", nil, reply(http.StatusOK, `{"number":2,"state":"open"}`))
	if v, err := verifyIssue(w, context.Background(), testRepo, op, nil); err != nil || !v.Applied {
		t.Errorf("verdict = %+v, %v", v, err)
	}
}

func TestSubIssue(t *testing.T) {
	ctx := context.Background()
	list := values("page", "1", "per_page", "100")
	child := issuesPath + "/27"
	link := forge.Op{Kind: forge.OpLinkSubIssue, Parent: external.IssueRef{Ref: "26"}, Child: external.IssueRef{Ref: "27"}}
	unlink := link
	unlink.Kind = forge.OpUnlinkSubIssue

	w, tr, _, _ := newIssueWriter(t)
	tr.on(http.MethodGet, child, nil, reply(http.StatusOK, `{"id":7424070059,"number":27}`))
	tr.on(http.MethodPost, issuesPath+"/26/sub_issues", nil, reply(http.StatusCreated, "{}"))
	if _, err := applyIssue(w, ctx, testRepo, link); err != nil {
		t.Fatal(err)
	}
	if obj := tr.writes()[0].object(t); obj["sub_issue_id"] != json.Number("7424070059") || len(obj) != 1 {
		t.Errorf("link payload = %v", obj)
	}

	tr.on(http.MethodPost, issuesPath+"/26/sub_issues", nil, refusal(http.StatusUnprocessableEntity, "Validation Failed"))
	tr.on(http.MethodGet, issuesPath+"/26/sub_issues", list, replyFile(t, http.StatusOK, "q3-subissue-list"))
	tr.on(http.MethodPost, issuesPath+"/26/sub_issues", nil, refusal(http.StatusUnprocessableEntity, "Validation Failed"))
	if _, err := applyIssue(w, ctx, testRepo, link); err != nil {
		t.Errorf("refusal while linked: %v", err)
	}
	if v, err := verifyIssue(w, ctx, testRepo, link, nil); err != nil || !v.Applied {
		t.Errorf("verify link = %+v, %v", v, err)
	}
	if v, err := verifyIssue(w, ctx, testRepo, unlink, nil); err != nil || v.Applied {
		t.Errorf("verify unlink = %+v, %v", v, err)
	}

	w, tr, _, _ = newIssueWriter(t)
	tr.on(http.MethodGet, child, nil, reply(http.StatusOK, `{"id":7424070059,"number":27}`))
	tr.on(http.MethodPost, issuesPath+"/26/sub_issues", nil, refusal(http.StatusUnprocessableEntity, "Validation Failed"))
	tr.on(http.MethodGet, issuesPath+"/26/sub_issues", list, reply(http.StatusOK, "[]"))
	if _, err := applyIssue(w, ctx, testRepo, link); !errors.Is(err, external.ErrRejected) {
		t.Errorf("refusal while not linked: err = %v", err)
	}

	tr.on(http.MethodDelete, issuesPath+"/26/sub_issue", nil, reply(http.StatusOK, "{}"), refusal(http.StatusUnprocessableEntity, "Validation Failed"))
	if _, err := applyIssue(w, ctx, testRepo, unlink); err != nil {
		t.Fatal(err)
	}
	var dels []fakeCall
	for _, c := range tr.writes() {
		if c.method == http.MethodDelete {
			dels = append(dels, c)
		}
	}
	if obj := dels[0].object(t); obj["sub_issue_id"] != json.Number("7424070059") || len(obj) != 1 {
		t.Errorf("unlink payload = %v", obj)
	}
	if _, err := applyIssue(w, ctx, testRepo, unlink); err != nil {
		t.Errorf("refusal while not linked: %v", err)
	}
	if v, err := verifyIssue(w, ctx, testRepo, unlink, nil); err != nil || !v.Applied {
		t.Errorf("verify unlink = %+v, %v", v, err)
	}
}

func TestVerifyIssueStates(t *testing.T) {
	ctx := context.Background()
	ref := external.IssueRef{Ref: "2"}
	w, tr, _, _ := newIssueWriter(t)
	tr.on(http.MethodGet, issuesPath+"/2", nil, reply(http.StatusOK, `{"number":2,"state":"closed","state_reason":"not_planned"}`))
	tr.on(http.MethodGet, issuesPath+"/8", nil, reply(http.StatusOK, `{"number":8,"state":"closed","state_reason":"duplicate"}`))
	tr.on(http.MethodGet, issuesPath+"/9", nil, reply(http.StatusOK, `{"number":9,"state":"open"}`))
	tr.on(http.MethodGet, issuesPath+"/10", nil, notFound())

	cases := []struct {
		name string
		op   forge.Op
		want bool
	}{
		{"closed not planned", forge.Op{Kind: forge.OpCloseIssue, Issue: ref, Reason: external.CloseNotPlanned}, true},
		{"closed duplicate is not planned", forge.Op{Kind: forge.OpCloseIssue, Issue: external.IssueRef{Ref: "8"}, Reason: external.CloseNotPlanned}, true},
		{"closed other reason", forge.Op{Kind: forge.OpCloseIssue, Issue: ref, Reason: external.CloseCompleted}, false},
		{"close of an open issue", forge.Op{Kind: forge.OpCloseIssue, Issue: external.IssueRef{Ref: "9"}, Reason: external.CloseCompleted}, false},
		{"reopen of a closed issue", forge.Op{Kind: forge.OpReopenIssue, Issue: ref}, false},
		{"reopen of an open issue", forge.Op{Kind: forge.OpReopenIssue, Issue: external.IssueRef{Ref: "9"}}, true},
	}
	for _, tc := range cases {
		v, err := verifyIssue(w, ctx, testRepo, tc.op, nil)
		if err != nil || v.Applied != tc.want {
			t.Errorf("%s: %+v, %v; want applied %v", tc.name, v, err, tc.want)
		}
	}

	missing := external.IssueRef{Ref: "10"}
	for _, op := range []forge.Op{
		{Kind: forge.OpCloseIssue, Issue: missing, Reason: external.CloseCompleted},
		{Kind: forge.OpReopenIssue, Issue: missing},
	} {
		if _, err := verifyIssue(w, ctx, testRepo, op, nil); !errors.Is(err, external.ErrNotFound) {
			t.Errorf("%s: err = %v, want ErrNotFound", op.Kind, err)
		}
	}
	tr.on(http.MethodGet, issuesPath+"/10/sub_issues", values("page", "1", "per_page", "100"), notFound())
	link := forge.Op{Kind: forge.OpLinkSubIssue, Parent: missing, Child: ref}
	if _, err := verifyIssue(w, ctx, testRepo, link, nil); !errors.Is(err, external.ErrNotFound) {
		t.Errorf("link of a missing parent: err = %v", err)
	}
}

// applyIssue and verifyIssue stand in for the dispatch of Writer until it
// exists: they call the issue kind's method directly.
func applyIssue(w *Writer, ctx context.Context, repo forge.Repo, op forge.Op) (forge.Outcome, error) {
	switch op.Kind {
	case forge.OpOpenIssue:
		return w.applyOpenIssue(ctx, repo, op)
	case forge.OpCloseIssue:
		return w.applyCloseIssue(ctx, repo, op)
	case forge.OpReopenIssue:
		return w.applyReopenIssue(ctx, repo, op)
	case forge.OpLinkSubIssue:
		return w.applyLinkSubIssue(ctx, repo, op)
	case forge.OpUnlinkSubIssue:
		return w.applyUnlinkSubIssue(ctx, repo, op)
	}
	panic("not an issue kind: " + string(op.Kind))
}

func verifyIssue(w *Writer, ctx context.Context, repo forge.Repo, op forge.Op, sent *forge.Sent) (forge.Verdict, error) {
	switch op.Kind {
	case forge.OpOpenIssue:
		return w.verifyOpenIssue(ctx, repo, op, sent)
	case forge.OpCloseIssue:
		return w.verifyCloseIssue(ctx, repo, op)
	case forge.OpReopenIssue:
		return w.verifyReopenIssue(ctx, repo, op)
	case forge.OpLinkSubIssue:
		return w.verifyLinkSubIssue(ctx, repo, op)
	case forge.OpUnlinkSubIssue:
		return w.verifyUnlinkSubIssue(ctx, repo, op)
	}
	panic("not an issue kind: " + string(op.Kind))
}
