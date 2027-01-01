package forgetest_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
)

var (
	_ forge.Forge       = (*forgetest.Forge)(nil)
	_ forge.TokenSource = (*forgetest.TokenSource)(nil)
	_ forge.Gate        = (*forgetest.Gate)(nil)
)

var (
	t0   = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	repo = forge.Repo{Path: "acme/app"}
)

func newForge() (*forgetest.Forge, *clocktest.Manual) {
	c := clocktest.New(t0)
	f := forgetest.NewForge("https://forge.test", c)
	f.AddRepo("https://forge.test/acme/app.git", forge.RepoInfo{ID: "1", Path: "acme/app", DefaultBranch: "main"})
	return f, c
}

func TestDoublesSatisfy(t *testing.T) {
	f, _ := newForge()
	ctx := context.Background()
	if f.URL() != "https://forge.test" {
		t.Fatalf("URL = %q", f.URL())
	}
	info, err := f.ReadRepo(ctx, repo)
	if err != nil || info.DefaultBranch != "main" {
		t.Fatalf("ReadRepo = %+v, %v", info, err)
	}
	if _, err := f.ReadRepo(ctx, forge.Repo{Path: "no/such"}); !errors.Is(err, external.ErrNotFound) {
		t.Fatalf("ReadRepo unknown = %v", err)
	}
	ts := forgetest.NewTokenSource()
	ts.SetToken(f.URL(), "fake-abc", nil)
	if tok, err := ts.Token(ctx, f.URL()); err != nil || tok != "fake-abc" {
		t.Fatalf("Token = %q, %v", tok, err)
	}
	g := forgetest.NewGate()
	if err := g.Admit(ctx, f.URL()); err != nil {
		t.Fatal(err)
	}
	if !f.ValidToken("fake-abc") || f.ValidToken("other") {
		t.Fatal("ValidToken")
	}
}

func TestFakeForgeRecognize(t *testing.T) {
	f, _ := newForge()
	for _, remote := range []string{
		"https://forge.test/acme/app.git",
		"https://user:secret@forge.test/acme/app",
		"ssh://git@forge.test/acme/app.git",
		"git@forge.test:acme/app.git",
	} {
		r, ok := f.Recognize(remote)
		if !ok || r.Path != "acme/app" {
			t.Errorf("Recognize(%q) = %+v, %v", remote, r, ok)
		}
	}
	for _, remote := range []string{
		"https://other.test/acme/app.git",
		"git@other.test:acme/app.git",
		"ssh://git@other.test/acme/app",
		"/local/path",
		"https://forge.test/",
	} {
		if r, ok := f.Recognize(remote); ok {
			t.Errorf("Recognize(%q) = %+v, want refused", remote, r)
		}
	}
	for remote, want := range map[string]string{
		"git@forge.test:owner/re@po.git":   "owner/re@po",
		"forge.test:owner/re@po":           "owner/re@po",
		"ssh://git@forge.test/owner/re@po": "owner/re@po",
	} {
		r, ok := f.Recognize(remote)
		if !ok || r.Path != want {
			t.Errorf("Recognize(%q) = %+v, %v; want %q", remote, r, ok, want)
		}
	}
}

func TestFakeForgeListOrderAndPaging(t *testing.T) {
	f, c := newForge()
	ctx := context.Background()
	f.SetPageSize(2)
	var refs []external.IssueRef
	for i := 0; i < 3; i++ {
		c.Advance(time.Minute)
		refs = append(refs, f.AddIssue(repo, forge.Issue{Open: true}).Ref)
	}
	// The oldest issue is touched last, so it sorts last.
	c.Advance(time.Minute)
	f.CloseIssueOutside(repo, refs[0], external.CloseCompleted)

	p1, err := f.ListIssues(ctx, repo, forge.ListQuery{Since: t0, Page: 1})
	if err != nil || !p1.Full || len(p1.Issues) != 2 || p1.Issues[0].Ref != refs[1] || p1.Issues[1].Ref != refs[2] ||
		!p1.Latest.Equal(p1.Issues[1].Updated) {
		t.Fatalf("page 1 = %+v, %v", p1, err)
	}
	p2, err := f.ListIssues(ctx, repo, forge.ListQuery{Since: t0, Page: 2})
	if err != nil || p2.Full || len(p2.Issues) != 1 || p2.Issues[0].Ref != refs[0] || p2.Issues[0].Open ||
		!p2.Latest.Equal(p2.Issues[0].Updated) {
		t.Fatalf("page 2 = %+v, %v", p2, err)
	}
	// Since is inclusive.
	since := t0.Add(3 * time.Minute)
	p, err := f.ListIssues(ctx, repo, forge.ListQuery{Since: since, Page: 1})
	if err != nil || len(p.Issues) != 2 || p.Issues[0].Ref != refs[2] {
		t.Fatalf("since page = %+v, %v", p, err)
	}

	cm := f.AddComment(repo, refs[1], "alice")
	cp, err := f.ListComments(ctx, repo, forge.ListQuery{Since: t0, Page: 1})
	if err != nil || len(cp.Comments) != 1 || cp.Comments[0].ID != cm.ID || cp.Comments[0].Issue != refs[1] ||
		!cp.Latest.Equal(cp.Comments[0].Updated) {
		t.Fatalf("comments = %+v, %v", cp, err)
	}
}

func TestFakeForgeNotModified(t *testing.T) {
	f, c := newForge()
	ctx := context.Background()
	f.AddIssue(repo, forge.Issue{Open: true})
	q := forge.ListQuery{Since: t0, Page: 1}

	first, _ := f.ListIssues(ctx, repo, q)
	if first.NotModified || len(first.Issues) != 1 {
		t.Fatalf("first = %+v", first)
	}
	again, _ := f.ListIssues(ctx, repo, q)
	if !again.NotModified || len(again.Issues) != 1 || again.Issues[0] != first.Issues[0] {
		t.Fatalf("repeat = %+v, want the first page, not modified", again)
	}
	fresh, _ := f.ListIssues(ctx, repo, forge.ListQuery{Since: t0, Page: 1, Fresh: true})
	if fresh.NotModified || len(fresh.Issues) != 1 {
		t.Fatalf("fresh = %+v", fresh)
	}
	again, _ = f.ListIssues(ctx, repo, q)
	if again.NotModified {
		t.Fatal("a Fresh query in between must not make the next plain one not modified against itself")
	}
	repeat, _ := f.ListIssues(ctx, repo, q)
	if !repeat.NotModified {
		t.Fatal("identical repeat after a plain query must be not modified")
	}
	c.Advance(time.Second)
	f.AddIssue(repo, forge.Issue{Open: true})
	changed, _ := f.ListIssues(ctx, repo, q)
	if changed.NotModified || len(changed.Issues) != 2 {
		t.Fatalf("after change = %+v", changed)
	}
}

func TestFakeForgeListDelay(t *testing.T) {
	f, c := newForge()
	ctx := context.Background()
	f.SetListDelay(10 * time.Second)
	f.AddIssue(repo, forge.Issue{Open: true})
	q := forge.ListQuery{Since: t0, Page: 1, Fresh: true}
	p, _ := f.ListIssues(ctx, repo, q)
	if len(p.Issues) != 0 {
		t.Fatalf("young issue listed: %+v", p)
	}
	c.Advance(10 * time.Second)
	p, _ = f.ListIssues(ctx, repo, q)
	if len(p.Issues) != 1 {
		t.Fatalf("issue missing after the delay: %+v", p)
	}
	// Visibility changing between two identical plain queries is a change.
	f.SetListDelay(time.Minute)
	f.AddIssue(repo, forge.Issue{Open: true})
	plain := forge.ListQuery{Since: t0, Page: 1}
	a, _ := f.ListIssues(ctx, repo, plain)
	c.Advance(time.Minute)
	b, _ := f.ListIssues(ctx, repo, plain)
	if b.NotModified || len(b.Issues) != 2 || len(a.Issues) == len(b.Issues) {
		t.Fatalf("a = %+v, b = %+v", a, b)
	}
}

func TestFakeForgeApplyThenVerify(t *testing.T) {
	ctx := context.Background()
	item := ids.ItemID("item-1")

	type setup struct {
		f    *forgetest.Forge
		c    *clocktest.Manual
		op   forge.Op
		sent *forge.Sent
	}
	prepare := func() (*forgetest.Forge, *clocktest.Manual) {
		f, c := newForge()
		f.SetHead(repo, "main", "c1")
		f.SetHead(repo, "feature", "f1")
		return f, c
	}
	apply := func(t *testing.T, s *setup) forge.Outcome {
		t.Helper()
		out, err := s.f.Apply(ctx, repo, s.op)
		if err != nil {
			t.Fatalf("Apply: %v", err)
		}
		return out
	}

	tests := []struct {
		name string
		// init returns the op and prepares prerequisites.
		init func(f *forgetest.Forge) forge.Op
	}{
		{"open-issue", func(f *forgetest.Forge) forge.Op {
			return forge.Op{Kind: forge.OpOpenIssue, Item: item, Title: "t"}
		}},
		{"close-issue", func(f *forgetest.Forge) forge.Op {
			is := f.AddIssue(repo, forge.Issue{Open: true})
			return forge.Op{Kind: forge.OpCloseIssue, Issue: is.Ref, Reason: external.CloseCompleted}
		}},
		{"reopen-issue", func(f *forgetest.Forge) forge.Op {
			is := f.AddIssue(repo, forge.Issue{Open: false, CloseReason: external.CloseCompleted})
			return forge.Op{Kind: forge.OpReopenIssue, Issue: is.Ref}
		}},
		{"link-sub-issue", func(f *forgetest.Forge) forge.Op {
			p, c := f.AddIssue(repo, forge.Issue{Open: true}), f.AddIssue(repo, forge.Issue{Open: true})
			return forge.Op{Kind: forge.OpLinkSubIssue, Parent: p.Ref, Child: c.Ref}
		}},
		{"unlink-sub-issue", func(f *forgetest.Forge) forge.Op {
			p, c := f.AddIssue(repo, forge.Issue{Open: true}), f.AddIssue(repo, forge.Issue{Open: true})
			if _, err := f.Apply(ctx, repo, forge.Op{Kind: forge.OpLinkSubIssue, Parent: p.Ref, Child: c.Ref}); err != nil {
				t.Fatal(err)
			}
			return forge.Op{Kind: forge.OpUnlinkSubIssue, Parent: p.Ref, Child: c.Ref}
		}},
		{"start-check", func(f *forgetest.Forge) forge.Op {
			return forge.Op{Kind: forge.OpStartCheck, Branch: "feature", Target: "main", Head: "f1"}
		}},
		{"retry-check", func(f *forgetest.Forge) forge.Op {
			f.SetConclusion(repo, "f1", failedRetryable())
			out, err := f.Apply(ctx, repo, forge.Op{Kind: forge.OpStartCheck, Branch: "feature", Target: "main", Head: "f1"})
			if err != nil {
				t.Fatal(err)
			}
			return forge.Op{Kind: forge.OpRetryCheck, Request: out.Request}
		}},
		{"cancel-check", func(f *forgetest.Forge) forge.Op {
			out, _ := f.Apply(ctx, repo, forge.Op{Kind: forge.OpStartCheck, Branch: "feature", Target: "main", Head: "f1"})
			return forge.Op{Kind: forge.OpCancelCheck, Request: out.Request}
		}},
		{"close-check-request", func(f *forgetest.Forge) forge.Op {
			out, _ := f.Apply(ctx, repo, forge.Op{Kind: forge.OpStartCheck, Branch: "feature", Target: "main", Head: "f1"})
			return forge.Op{Kind: forge.OpCloseCheckRequest, Request: out.Request}
		}},
		{"fast-forward", func(f *forgetest.Forge) forge.Op {
			return forge.Op{Kind: forge.OpFastForward, Branch: "main", Expected: "c1", Next: "c2"}
		}},
		{"delete-branch", func(f *forgetest.Forge) forge.Op {
			return forge.Op{Kind: forge.OpDeleteBranch, Branch: "feature"}
		}},
	}
	if len(tests) != 11 {
		t.Fatalf("table covers %d kinds, want 11", len(tests))
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f, c := prepare()
			s := &setup{f: f, c: c}
			s.op = tc.init(f)

			before, err := f.Verify(ctx, repo, s.op, nil)
			if err != nil || before.Applied {
				t.Fatalf("verify before apply = %+v, %v; want not applied", before, err)
			}

			sentAt := c.Now()
			apply(t, s)
			s.sent = &forge.Sent{At: sentAt, Reruns: before.Reruns}
			if s.op.Kind == forge.OpOpenIssue {
				c.Advance(15 * time.Second)
			}
			after, err := f.Verify(ctx, repo, s.op, s.sent)
			if err != nil || !after.Applied {
				t.Fatalf("verify after apply = %+v, %v; want applied", after, err)
			}
			switch s.op.Kind {
			case forge.OpOpenIssue:
				if after.Outcome.Issue.Ref == "" {
					t.Error("no issue in verdict")
				}
			case forge.OpStartCheck:
				if after.Outcome.Request.Ref == "" {
					t.Error("no request in verdict")
				}
			case forge.OpFastForward:
				if after.Outcome.FastForward.Outcome != external.FastForwardSucceeded {
					t.Errorf("outcome = %q", after.Outcome.FastForward.Outcome)
				}
			case forge.OpRetryCheck:
				if after.Reruns != before.Reruns+1 {
					t.Errorf("reruns = %d, want %d", after.Reruns, before.Reruns+1)
				}
			}
		})
	}

	t.Run("fast-forward head moved", func(t *testing.T) {
		f, _ := prepare()
		op := forge.Op{Kind: forge.OpFastForward, Branch: "main", Expected: "c0", Next: "c2"}
		out, err := f.Apply(ctx, repo, op)
		if err != nil || out.FastForward.Outcome != external.FastForwardHeadMoved {
			t.Fatalf("Apply = %+v, %v", out, err)
		}
		if h, _ := f.Head(ctx, repo, "main"); h.Head != "c1" {
			t.Fatalf("head moved to %q", h.Head)
		}
		v, err := f.Verify(ctx, repo, op, &forge.Sent{})
		if err != nil || !v.Applied || v.Outcome.FastForward.Outcome != external.FastForwardHeadMoved {
			t.Fatalf("Verify = %+v, %v", v, err)
		}
	})

	t.Run("start-check mismatch", func(t *testing.T) {
		f, _ := prepare()
		if _, err := f.Apply(ctx, repo, forge.Op{Kind: forge.OpStartCheck, Branch: "feature", Target: "main", Head: "f1"}); err != nil {
			t.Fatal(err)
		}
		other := forge.Op{Kind: forge.OpStartCheck, Branch: "feature", Target: "main", Head: "f2"}
		if _, err := f.Apply(ctx, repo, other); !errors.Is(err, external.ErrMismatch) {
			t.Fatalf("Apply = %v", err)
		}
		if _, err := f.Verify(ctx, repo, other, nil); !errors.Is(err, external.ErrMismatch) {
			t.Fatalf("Verify = %v", err)
		}
	})

	t.Run("open-issue keeps the earliest", func(t *testing.T) {
		f, c := prepare()
		op := forge.Op{Kind: forge.OpOpenIssue, Item: item, Title: "t"}
		first, _ := f.Apply(ctx, repo, op)
		c.Advance(time.Second)
		second, _ := f.Apply(ctx, repo, op)
		c.Advance(15 * time.Second)
		v, err := f.Verify(ctx, repo, op, &forge.Sent{At: t0})
		if err != nil || !v.Applied || v.Outcome.Issue != first.Issue {
			t.Fatalf("Verify = %+v, %v; want %v", v, err, first.Issue)
		}
		page, _ := f.ListIssues(ctx, repo, forge.ListQuery{Since: t0, Page: 1, Fresh: true})
		for _, is := range page.Issues {
			if is.Ref == second.Issue && is.Open {
				t.Error("the later issue is still open")
			}
			if is.Ref == first.Issue && !is.Open {
				t.Error("the earliest issue was closed")
			}
		}
	})

	t.Run("open-issue waits 15 seconds on the clock", func(t *testing.T) {
		f, c := prepare()
		op := forge.Op{Kind: forge.OpOpenIssue, Item: item, Title: "t"}
		if _, err := f.Apply(ctx, repo, op); err != nil {
			t.Fatal(err)
		}
		done := make(chan forge.Verdict, 1)
		go func() {
			v, _ := f.Verify(ctx, repo, op, &forge.Sent{At: c.Now()})
			done <- v
		}()
		for c.Waiters() == 0 {
			time.Sleep(time.Millisecond)
		}
		c.Advance(14 * time.Second)
		select {
		case <-done:
			t.Fatal("Verify does not return while the wait has not ended")
		case <-time.After(50 * time.Millisecond):
		}
		c.Advance(time.Second)
		if v := <-done; !v.Applied {
			t.Fatalf("verdict = %+v", v)
		}
	})

	t.Run("invalid op", func(t *testing.T) {
		f, _ := prepare()
		if _, err := f.Apply(ctx, repo, forge.Op{Kind: forge.OpCloseIssue}); !errors.Is(err, external.ErrInvalid) {
			t.Fatalf("Apply = %v", err)
		}
	})
}

func TestFakeForgeFastForwardRefusal(t *testing.T) {
	ctx := context.Background()
	const words = "protected branch hook declined"
	setup := func() *forgetest.Forge {
		f, _ := newForge()
		f.SetHead(repo, "main", "c1")
		f.SetHead(repo, "other", "o1")
		return f
	}
	move := forge.Op{Kind: forge.OpFastForward, Branch: "main", Expected: "c1", Next: "c2"}
	head := func(t *testing.T, f *forgetest.Forge, branch string) string {
		t.Helper()
		h, err := f.Head(ctx, repo, branch)
		if err != nil {
			t.Fatal(err)
		}
		return h.Head
	}

	t.Run("refuses a move and leaves the head", func(t *testing.T) {
		f := setup()
		f.SetFastForwardRefusal(repo, "main", words)
		for i := 0; i < 2; i++ {
			out, err := f.Apply(ctx, repo, move)
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			want := external.FastForwardResult{Outcome: external.FastForwardProtectionRejected, Text: words}
			if out.FastForward != want {
				t.Fatalf("Apply #%d = %+v, want %+v", i+1, out.FastForward, want)
			}
		}
		if h := head(t, f, "main"); h != "c1" {
			t.Fatalf("head moved to %q", h)
		}
		v, err := f.Verify(ctx, repo, move, &forge.Sent{})
		if err != nil || v.Applied {
			t.Fatalf("Verify = %+v, %v; want not applied", v, err)
		}
	})

	t.Run("leaves other branches and other outcomes alone", func(t *testing.T) {
		f := setup()
		f.SetFastForwardRefusal(repo, "main", words)
		out, err := f.Apply(ctx, repo, forge.Op{Kind: forge.OpFastForward, Branch: "other", Expected: "o1", Next: "o2"})
		if err != nil || out.FastForward.Outcome != external.FastForwardSucceeded {
			t.Fatalf("other branch = %+v, %v", out, err)
		}
		out, err = f.Apply(ctx, repo, forge.Op{Kind: forge.OpFastForward, Branch: "main", Expected: "c0", Next: "c2"})
		if err != nil || out.FastForward.Outcome != external.FastForwardHeadMoved {
			t.Fatalf("stale expected = %+v, %v", out, err)
		}
	})

	t.Run("a move that already happened stays succeeded", func(t *testing.T) {
		f := setup()
		f.SetHead(repo, "main", "c2")
		f.SetFastForwardRefusal(repo, "main", words)
		out, err := f.Apply(ctx, repo, move)
		if err != nil || out.FastForward.Outcome != external.FastForwardSucceeded {
			t.Fatalf("Apply = %+v, %v", out, err)
		}
	})

	t.Run("an empty text lifts the refusal", func(t *testing.T) {
		f := setup()
		f.SetFastForwardRefusal(repo, "main", words)
		f.SetFastForwardRefusal(repo, "main", "")
		out, err := f.Apply(ctx, repo, move)
		if err != nil || out.FastForward.Outcome != external.FastForwardSucceeded {
			t.Fatalf("Apply = %+v, %v", out, err)
		}
		if h := head(t, f, "main"); h != "c2" {
			t.Fatalf("head = %q, want c2", h)
		}
	})
}

func TestFakeForgeInjectsErrors(t *testing.T) {
	f, _ := newForge()
	ctx := context.Background()
	boom := errors.New("boom")

	f.FailNext(forgetest.MethodHead, boom)
	if _, err := f.Head(ctx, repo, "main"); !errors.Is(err, boom) {
		t.Fatalf("first Head = %v", err)
	}
	if _, err := f.Head(ctx, repo, "main"); err != nil {
		t.Fatalf("second Head = %v", err)
	}

	f.FailAlways(forgetest.MethodCapacity, external.ErrRateLimited)
	for i := 0; i < 2; i++ {
		if _, err := f.Capacity(ctx, repo); !errors.Is(err, external.ErrRateLimited) {
			t.Fatalf("Capacity = %v", err)
		}
	}
	f.FailAlways(forgetest.MethodCapacity, nil)
	if _, err := f.Capacity(ctx, repo); err != nil {
		t.Fatalf("Capacity after clearing = %v", err)
	}

	f.FailNextOp(forge.OpDeleteBranch, boom)
	del := forge.Op{Kind: forge.OpDeleteBranch, Branch: "feature"}
	f.SetHead(repo, "feature", "f1")
	if _, err := f.Apply(ctx, repo, del); !errors.Is(err, boom) {
		t.Fatalf("Apply delete = %v", err)
	}
	if h, _ := f.Head(ctx, repo, "feature"); !h.Exists {
		t.Fatal("injected failure still deleted the branch")
	}
	if _, err := f.Apply(ctx, repo, forge.Op{Kind: forge.OpReopenIssue, Issue: external.IssueRef{Ref: "x"}}); !errors.Is(err, external.ErrNotFound) {
		t.Fatalf("other kind affected: %v", err)
	}
	f.FailAlwaysOp(forge.OpDeleteBranch, boom)
	if _, err := f.Verify(ctx, repo, del, nil); !errors.Is(err, boom) {
		t.Fatalf("Verify delete = %v", err)
	}
	f.FailAlwaysOp(forge.OpDeleteBranch, nil)
	if _, err := f.Apply(ctx, repo, del); err != nil {
		t.Fatalf("Apply after clearing = %v", err)
	}

	calls := f.Calls()
	if len(calls) == 0 || calls[0].Method != forgetest.MethodHead || calls[0].Repo != repo {
		t.Fatalf("calls = %+v", calls)
	}
	for i, m := range []forgetest.Method{forgetest.MethodHead, forgetest.MethodHead} {
		if calls[i].Method != m {
			t.Errorf("call %d = %s", i, calls[i].Method)
		}
	}
	if fmt.Sprint(calls[len(calls)-1].Method) != string(forgetest.MethodApply) {
		t.Errorf("last call = %s", calls[len(calls)-1].Method)
	}
}

func TestFakeTokenSource(t *testing.T) {
	ts := forgetest.NewTokenSource()
	ctx := context.Background()
	const u = "https://forge.test"

	_, err := ts.Token(ctx, u)
	var te *external.TokenError
	if !errors.Is(err, external.ErrTokenInvalid) || !errors.As(err, &te) || te.Failure != external.TokenUnobtainable {
		t.Fatalf("unscripted Token = %v", err)
	}
	ts.SetToken(u, "fake-1", nil)
	if tok, err := ts.Token(ctx, u); err != nil || tok != "fake-1" {
		t.Fatalf("Token = %q, %v", tok, err)
	}
	ts.SetToken(u, "fake-2", nil)
	if tok, err := ts.Refresh(ctx, u); err != nil || tok != "fake-2" {
		t.Fatalf("Refresh = %q, %v", tok, err)
	}
	ts.SetToken(u, "", &external.TokenError{Failure: external.TokenRejected})
	if _, err := ts.Refresh(ctx, u); !errors.Is(err, external.ErrTokenInvalid) {
		t.Fatalf("Refresh = %v", err)
	}
	if ts.TokenCalls() != 2 || ts.RefreshCalls() != 2 {
		t.Fatalf("counts = %d, %d", ts.TokenCalls(), ts.RefreshCalls())
	}
}

func TestFakeGate(t *testing.T) {
	g := forgetest.NewGate()
	ctx := context.Background()
	const u = "https://forge.test"

	if err := g.Admit(ctx, u); err != nil {
		t.Fatalf("Admit = %v", err)
	}
	if s := g.State(u); s.Mode != forge.GateAvailable {
		t.Fatalf("State = %+v", s)
	}
	g.SetAdmit(external.ErrRateLimited)
	if err := g.Admit(ctx, u); !errors.Is(err, external.ErrRateLimited) {
		t.Fatalf("Admit = %v", err)
	}
	g.SetAdmit(nil)
	paused := forge.GateState{Mode: forge.GatePaused, ResumeAt: t0}
	g.SetState(u, paused)
	if s := g.State(u); s != paused {
		t.Fatalf("State = %+v", s)
	}
	if s := g.State("https://other.test"); s.Mode != forge.GateAvailable {
		t.Fatalf("other forge State = %+v", s)
	}
	r := forge.Reply{Limited: true, ResumeAt: t0, Quota: &forge.Quota{Remaining: 1, Limit: 5}}
	g.Report(u, r)
	reps := g.Reports()
	if len(reps) != 1 || reps[0].ForgeURL != u || reps[0].Reply.Quota.Limit != 5 || !reps[0].Reply.Limited {
		t.Fatalf("Reports = %+v", reps)
	}
	if n := len(g.Admits()); n != 2 {
		t.Fatalf("Admits = %d", n)
	}
}

func failedRetryable() external.Conclusion {
	return external.Conclusion{
		State:    external.ConclusionFailed,
		Runs:     []external.Run{{Name: "build"}},
		Evidence: []external.Evidence{{Check: "build", Retryable: true}},
	}
}

func TestFakeForgeRetryBranchCheck(t *testing.T) {
	ctx := context.Background()
	op := forge.Op{Kind: forge.OpRetryBranchCheck, Branch: "main", Head: "c1"}

	t.Run("failed retryable", func(t *testing.T) {
		f, _ := newForge()
		f.SetConclusion(repo, "c1", failedRetryable())
		v, err := f.Verify(ctx, repo, op, nil)
		if err != nil || v.Applied || v.Reruns != 0 {
			t.Fatalf("Verify(nil) = %+v, %v; want not applied, count 0", v, err)
		}
		if _, err = f.Apply(ctx, repo, op); err != nil {
			t.Fatal(err)
		}
		if n := f.BranchReruns(repo, "main", "c1"); n != 1 {
			t.Fatalf("BranchReruns = %d, want 1", n)
		}
		c, _ := f.BranchConclusion(ctx, repo, "main", "c1")
		if c.State != external.ConclusionPending || len(c.Runs) != 0 || len(c.Evidence) != 0 {
			t.Fatalf("conclusion after the re-run = %+v", c)
		}
		v, err = f.Verify(ctx, repo, op, &forge.Sent{Reruns: 0})
		if err != nil || !v.Applied || v.Reruns != 1 {
			t.Fatalf("Verify(sent) = %+v, %v; want applied, count 1", v, err)
		}
		if v, _ = f.Verify(ctx, repo, op, &forge.Sent{Reruns: 1}); v.Applied {
			t.Fatal("applied although the count did not grow")
		}
		if _, err := f.Apply(ctx, repo, op); err != nil {
			t.Fatal(err)
		}
		if n := f.BranchReruns(repo, "main", "c1"); n != 1 {
			t.Fatalf("BranchReruns after a second Apply = %d, want 1", n)
		}
	})

	nothing := map[string]external.Conclusion{
		"passed": {State: external.ConclusionPassed},
		"failed without a retryable entry": {
			State:    external.ConclusionFailed,
			Evidence: []external.Evidence{{Check: "build"}},
		},
	}
	for name, c := range nothing {
		t.Run(name, func(t *testing.T) {
			f, _ := newForge()
			f.SetConclusion(repo, "c1", c)
			v, err := f.Verify(ctx, repo, op, nil)
			if err != nil || !v.Applied || v.Reruns != 0 {
				t.Fatalf("Verify(nil) = %+v, %v; want applied, count 0", v, err)
			}
			if _, err := f.Apply(ctx, repo, op); err != nil {
				t.Fatal(err)
			}
			if n := f.BranchReruns(repo, "main", "c1"); n != 0 {
				t.Fatalf("BranchReruns = %d, want 0", n)
			}
		})
	}
}

func TestFakeForgeRetryCheckNothingToRerun(t *testing.T) {
	ctx := context.Background()
	f, _ := newForge()
	f.SetHead(repo, "feature", "f1")
	out, err := f.Apply(ctx, repo, forge.Op{Kind: forge.OpStartCheck, Branch: "feature", Target: "main", Head: "f1"})
	if err != nil {
		t.Fatal(err)
	}
	op := forge.Op{Kind: forge.OpRetryCheck, Request: out.Request}
	f.SetConclusion(repo, "f1", external.Conclusion{State: external.ConclusionPassed})
	v, err := f.Verify(ctx, repo, op, nil)
	if err != nil || !v.Applied || v.Reruns != 0 {
		t.Fatalf("Verify(nil) = %+v, %v; want applied, count 0", v, err)
	}
	if _, err := f.Apply(ctx, repo, op); err != nil {
		t.Fatal(err)
	}
	if v, _ = f.Verify(ctx, repo, op, nil); v.Reruns != 0 {
		t.Fatalf("count after an Apply with nothing to re-run = %d", v.Reruns)
	}
	f.SetConclusion(repo, "f1", failedRetryable())
	if v, _ = f.Verify(ctx, repo, op, nil); v.Applied {
		t.Fatal("applied with a failed retryable conclusion")
	}
}

func TestFakeForgeBranchURL(t *testing.T) {
	f, _ := newForge()
	for branch, want := range map[string]string{
		"main":           "https://forge.test/acme/app/tree/main",
		"task/270-link":  "https://forge.test/acme/app/tree/task/270-link",
		"fix/a#1/100%":   "https://forge.test/acme/app/tree/fix/a%231/100%25",
		"with space/x y": "https://forge.test/acme/app/tree/with%20space/x%20y",
	} {
		if got := f.BranchURL(repo, branch); got != want {
			t.Errorf("BranchURL(%q) = %q, want %q", branch, got, want)
		}
	}
	if n := len(f.Calls()); n != 0 {
		t.Fatalf("BranchURL recorded %d forge calls", n)
	}
}
