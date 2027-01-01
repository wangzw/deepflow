package observe

import (
	"context"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
	"github.com/wangzw/deepflow/internal/external/internal/observe/observetest"
)

const rigProject ids.ProjectID = "p"

type rig struct {
	t     *testing.T
	ctx   context.Context
	clock *clocktest.Manual
	forge *forgetest.Forge
	store *observetest.Store
	repo  forge.Repo
	kinds kinds
}

func newRig(t *testing.T) *rig {
	t.Helper()
	ctx := tenanttest.Enter(t, context.Background(), "tenant-a")
	clk := clocktest.New(t0)
	f := forgetest.NewForge("https://forge.test", clk)
	repo := forge.Repo{Path: "owner/repo"}
	f.AddRepo("https://forge.test/owner/repo.git", forge.RepoInfo{ID: "1", Path: repo.Path, DefaultBranch: "main"})
	s := observetest.NewStore()
	if err := s.AddProject(ctx, rigProject, t0); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Hour)
	return &rig{
		t: t, ctx: ctx, clock: clk, forge: f, store: s, repo: repo,
		kinds: kinds{store: s, reader: f, clock: clk, project: rigProject, repo: repo},
	}
}

func (r *rig) serviceIssue(item ids.ItemID) external.IssueRef {
	r.t.Helper()
	is := r.forge.AddIssue(r.repo, forge.Issue{Item: item, Open: true})
	if err := r.store.AddIssue(r.ctx, rigProject, external.IssueState{Item: item, Issue: is.Ref, Open: true}); err != nil {
		r.t.Fatal(err)
	}
	return is.Ref
}

func (r *rig) outsideIssue() external.IssueRef {
	return r.forge.AddIssue(r.repo, forge.Issue{Open: true}).Ref
}

func (r *rig) target(branch string) {
	r.t.Helper()
	if err := r.store.AddTargetBranch(r.ctx, rigProject, branch); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rig) observe(kind func(kinds, context.Context) (int, error)) int {
	r.t.Helper()
	n, err := kind(r.kinds, r.ctx)
	if err != nil {
		r.t.Fatal(err)
	}
	return n
}

func (r *rig) state() external.State {
	r.t.Helper()
	st, err := r.store.State(r.ctx, nil, rigProject)
	if err != nil {
		r.t.Fatal(err)
	}
	return st
}

func (r *rig) changes() []external.Change {
	r.t.Helper()
	got, err := r.store.Changes(r.ctx, nil, rigProject, 0, 1000)
	if err != nil {
		r.t.Fatal(err)
	}
	return got
}

func (r *rig) progress() (issues, comments time.Time) {
	r.t.Helper()
	issues, comments, err := r.store.Progress(r.ctx, rigProject)
	if err != nil {
		r.t.Fatal(err)
	}
	return issues, comments
}

func (r *rig) calls(m observetest.Method) int {
	n := 0
	for _, c := range r.store.Calls() {
		if c.Method == m {
			n++
		}
	}
	return n
}

func checkChanges(t *testing.T, got, want []external.Change) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("changes = %+v, want %+v", got, want)
	}
	for i := range want {
		g, w := got[i], want[i]
		if !g.At.Equal(w.At) || (g.Comment == nil) != (w.Comment == nil) ||
			(g.Comment != nil && !sameComment(*g.Comment, *w.Comment)) {
			t.Fatalf("change %d = %+v, want %+v", i, g, w)
		}
		g.At, w.At, g.Comment, w.Comment = time.Time{}, time.Time{}, nil, nil
		if g != w {
			t.Fatalf("change %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func sameComment(a, b external.Comment) bool {
	return a.ID == b.ID && a.URL == b.URL && a.Author == b.Author && a.At.Equal(b.At)
}

// hookReader runs after when each issue list request has been answered.
type hookReader struct {
	*forgetest.Forge
	after    func(request int)
	requests int
}

func (h *hookReader) ListIssues(ctx context.Context, repo forge.Repo, q forge.ListQuery) (forge.IssuePage, error) {
	p, err := h.Forge.ListIssues(ctx, repo, q)
	h.requests++
	h.after(h.requests)
	return p, err
}

// TestObserveIssuesOnlyServiceIssues checks that only the service's issues
// give changes, while every listed issue moves the read position.
func TestObserveIssuesOnlyServiceIssues(t *testing.T) {
	r := newRig(t)
	mine := r.serviceIssue("u1")
	other := r.outsideIssue()
	r.clock.Advance(time.Minute)
	r.forge.CloseIssueOutside(r.repo, mine, external.CloseCompleted)
	r.clock.Advance(time.Minute)
	r.forge.CloseIssueOutside(r.repo, other, external.CloseNotPlanned)
	last := r.clock.Now()

	if n := r.observe(kinds.observeIssues); n != 1 {
		t.Fatalf("appended %d, want 1", n)
	}
	checkChanges(t, r.changes(), []external.Change{{
		Number: 1, Project: rigProject, Kind: external.ChangeIssueClosed, At: last,
		Issue: mine, CloseReason: external.CloseCompleted,
	}})
	st := r.state()
	if len(st.Issues) != 1 || st.Issues[0].Issue != mine || st.Issues[0].Open {
		t.Fatalf("issues = %+v", st.Issues)
	}
	if pos, _ := r.progress(); !pos.Equal(last.Add(-5 * time.Minute)) {
		t.Fatalf("issue position = %v, want %v", pos, last.Add(-5*time.Minute))
	}
}

// TestObserveIssueClosedAndReopened checks the close and reopen changes, and
// that an issue listed more than once in one read counts by its latest state.
func TestObserveIssueClosedAndReopened(t *testing.T) {
	r := newRig(t)
	mine := r.serviceIssue("u1")
	r.clock.Advance(time.Minute)
	r.forge.CloseIssueOutside(r.repo, mine, external.CloseNotPlanned)
	closedAt := r.clock.Now()
	if n := r.observe(kinds.observeIssues); n != 1 {
		t.Fatalf("close: appended %d, want 1", n)
	}
	if st := r.state(); st.Issues[0].Open {
		t.Fatal("issue still open after the close was observed")
	}

	r.clock.Advance(time.Minute)
	r.forge.ReopenIssueOutside(r.repo, mine)
	reopenedAt := r.clock.Now()
	if n := r.observe(kinds.observeIssues); n != 1 {
		t.Fatalf("reopen: appended %d, want 1", n)
	}
	if st := r.state(); !st.Issues[0].Open {
		t.Fatal("issue still closed after the reopen was observed")
	}

	r.forge.SetPageSize(1)
	r.kinds.reader = &hookReader{Forge: r.forge, after: func(request int) {
		if request == 1 {
			r.clock.Advance(time.Minute)
			r.forge.CloseIssueOutside(r.repo, mine, external.CloseCompleted)
		}
	}}
	if n := r.observe(kinds.observeIssues); n != 1 {
		t.Fatalf("duplicate read: appended %d, want 1", n)
	}
	checkChanges(t, r.changes(), []external.Change{
		{Number: 1, Project: rigProject, Kind: external.ChangeIssueClosed, At: closedAt, Issue: mine, CloseReason: external.CloseNotPlanned},
		{Number: 2, Project: rigProject, Kind: external.ChangeIssueReopened, At: reopenedAt, Issue: mine},
		{Number: 3, Project: rigProject, Kind: external.ChangeIssueClosed, At: r.clock.Now(), Issue: mine, CloseReason: external.CloseCompleted},
	})
}

// TestObserveIssueUnchangedAppendsNothing checks that an issue updated
// without a change of open state appends nothing and still moves the read
// position, and that a read with nothing later keeps it.
func TestObserveIssueUnchangedAppendsNothing(t *testing.T) {
	r := newRig(t)
	mine := r.serviceIssue("u1")
	r.clock.Advance(time.Minute)
	r.forge.ReopenIssueOutside(r.repo, mine)
	want := r.clock.Now().Add(-5 * time.Minute)

	for round := range 2 {
		if n := r.observe(kinds.observeIssues); n != 0 {
			t.Fatalf("round %d: appended %d, want 0", round, n)
		}
		if pos, _ := r.progress(); !pos.Equal(want) {
			t.Fatalf("round %d: issue position = %v, want %v", round, pos, want)
		}
		r.clock.Advance(time.Minute)
	}
	if got := r.changes(); len(got) != 0 {
		t.Fatalf("changes = %+v", got)
	}
	if st := r.state(); !st.Issues[0].Open {
		t.Fatal("issue recorded closed")
	}
	if n := r.calls(observetest.MethodSaveIssues); n != 2 {
		t.Fatalf("SaveIssues called %d times, want 2", n)
	}
}
