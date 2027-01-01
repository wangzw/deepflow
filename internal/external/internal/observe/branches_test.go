package observe

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
	"github.com/wangzw/deepflow/internal/external/internal/observe/observetest"
)

func (r *rig) branch(name string) external.BranchState {
	r.t.Helper()
	for _, b := range r.state().Branches {
		if b.Branch == name {
			return b
		}
	}
	r.t.Fatalf("branch %s not stored", name)
	return external.BranchState{}
}

func moved(number int64, at time.Time, branch, oldHead, newHead string, gone bool) external.Change {
	return external.Change{
		Number: number, Project: rigProject, Kind: external.ChangeBranchMoved, At: at,
		Branch: branch, OldHead: oldHead, NewHead: newHead, BranchGone: gone,
	}
}

// TestBranchMovedNotOnFirstRead checks that a branch read for the first time
// is stored without a change and a later move of its head appends one.
func TestBranchMovedNotOnFirstRead(t *testing.T) {
	r := newRig(t)
	r.target("main")
	r.forge.SetHead(r.repo, "main", "A")
	if n := r.observe(kinds.observeBranches); n != 0 {
		t.Fatalf("first read: appended %d, want 0", n)
	}
	want := external.BranchState{Branch: "main", Head: "A", Exists: true, Check: external.CheckSummary{State: external.ConclusionPending}}
	if got := r.branch("main"); got != want {
		t.Fatalf("branch = %+v, want %+v", got, want)
	}

	r.clock.Advance(time.Minute)
	r.forge.SetHead(r.repo, "main", "B")
	if n := r.observe(kinds.observeBranches); n != 1 {
		t.Fatalf("after move: appended %d, want 1", n)
	}
	checkChanges(t, r.changes(), []external.Change{moved(1, r.clock.Now(), "main", "A", "B", false)})
	if got := r.branch("main"); got.Head != "B" {
		t.Fatalf("branch = %+v", got)
	}
}

// TestBranchGoneAndBack checks the changes for a branch deleted on the forge
// and created again.
func TestBranchGoneAndBack(t *testing.T) {
	r := newRig(t)
	r.target("main")
	r.forge.SetHead(r.repo, "main", "A")
	r.observe(kinds.observeBranches)

	r.clock.Advance(time.Minute)
	if _, err := r.forge.Apply(r.ctx, r.repo, forge.Op{Kind: forge.OpDeleteBranch, Branch: "main"}); err != nil {
		t.Fatal(err)
	}
	goneAt := r.clock.Now()
	if n := r.observe(kinds.observeBranches); n != 1 {
		t.Fatalf("gone: appended %d, want 1", n)
	}
	if got := r.branch("main"); got != (external.BranchState{Branch: "main"}) {
		t.Fatalf("gone branch = %+v", got)
	}

	r.clock.Advance(time.Minute)
	r.forge.SetHead(r.repo, "main", "C")
	if n := r.observe(kinds.observeBranches); n != 1 {
		t.Fatalf("back: appended %d, want 1", n)
	}
	checkChanges(t, r.changes(), []external.Change{
		moved(1, goneAt, "main", "A", "", true),
		moved(2, r.clock.Now(), "main", "", "C", false),
	})
	for _, c := range r.forge.Calls() {
		if c.Method == forgetest.MethodBranchConclusion && c.Args[1] == "" {
			t.Fatal("checks read for a branch that does not exist")
		}
	}
}

// TestBranchCheckChangeAppendsNothing checks that a new check summary on the
// same head is stored without a change, with the link of the first run or,
// for a failure, of the first evidence's log.
func TestBranchCheckChangeAppendsNothing(t *testing.T) {
	r := newRig(t)
	r.target("main")
	r.forge.SetHead(r.repo, "main", "A")
	runs := []external.Run{{Name: "build", URL: "https://forge.test/runs/1"}, {Name: "lint", URL: "https://forge.test/runs/2"}}
	steps := []struct {
		conclusion external.Conclusion
		want       external.CheckSummary
	}{
		{external.Conclusion{State: external.ConclusionPending}, external.CheckSummary{State: external.ConclusionPending}},
		{
			external.Conclusion{State: external.ConclusionPassed, Runs: runs},
			external.CheckSummary{State: external.ConclusionPassed, URL: "https://forge.test/runs/1"},
		},
		{
			external.Conclusion{State: external.ConclusionFailed, Runs: runs, Evidence: []external.Evidence{
				{Check: "lint", LogURL: "https://forge.test/logs/2"}, {Check: "test", LogURL: "https://forge.test/logs/3"},
			}},
			external.CheckSummary{State: external.ConclusionFailed, URL: "https://forge.test/logs/2"},
		},
	}
	for i, s := range steps {
		r.forge.SetConclusion(r.repo, "A", s.conclusion)
		if n := r.observe(kinds.observeBranches); n != 0 {
			t.Fatalf("step %d: appended %d, want 0", i, n)
		}
		if got := r.branch("main").Check; got != s.want {
			t.Fatalf("step %d: check = %+v, want %+v", i, got, s.want)
		}
	}
	if got := r.changes(); len(got) != 0 {
		t.Fatalf("changes = %+v", got)
	}
}

// TestBranchCheckRefusalLeavesCheckEmpty checks that a refused check read
// leaves the summary empty while the head is still stored and compared.
func TestBranchCheckRefusalLeavesCheckEmpty(t *testing.T) {
	r := newRig(t)
	r.target("main")
	r.forge.SetHead(r.repo, "main", "A")
	r.forge.SetConclusion(r.repo, "A", external.Conclusion{State: external.ConclusionPassed})
	r.observe(kinds.observeBranches)

	r.clock.Advance(time.Minute)
	r.forge.SetHead(r.repo, "main", "B")
	r.forge.FailNext(forgetest.MethodBranchConclusion, &external.RejectedError{Text: "resource not accessible by integration"})
	n, err := r.kinds.observeBranches(r.ctx)
	if err != nil || n != 1 {
		t.Fatalf("observe = %d, %v; want 1, nil", n, err)
	}
	checkChanges(t, r.changes(), []external.Change{moved(1, r.clock.Now(), "main", "A", "B", false)})
	if got := r.branch("main"); got != (external.BranchState{Branch: "main", Head: "B", Exists: true}) {
		t.Fatalf("branch = %+v", got)
	}
}

// TestKindReadFailureWritesNothing checks that a kind whose forge read fails
// writes nothing and reports a forge error, and that the other kinds still
// write.
func TestKindReadFailureWritesNothing(t *testing.T) {
	r := newRig(t)
	mine := r.serviceIssue("u1")
	r.target("main")
	r.target("release")
	r.forge.SetHead(r.repo, "main", "A")
	r.forge.SetHead(r.repo, "release", "R")
	r.observe(kinds.observeBranches)
	r.clock.Advance(time.Minute)
	r.forge.CloseIssueOutside(r.repo, mine, external.CloseCompleted)
	r.forge.AddComment(r.repo, mine, "alice")
	r.forge.SetHead(r.repo, "main", "B")
	r.forge.SetHead(r.repo, "release", "S")

	unreachable := fmt.Errorf("%w: connection refused", external.ErrUnreachable)
	cases := []struct {
		name   string
		method forgetest.Method
		// passed is the number of calls of method that succeed first.
		passed int
		kind   func(kinds, context.Context) (int, error)
	}{
		{"issues", forgetest.MethodListIssues, 0, kinds.observeIssues},
		{"comments", forgetest.MethodListComments, 0, kinds.observeComments},
		{"second head", forgetest.MethodHead, 1, kinds.observeBranches},
		{"checks", forgetest.MethodBranchConclusion, 0, kinds.observeBranches},
	}
	for _, c := range cases {
		for range c.passed {
			r.forge.FailNext(c.method, nil)
		}
		r.forge.FailNext(c.method, unreachable)
		n, err := c.kind(r.kinds, r.ctx)
		var se storeError
		if n != 0 || !errors.Is(err, external.ErrUnreachable) || errors.As(err, &se) {
			t.Fatalf("%s: observe = %d, %v; want 0 and a forge error", c.name, n, err)
		}
	}
	if r.calls(observetest.MethodSaveIssues)+r.calls(observetest.MethodSaveComments) != 0 || r.calls(observetest.MethodSaveBranches) != 1 {
		t.Fatalf("a failed kind saved: %+v", r.store.Calls())
	}
	st := r.state()
	if !st.Issues[0].Open || len(st.Issues[0].Comments) != 0 || r.branch("main").Head != "A" || r.branch("release").Head != "R" {
		t.Fatalf("state changed: %+v", st)
	}
	if issues, comments := r.progress(); !issues.Equal(t0) || !comments.Equal(t0) {
		t.Fatalf("positions moved: %v, %v", issues, comments)
	}

	r.forge.FailNext(forgetest.MethodListIssues, unreachable)
	if _, err := r.kinds.observeIssues(r.ctx); err == nil {
		t.Fatal("issues read did not fail")
	}
	if n := r.observe(kinds.observeComments); n != 1 {
		t.Fatalf("comments after the issue failure: appended %d, want 1", n)
	}
	if n := r.observe(kinds.observeBranches); n != 2 {
		t.Fatalf("branches after the issue failure: appended %d, want 2", n)
	}
	if st := r.state(); !st.Issues[0].Open {
		t.Fatal("the failed issue kind wrote its issue")
	}
}

// TestKindSaveFailureKeepsPosition checks that a failed save reports a store
// error and keeps the read position, so a later read returns what the failed
// one read.
func TestKindSaveFailureKeepsPosition(t *testing.T) {
	r := newRig(t)
	mine := r.serviceIssue("u1")
	r.clock.Advance(time.Minute)
	r.forge.CloseIssueOutside(r.repo, mine, external.CloseCompleted)
	c := r.forge.AddComment(r.repo, mine, "alice")

	boom := errors.New("boom")
	r.store.FailNext(observetest.MethodSaveIssues, boom)
	r.store.FailNext(observetest.MethodSaveComments, boom)
	for i, kind := range []func(kinds, context.Context) (int, error){kinds.observeIssues, kinds.observeComments} {
		n, err := kind(r.kinds, r.ctx)
		var se storeError
		if n != 0 || !errors.As(err, &se) || !errors.Is(err, boom) {
			t.Fatalf("kind %d: observe = %d, %v; want 0 and the store error", i, n, err)
		}
	}
	if issues, comments := r.progress(); !issues.Equal(t0) || !comments.Equal(t0) {
		t.Fatalf("positions moved: %v, %v", issues, comments)
	}
	if got := r.changes(); len(got) != 0 {
		t.Fatalf("changes = %+v", got)
	}

	r.clock.Advance(time.Minute)
	r.outsideIssue()
	if n := r.observe(kinds.observeIssues); n != 1 {
		t.Fatalf("issues retry: appended %d, want 1", n)
	}
	if n := r.observe(kinds.observeComments); n != 1 {
		t.Fatalf("comments retry: appended %d, want 1", n)
	}
	issues, comments := r.progress()
	if !issues.Equal(r.clock.Now().Add(-5*time.Minute)) || !comments.Equal(c.At.Add(-5*time.Minute)) {
		t.Fatalf("positions = %v, %v", issues, comments)
	}
}
