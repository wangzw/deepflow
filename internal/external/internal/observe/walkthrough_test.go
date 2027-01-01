package observe

import (
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/internal/observe/observetest"
)

// TestWalkthroughRounds checks the observation rows of the design's
// walkthrough: a round after a new comment and a moved main appends both
// changes and moves the comment position, and the next round reads the same
// comment again without a change or a move of the position.
func TestWalkthroughRounds(t *testing.T) {
	r := newRoundRig(t)
	issue := r.serviceIssue("U")
	r.target("main")
	r.forge.SetHead(r.repo, "main", "A")
	r.run()
	if ch := r.changes(); len(ch) != 0 {
		t.Fatalf("changes before the comment = %+v, want none", ch)
	}

	r.clock.Advance(time.Minute)
	c := r.forge.AddComment(r.repo, issue, "user")
	r.forge.SetHead(r.repo, "main", "B")

	r.clock.Advance(time.Minute)
	t2 := r.clock.Now()
	r.run()
	checkChanges(t, r.changes(), []external.Change{
		{Number: 1, Project: rigProject, Kind: external.ChangeIssueCommented, At: t2, Issue: issue, Comment: &c.Comment},
		moved(2, t2, "main", "A", "B", false),
	})
	position := c.At.Add(-5 * time.Minute)
	if _, got := r.progress(); !got.Equal(position) {
		t.Fatalf("comment position = %v, want %v", got, position)
	}
	st := r.state()
	if !st.LastSuccess.Equal(t2) || len(st.Issues) != 1 || len(st.Issues[0].Comments) != 1 ||
		!sameComment(st.Issues[0].Comments[0], c.Comment) || r.branch("main").Head != "B" {
		t.Fatalf("state = %+v, want success at %v, the comment and main at B", st, t2)
	}

	r.clock.Advance(time.Minute)
	t3 := r.clock.Now()
	stored := r.calls(observetest.MethodStoredComments)
	r.run()
	if r.calls(observetest.MethodStoredComments) != stored+1 {
		t.Fatal("the round at t3 did not read the comment again")
	}
	if ch := r.changes(); len(ch) != 2 {
		t.Fatalf("changes after t3 = %+v, want the two of t2", ch)
	}
	if _, got := r.progress(); !got.Equal(position) {
		t.Fatalf("comment position after t3 = %v, want %v", got, position)
	}
	if st := r.state(); !st.LastSuccess.Equal(t3) {
		t.Fatalf("last success = %v, want %v", st.LastSuccess, t3)
	}
}
