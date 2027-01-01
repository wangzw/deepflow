package observe

import (
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/internal/observe/observetest"
)

// TestObserveCommentsNewOnce checks that a new comment appends one change,
// whether it is read twice in one read or again in a later read.
func TestObserveCommentsNewOnce(t *testing.T) {
	r := newRig(t)
	r.forge.SetPageSize(1)
	mine := r.serviceIssue("u1")
	other := r.outsideIssue()
	r.clock.Advance(time.Minute)
	c := r.forge.AddComment(r.repo, mine, "alice")

	if n := r.observe(kinds.observeComments); n != 1 {
		t.Fatalf("appended %d, want 1", n)
	}
	want := []external.Change{{
		Number: 1, Project: rigProject, Kind: external.ChangeIssueCommented, At: r.clock.Now(),
		Issue: mine, Comment: &c.Comment,
	}}
	checkChanges(t, r.changes(), want)
	if _, pos := r.progress(); !pos.Equal(c.At.Add(-5 * time.Minute)) {
		t.Fatalf("comment position = %v, want %v", pos, c.At.Add(-5*time.Minute))
	}

	r.clock.Advance(time.Minute)
	r.forge.AddComment(r.repo, other, "bob")
	if n := r.observe(kinds.observeComments); n != 0 {
		t.Fatalf("second read: appended %d, want 0", n)
	}
	if n := r.calls(observetest.MethodStoredComments); n != 2 {
		t.Fatalf("StoredComments called %d times, want 2: the comment was not read again", n)
	}
	checkChanges(t, r.changes(), want)
	if st := r.state(); len(st.Issues[0].Comments) != 1 || !sameComment(st.Issues[0].Comments[0], c.Comment) {
		t.Fatalf("comments = %+v", st.Issues[0].Comments)
	}
}

// TestObserveEditedCommentNotNew checks that an edited comment already stored
// is read again but appends nothing.
func TestObserveEditedCommentNotNew(t *testing.T) {
	r := newRig(t)
	mine := r.serviceIssue("u1")
	r.clock.Advance(time.Minute)
	c := r.forge.AddComment(r.repo, mine, "alice")
	if n := r.observe(kinds.observeComments); n != 1 {
		t.Fatalf("appended %d, want 1", n)
	}

	r.clock.Advance(10 * time.Minute)
	r.forge.EditComment(r.repo, c.ID)
	edited := r.clock.Now()
	if n := r.observe(kinds.observeComments); n != 0 {
		t.Fatalf("after edit: appended %d, want 0", n)
	}
	if got := r.changes(); len(got) != 1 {
		t.Fatalf("changes = %+v", got)
	}
	if _, pos := r.progress(); !pos.Equal(edited.Add(-5 * time.Minute)) {
		t.Fatalf("comment position = %v, want %v", pos, edited.Add(-5*time.Minute))
	}
	if st := r.state(); len(st.Issues[0].Comments) != 1 || !sameComment(st.Issues[0].Comments[0], c.Comment) {
		t.Fatalf("comments = %+v", st.Issues[0].Comments)
	}
}

// TestObserveCommentsOnOtherIssuesDropped checks that comments on issues the
// service did not open are neither stored nor reported, while they still move
// the read position.
func TestObserveCommentsOnOtherIssuesDropped(t *testing.T) {
	r := newRig(t)
	mine := r.serviceIssue("u1")
	other := r.outsideIssue()
	r.clock.Advance(time.Minute)
	c := r.forge.AddComment(r.repo, mine, "alice")
	r.clock.Advance(time.Minute)
	d := r.forge.AddComment(r.repo, other, "bob")

	if n := r.observe(kinds.observeComments); n != 1 {
		t.Fatalf("appended %d, want 1", n)
	}
	checkChanges(t, r.changes(), []external.Change{{
		Number: 1, Project: rigProject, Kind: external.ChangeIssueCommented, At: r.clock.Now(),
		Issue: mine, Comment: &c.Comment,
	}})
	stored, err := r.store.StoredComments(r.ctx, rigProject, []string{c.ID, d.ID})
	if err != nil {
		t.Fatal(err)
	}
	if len(stored) != 1 || stored[0] != c.ID {
		t.Fatalf("stored comments = %v, want only %s", stored, c.ID)
	}
	if _, pos := r.progress(); !pos.Equal(d.Updated.Add(-5 * time.Minute)) {
		t.Fatalf("comment position = %v, want %v", pos, d.Updated.Add(-5*time.Minute))
	}
}
