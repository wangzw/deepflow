package store

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
)

// TestAppendChangesNumbering checks that appended changes are numbered
// consecutively per tenant across projects, in commit order under concurrent
// writers, with their kind's fields as content, and that ChangesAppended grows
// once per committing transaction and not on a rollback.
func TestAppendChangesNumbering(t *testing.T) {
	s, f := openStore(t)
	other := enter(t, tenantB)
	seq := s.ChangesAppended()
	p1, p2 := ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
	appendIn := func(ctx context.Context, changes ...external.Change) error {
		return db.Transact(ctx, f.db.DB(), func(ctx context.Context, tx *gorm.DB) error {
			return s.appendChanges(ctx, tx, changes)
		})
	}

	at := time.Date(2026, 12, 1, 9, 30, 0, 0, time.FixedZone("CST", 8*3600))
	issue := external.IssueRef{Ref: "acme/deepflow#12", URL: "https://github.com/acme/deepflow/issues/12"}
	commented := external.Change{
		Number: 99, Project: p1, Kind: external.ChangeIssueCommented, At: at, Issue: issue,
		Comment: &external.Comment{ID: "IC_1", URL: issue.URL + "#issuecomment-1", Author: "octocat", At: at},
	}
	moved := external.Change{
		Project: p2, Kind: external.ChangeBranchMoved, At: at, Branch: "main", OldHead: "a1", NewHead: "b2",
	}
	invalid := external.Change{
		Project: p1, Kind: external.ChangeTokenInvalid, At: at, TokenFailure: external.TokenRejected,
	}
	if err := appendIn(f.ctx, commented, moved, invalid); err != nil {
		t.Fatalf("append: %v", err)
	}
	if n := seq.ChangeSeq(); n != 1 {
		t.Errorf("sequence after one transaction = %d, want 1", n)
	}
	rows := rowsOf[ChangeRow](t, f, f.ctx, "number")
	want := []struct {
		project ids.ProjectID
		kind    external.ChangeKind
		content ChangeContent
	}{
		{p1, external.ChangeIssueCommented, ChangeContent{
			Issue:   &IssueContent{Ref: issue.Ref, URL: issue.URL},
			Comment: &CommentContent{ID: "IC_1", URL: issue.URL + "#issuecomment-1", Author: "octocat", At: at.UTC()},
		}},
		{p2, external.ChangeBranchMoved, ChangeContent{Branch: "main", OldHead: "a1", NewHead: "b2"}},
		{p1, external.ChangeTokenInvalid, ChangeContent{TokenFailure: external.TokenRejected}},
	}
	if len(rows) != len(want) {
		t.Fatalf("rows = %+v, want %d", rows, len(want))
	}
	for i, row := range rows {
		if row.Number != int64(i+1) || row.ProjectID != string(want[i].project) || row.Kind != string(want[i].kind) ||
			!row.AppendedAt.Equal(at) {
			t.Errorf("row %d = %+v, want number %d, project %s, kind %s, at %v", i, row, i+1, want[i].project, want[i].kind, at.UTC())
		}
		if content, err := DecodeChangeContent(row.Content); err != nil {
			t.Errorf("content of row %d %q: %v", i, row.Content, err)
		} else if !reflect.DeepEqual(content, want[i].content) {
			t.Errorf("content of row %d = %+v, want %+v", i, content, want[i].content)
		}
	}

	err := db.Transact(f.ctx, f.db.DB(), func(ctx context.Context, tx *gorm.DB) error {
		if err := s.appendChanges(ctx, tx, []external.Change{moved}); err != nil {
			return err
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatalf("rolled back append: %v", err)
	}
	if err := appendIn(f.ctx); err != nil {
		t.Fatalf("empty append: %v", err)
	}
	if n := len(rowsOf[ChangeRow](t, f, f.ctx, "number")); n != 3 {
		t.Errorf("rows after a rollback = %d, want 3", n)
	}
	if n := seq.ChangeSeq(); n != 1 {
		t.Errorf("sequence after a rollback and an empty append = %d, want 1", n)
	}

	restored := external.Change{Project: ids.New[ids.ProjectID](), Kind: external.ChangeTokenRestored, At: at}
	if err := appendIn(other, restored); err != nil {
		t.Fatalf("append in the other tenant: %v", err)
	}
	if elsewhere := rowsOf[ChangeRow](t, f, other, "number"); len(elsewhere) != 1 || elsewhere[0].Number != 1 ||
		elsewhere[0].Content != "{}" {
		t.Errorf("the other tenant's rows = %+v, want one numbered 1 with content {}", elsewhere)
	}

	const writers, perWriter = 8, 3
	errs := make([]error, writers)
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			changes := make([]external.Change, perWriter)
			for i := range changes {
				changes[i] = external.Change{
					Project: []ids.ProjectID{p1, p2}[i%2], Kind: external.ChangeBranchMoved, At: at,
					Branch: fmt.Sprintf("writer-%d", w), NewHead: fmt.Sprint(i),
				}
			}
			errs[w] = appendIn(f.ctx, changes...)
		}()
	}
	wg.Wait()
	for w, err := range errs {
		if err != nil {
			t.Fatalf("writer %d: %v", w, err)
		}
	}
	rows = rowsOf[ChangeRow](t, f, f.ctx, "number")
	if len(rows) != 3+writers*perWriter {
		t.Fatalf("rows after the concurrent writers = %d, want %d", len(rows), 3+writers*perWriter)
	}
	firstOf := map[string]int64{}
	for i, row := range rows {
		if row.Number != int64(i+1) {
			t.Fatalf("row %d numbered %d, want %d", i, row.Number, i+1)
		}
		if i < 3 {
			continue
		}
		content, err := DecodeChangeContent(row.Content)
		if err != nil {
			t.Fatalf("content of row %d: %v", i, err)
		}
		first, seen := firstOf[content.Branch]
		if !seen {
			firstOf[content.Branch] = row.Number
			first = row.Number
		}
		if want := fmt.Sprint(row.Number - first); content.NewHead != want {
			t.Errorf("change %d of %s numbered %d: the writer's changes are not consecutive", row.Number-first, content.Branch, row.Number)
		}
	}
	if len(firstOf) != writers {
		t.Errorf("writers seen = %d, want %d", len(firstOf), writers)
	}
	if n := seq.ChangeSeq(); n != 2+writers {
		t.Errorf("sequence after the concurrent writers = %d, want %d", n, 2+writers)
	}
}

// TestChangesAppendedSharedSequence checks that ChangesAppended is the one
// sequence of the module's changes: a token-state flip that appends changes
// and a Bump on the returned sequence each wake a waiter on it.
func TestChangesAppendedSharedSequence(t *testing.T) {
	s, f := openStore(t)
	confirmedOn(t, s, f.ctx, testForge, "acme/deepflow", "R_1")
	seq := s.ChangesAppended()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, c := range []struct {
		name string
		grow func()
	}{
		{"token-state flip", func() { mustSetState(t, s, f.ctx, testForge, true, external.TokenRejected, base) }},
		{"bump", seq.Bump},
	} {
		seen := seq.ChangeSeq()
		woken := make(chan uint64, 1)
		go func() {
			n, _ := seq.WaitChange(ctx, seen)
			woken <- n
		}()
		c.grow()
		select {
		case n := <-woken:
			if n <= seen {
				t.Errorf("%s: the waiter woke at %d, want above %d", c.name, n, seen)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("%s woke no waiter on the returned sequence", c.name)
		}
	}
}

// TestAppendChangesWithoutBump checks that AppendChanges numbers changes on
// from the tenant's highest number and leaves ChangesAppended alone.
func TestAppendChangesWithoutBump(t *testing.T) {
	s, f := openStore(t)
	moved := external.Change{
		Project: ids.New[ids.ProjectID](), Kind: external.ChangeBranchMoved,
		At: time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC), Branch: "main", NewHead: "b2",
	}
	for _, fn := range []func(ctx context.Context, tx *gorm.DB) error{
		func(ctx context.Context, tx *gorm.DB) error {
			return s.appendChanges(ctx, tx, []external.Change{moved})
		},
		func(_ context.Context, tx *gorm.DB) error { return AppendChanges(tx, []external.Change{moved, moved}) },
	} {
		if err := db.Transact(f.ctx, f.db.DB(), fn); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	rows := rowsOf[ChangeRow](t, f, f.ctx, "number")
	if len(rows) != 3 || rows[1].Number != 2 || rows[2].Number != 3 {
		t.Fatalf("rows = %+v, want numbers 1 to 3", rows)
	}
	if n := s.ChangesAppended().ChangeSeq(); n != 1 {
		t.Errorf("sequence = %d, want 1: AppendChanges grew it", n)
	}
}
