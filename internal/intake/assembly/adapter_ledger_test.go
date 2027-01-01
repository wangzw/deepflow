package assembly

import (
	"context"
	"errors"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
)

// pagedChanges serves Changes from all, at most page per call whatever the
// limit, with More set when a further change of the query exists.
func pagedChanges(all []ledger.Change, page int) func(context.Context, *gorm.DB, ledger.ChangeQuery) (ledger.ChangePage, error) {
	return func(_ context.Context, _ *gorm.DB, q ledger.ChangeQuery) (ledger.ChangePage, error) {
		out := ledger.ChangePage{Next: q.After}
		for _, c := range all {
			if c.Number <= q.After || (q.Project != "" && c.Project != q.Project) {
				continue
			}
			if len(out.Changes) == min(q.Limit, page) {
				out.More = true
				break
			}
			out.Changes = append(out.Changes, c)
			out.Next = c.Number
		}
		return out, nil
	}
}

func pendingChange(n int64, kind ledger.ChangeKind, project ids.ProjectID, item ids.ItemID, pending ids.PendingID) ledger.Change {
	c := ledger.Change{Number: n, Project: project, Item: item, Kind: kind}
	if item != "" {
		c.Records = append(c.Records, ledger.RecordRef{Kind: ledger.RecordKindItem, ID: string(item)})
	}
	if pending != "" {
		c.Records = append(c.Records, ledger.RecordRef{Kind: ledger.RecordKindPending, ID: string(pending)})
	}
	return c
}

// TestDigestLedgerAdapter checks the tail, that only pending-raised and
// pending-withdrawn changes in (after, upTo] come back across pages, that a
// page is never empty before upTo while such a change lies in range, and
// that each change shows its pending item as it is now.
func TestDigestLedgerAdapter(t *testing.T) {
	ctx := tenanttest.Enter(t, context.Background(), "t_alpha")
	tx := &gorm.DB{}
	p1, p2 := ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
	i1 := ids.New[ids.ItemID]()
	pa, pb, pc := ids.New[ids.PendingID](), ids.New[ids.PendingID](), ids.New[ids.PendingID]()
	at := time.Date(2027, 1, 1, 10, 0, 0, 0, time.UTC)
	records := map[ids.PendingID]ledger.PendingRecord{
		pa: {ID: pa, Subject: ledger.PendingSubject{Project: p1, Item: i1}, Question: "Which base?", Answer: &ledger.PendingAnswer{At: at, Text: "main"}},
		pb: {ID: pb, Subject: ledger.PendingSubject{Project: p1}, Question: "Keep the cache?", Withdrawn: &ledger.Removal{At: at}},
		pc: {ID: pc, Subject: ledger.PendingSubject{Project: p2}, Question: "Which token?"},
	}
	changes := []ledger.Change{
		pendingChange(1, ledger.ChangeEvent, p1, i1, ""),
		pendingChange(2, ledger.ChangePendingRaised, p1, i1, pa),
		pendingChange(3, ledger.ChangeEvent, p1, i1, ""),
		pendingChange(4, ledger.ChangeEvent, p1, i1, ""),
		pendingChange(5, ledger.ChangeItemUpdated, p1, i1, ""),
		pendingChange(6, ledger.ChangePendingAnswered, p1, i1, pa),
		pendingChange(7, ledger.ChangePendingRaised, p1, "", pb),
		pendingChange(8, ledger.ChangePendingWithdrawn, p1, "", pb),
		pendingChange(9, ledger.ChangePendingRaised, p2, "", pc),
	}
	f := &ledgertest.Fake{
		LatestChangeFunc: func(context.Context, *gorm.DB, ids.ProjectID) (int64, error) { return 42, nil },
		ChangesFunc:      pagedChanges(changes, 2),
		PendingsFunc: func(_ context.Context, _ *gorm.DB, q ledger.PendingFilter) (ledger.PendingPage, error) {
			var page ledger.PendingPage
			for _, id := range q.IDs {
				if r, ok := records[id]; ok {
					page.Pendings = append(page.Pendings, r)
				}
			}
			page.Total = len(page.Pendings)
			return page, nil
		},
	}
	a := newDigestLedger(f)

	if tail, err := a.PendingTail(ctx, tx); tail != 42 || err != nil {
		t.Errorf("PendingTail = %d, %v; want 42", tail, err)
	}
	type shown struct {
		Pos  uint64
		Kind intake.PendingChangeKind
		ID   string
	}
	show := func(cs []intake.PendingChange) []shown {
		var out []shown
		for _, c := range cs {
			out = append(out, shown{c.Pos, c.Kind, c.Pending})
		}
		return out
	}
	got, err := a.PendingChanges(ctx, tx, 2, 7, "", 1)
	if want := []shown{{7, intake.PendingRaised, string(pb)}}; err != nil || !reflect.DeepEqual(show(got), want) {
		t.Errorf("PendingChanges(2, 7, 1) = %v, %v; want %v past the changes of other kinds", show(got), err, want)
	}
	got, err = a.PendingChanges(ctx, tx, 0, 8, "", 10)
	want := []shown{{2, intake.PendingRaised, string(pa)}, {7, intake.PendingRaised, string(pb)}, {8, intake.PendingWithdrawn, string(pb)}}
	if err != nil || !reflect.DeepEqual(show(got), want) {
		t.Fatalf("PendingChanges(0, 8, 10) = %v, %v; want %v", show(got), err, want)
	}
	if c := got[0]; c.Title != "Which base?" || c.Item != i1 || c.Project != p1 || c.Open {
		t.Errorf("change 2 = %+v; want the question, the item, the project and closed now", c)
	}
	if got[1].Open || got[2].Open {
		t.Errorf("changes of the withdrawn item = %+v; want closed now", got[1:])
	}
	got, err = a.PendingChanges(ctx, tx, 0, 9, "", 2)
	if err != nil || !reflect.DeepEqual(show(got), want[:2]) {
		t.Errorf("PendingChanges(0, 9, 2) = %v, %v; want %v", show(got), err, want[:2])
	}
	got, err = a.PendingChanges(ctx, tx, 8, 9, p2, 10)
	if err != nil || len(got) != 1 || got[0].Pending != string(pc) || !got[0].Open || got[0].Project != p2 {
		t.Errorf("PendingChanges(8, 9, p2) = %+v, %v; want the open item of p2", got, err)
	}
	if got, err = a.PendingChanges(ctx, tx, 2, 6, "", 10); err != nil || len(got) != 0 {
		t.Errorf("PendingChanges(2, 6) = %+v, %v; want none", got, err)
	}
	projects := map[ids.ProjectID]bool{}
	for _, c := range f.Calls() {
		if c.Tx != tx {
			t.Errorf("%s read in %p, want the caller's transaction %p", c.Method, c.Tx, tx)
		}
		switch q := c.Args[0].(type) {
		case ids.ProjectID:
			if q != "" {
				t.Errorf("LatestChange of %q, want every project", q)
			}
		case ledger.ChangeQuery:
			projects[q.Project] = true
		case ledger.PendingFilter:
			if len(q.IDs) == 0 || q.Limit != len(q.IDs) {
				t.Errorf("Pendings with %+v; want the identifiers of the page and a limit of their number", q)
			}
		}
	}
	if !projects[p2] {
		t.Errorf("Changes read the projects %v; want p2 among them", projects)
	}

	cause := errors.New("ledger: pipeline: disk I/O error at /var/lib/deepflow")
	failing := newDigestLedger(&ledgertest.Fake{
		LatestChangeFunc: func(context.Context, *gorm.DB, ids.ProjectID) (int64, error) { return 0, cause },
		ChangesFunc: func(context.Context, *gorm.DB, ledger.ChangeQuery) (ledger.ChangePage, error) {
			return ledger.ChangePage{}, cause
		},
	})
	_, err = failing.PendingTail(ctx, tx)
	wantFailure(t, "PendingTail", err, cause, "intake: ledger: read latest change")
	_, err = failing.PendingChanges(ctx, tx, 0, 9, "", 10)
	wantFailure(t, "PendingChanges", err, cause, "intake: ledger: read changes")
	f.PendingsFunc = func(context.Context, *gorm.DB, ledger.PendingFilter) (ledger.PendingPage, error) {
		return ledger.PendingPage{}, cause
	}
	_, err = a.PendingChanges(ctx, tx, 0, 9, "", 10)
	wantFailure(t, "PendingChanges reading items", err, cause, "intake: ledger: read pending items")
}

// TestLedgerOverviewAdapter checks that the state counts cover every item of
// the project across pages, ended ones included, and the open pending items
// with their total.
func TestLedgerOverviewAdapter(t *testing.T) {
	ctx := tenanttest.Enter(t, context.Background(), "t_alpha")
	tx := &gorm.DB{}
	p1 := ids.New[ids.ProjectID]()
	it := func(kind ledger.ItemKind, status ledger.Status) ledger.Item {
		return ledger.Item{ItemRecord: ledger.ItemRecord{ID: ids.New[ids.ItemID](), Kind: kind, Project: p1}, Status: status}
	}
	items := []ledger.Item{
		it(ledger.ItemUnit, ledger.StatusStarted), it(ledger.ItemTask, ledger.StatusRegistered),
		it(ledger.ItemUnit, ledger.StatusLanded), it(ledger.ItemUnit, ledger.StatusStarted),
		it(ledger.ItemWorkItem, ledger.StatusCompleted),
	}
	raised := time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)
	i1 := ids.New[ids.ItemID]()
	pendings := []ledger.PendingRecord{
		{ID: ids.New[ids.PendingID](), Subject: ledger.PendingSubject{Project: p1, Item: i1}, Question: "Which base?", RaisedAt: raised},
		{ID: ids.New[ids.PendingID](), Subject: ledger.PendingSubject{Project: p1}, Question: "Which token?", RaisedAt: raised},
	}
	f := &ledgertest.Fake{
		ListItemsFunc: func(_ context.Context, _ *gorm.DB, q ledger.ItemFilter) (ledger.ItemPage, error) {
			if q.Project != p1 || q.Limit < 1 || q.Limit > 1000 || q.Ended != nil {
				t.Errorf("ListItems with %+v; want every item of the project", q)
			}
			from := 0
			if q.Cursor != "" {
				from, _ = strconv.Atoi(q.Cursor)
			}
			to := min(from+2, len(items))
			page := ledger.ItemPage{Items: items[from:to], Total: len(items)}
			if to < len(items) {
				page.Next = strconv.Itoa(to)
			}
			return page, nil
		},
		PendingsFunc: func(_ context.Context, _ *gorm.DB, q ledger.PendingFilter) (ledger.PendingPage, error) {
			if q.Project != p1 || q.Answered == nil || *q.Answered || q.Withdrawn == nil || *q.Withdrawn || q.Limit != 2 {
				t.Errorf("Pendings with %+v; want the unanswered, not withdrawn items of the project, 2 of them", q)
			}
			return ledger.PendingPage{Pendings: pendings, Total: 5}, nil
		},
	}
	a := newQueryLedgerOverview(f)

	counts, err := a.StateCounts(ctx, tx, p1)
	wantCounts := []intake.QueryStateCount{
		{Kind: "task", State: "registered", Count: 1},
		{Kind: "unit", State: "landed", Count: 1},
		{Kind: "unit", State: "started", Count: 2},
		{Kind: "work-item", State: "completed", Count: 1},
	}
	if err != nil || !reflect.DeepEqual(counts, wantCounts) {
		t.Errorf("StateCounts = %+v, %v; want %+v", counts, err, wantCounts)
	}
	open, total, err := a.OpenPendings(ctx, tx, p1, 2)
	wantOpen := []intake.QueryPending{
		{ID: string(pendings[0].ID), Title: "Which base?", Project: p1, Item: i1, RaisedAt: raised},
		{ID: string(pendings[1].ID), Title: "Which token?", Project: p1, RaisedAt: raised},
	}
	if err != nil || total != 5 || !reflect.DeepEqual(open, wantOpen) {
		t.Errorf("OpenPendings = %+v, %d, %v; want %+v, 5", open, total, err, wantOpen)
	}
	for _, c := range f.Calls() {
		if c.Tx != tx {
			t.Errorf("%s read in %p, want the caller's transaction %p", c.Method, c.Tx, tx)
		}
	}

	cause := errors.New("ledger: store: disk I/O error at /var/lib/deepflow")
	failing := newQueryLedgerOverview(&ledgertest.Fake{
		ListItemsFunc: func(context.Context, *gorm.DB, ledger.ItemFilter) (ledger.ItemPage, error) {
			return ledger.ItemPage{}, cause
		},
		PendingsFunc: func(context.Context, *gorm.DB, ledger.PendingFilter) (ledger.PendingPage, error) {
			return ledger.PendingPage{}, cause
		},
	})
	_, err = failing.StateCounts(ctx, tx, p1)
	wantFailure(t, "StateCounts", err, cause, "intake: ledger: list items")
	_, _, err = failing.OpenPendings(ctx, tx, p1, 2)
	wantFailure(t, "OpenPendings", err, cause, "intake: ledger: read pending items")
}
