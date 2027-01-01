package observe

import (
	"context"
	"errors"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

type item struct {
	id int
	at time.Time
}

func itemTime(i item) time.Time { return i.at }

var t0 = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

func hours(n int) time.Time { return t0.Add(time.Duration(n) * time.Hour) }

type listDouble struct {
	items    []item
	pageSize int
	queries  []forge.ListQuery
	failAt   int
	err      error
}

func (d *listDouble) fetch(_ context.Context, q forge.ListQuery) (listPage[item], error) {
	d.queries = append(d.queries, q)
	if d.failAt > 0 && len(d.queries) == d.failAt {
		return listPage[item]{}, d.err
	}
	var hit []item
	for _, it := range d.items {
		if !it.at.Before(q.Since) {
			hit = append(hit, it)
		}
	}
	sort.SliceStable(hit, func(a, b int) bool { return hit[a].at.Before(hit[b].at) })
	from := (q.Page - 1) * d.pageSize
	if from >= len(hit) {
		return listPage[item]{}, nil
	}
	to := min(from+d.pageSize, len(hit))
	return listPage[item]{Entries: hit[from:to], Full: to-from == d.pageSize}, nil
}

func TestReadPositionMovesToLatestLessFiveMinutes(t *testing.T) {
	d := &listDouble{pageSize: 5, items: []item{{1, hours(1)}, {2, hours(2)}}}
	got, err := readList(t.Context(), t0, d.fetch, itemTime)
	if err != nil {
		t.Fatal(err)
	}
	if want := hours(2).Add(-5 * time.Minute); !got.Position.Equal(want) {
		t.Fatalf("position = %v, want %v", got.Position, want)
	}
	if !got.Complete || len(got.Entries) != 2 {
		t.Fatalf("complete = %v, entries = %d", got.Complete, len(got.Entries))
	}
}

func TestReadPositionNeverMovesBack(t *testing.T) {
	since := hours(5)
	d := &listDouble{pageSize: 5, items: []item{{1, since.Add(2 * time.Minute)}}}
	got, err := readList(t.Context(), since, d.fetch, itemTime)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Position.Equal(since) {
		t.Fatalf("position = %v, want %v", got.Position, since)
	}
}

func TestReadPositionRepeatsRequestWhenNothingLater(t *testing.T) {
	since := hours(5)
	d := &listDouble{pageSize: 5}
	for range 2 {
		got, err := readList(t.Context(), since, d.fetch, itemTime)
		if err != nil {
			t.Fatal(err)
		}
		if !got.Position.Equal(since) || !got.Complete {
			t.Fatalf("position = %v, complete = %v", got.Position, got.Complete)
		}
		since = got.Position
	}
	if len(d.queries) != 2 || d.queries[0] != d.queries[1] {
		t.Fatalf("queries = %+v, want two equal requests", d.queries)
	}
}

func TestReadPositionFullPageRestartsAtLatest(t *testing.T) {
	d := &listDouble{pageSize: 2, items: []item{{1, hours(1)}, {2, hours(2)}, {3, hours(3)}, {4, hours(4)}}}
	got, err := readList(t.Context(), t0, d.fetch, itemTime)
	if err != nil {
		t.Fatal(err)
	}
	want := []forge.ListQuery{{Since: t0, Page: 1}, {Since: hours(2), Page: 1}, {Since: hours(3), Page: 1}, {Since: hours(4), Page: 1}}
	if len(d.queries) != len(want) {
		t.Fatalf("queries = %+v, want %+v", d.queries, want)
	}
	for i := range want {
		if d.queries[i] != want[i] {
			t.Fatalf("query %d = %+v, want %+v", i, d.queries[i], want[i])
		}
	}
	if !got.Complete || !got.Position.Equal(hours(4).Add(-5*time.Minute)) {
		t.Fatalf("position = %v, complete = %v", got.Position, got.Complete)
	}
}

func TestReadPositionSameTimeFullPageTurnsPage(t *testing.T) {
	since := hours(1)
	d := &listDouble{pageSize: 2, items: []item{{1, since}, {2, since}, {3, since}}}
	got, err := readList(t.Context(), since, d.fetch, itemTime)
	if err != nil {
		t.Fatal(err)
	}
	want := []forge.ListQuery{{Since: since, Page: 1}, {Since: since, Page: 2}}
	if len(d.queries) != 2 || d.queries[0] != want[0] || d.queries[1] != want[1] {
		t.Fatalf("queries = %+v, want %+v", d.queries, want)
	}
	if len(got.Entries) != 3 || !got.Complete {
		t.Fatalf("entries = %d, complete = %v", len(got.Entries), got.Complete)
	}
}

func TestReadPositionStopsAtLatestWhenBudgetSpent(t *testing.T) {
	requests := 0
	fetch := func(_ context.Context, q forge.ListQuery) (listPage[item], error) {
		requests++
		return listPage[item]{Entries: []item{{requests, q.Since.Add(time.Hour)}, {requests, q.Since.Add(2 * time.Hour)}}, Full: true}, nil
	}
	got, err := readList(t.Context(), t0, fetch, itemTime)
	if err != nil {
		t.Fatal(err)
	}
	if requests != maxRequestsPerList {
		t.Fatalf("requests = %d, want %d", requests, maxRequestsPerList)
	}
	if got.Complete {
		t.Fatal("list reported complete after the budget ran out")
	}
	if want := hours(2 * maxRequestsPerList); !got.Position.Equal(want) {
		t.Fatalf("position = %v, want %v", got.Position, want)
	}
}

// listScript is a forge.Reader whose ListIssues and ListComments answer each
// query with the page issues and comments give, and record the queries.
type listScript struct {
	forge.Reader
	issues   func(q forge.ListQuery) forge.IssuePage
	comments func(q forge.ListQuery) forge.CommentPage
	queries  []forge.ListQuery
}

func (s *listScript) ListIssues(_ context.Context, _ forge.Repo, q forge.ListQuery) (forge.IssuePage, error) {
	s.queries = append(s.queries, q)
	return s.issues(q), nil
}

func (s *listScript) ListComments(_ context.Context, _ forge.Repo, q forge.ListQuery) (forge.CommentPage, error) {
	s.queries = append(s.queries, q)
	return s.comments(q), nil
}

func listed(ref string, updated time.Time) forge.Issue {
	return forge.Issue{Ref: external.IssueRef{Ref: ref}, Open: true, Updated: updated}
}

// TestReadPositionNotModifiedKeepsPosition checks that a page answered not
// modified, carrying the entries the same request read before, leaves the
// position where it is.
func TestReadPositionNotModifiedKeepsPosition(t *testing.T) {
	since := hours(3)
	s := &listScript{issues: func(forge.ListQuery) forge.IssuePage {
		return forge.IssuePage{Issues: []forge.Issue{listed("1", since.Add(time.Minute))}, NotModified: true}
	}}
	got, err := readList(t.Context(), since, kinds{reader: s}.issuePage, issueUpdated)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Position.Equal(since) || !got.Complete || len(got.Entries) != 1 || len(s.queries) != 1 {
		t.Fatalf("got %+v after %d requests", got, len(s.queries))
	}
}

// TestReadPositionFullNotModifiedPageReadOn checks that a full page answered
// not modified is read on like any full page, so entries updated after it are
// read and the list is complete only at a page that is not full.
func TestReadPositionFullNotModifiedPageReadOn(t *testing.T) {
	since := hours(1)
	cached := []forge.Issue{listed("1", hours(2)), listed("2", hours(3))}
	s := &listScript{issues: func(q forge.ListQuery) forge.IssuePage {
		if q.Since.Equal(since) {
			return forge.IssuePage{Issues: cached, Full: true, NotModified: true}
		}
		return forge.IssuePage{Issues: []forge.Issue{cached[1], listed("3", hours(4))}}
	}}
	got, err := readList(t.Context(), since, kinds{reader: s}.issuePage, issueUpdated)
	if err != nil {
		t.Fatal(err)
	}
	want := []forge.ListQuery{{Since: since, Page: 1}, {Since: hours(3), Page: 1}}
	if !slices.Equal(s.queries, want) {
		t.Fatalf("queries = %+v, want %+v", s.queries, want)
	}
	if !slices.ContainsFunc(got.Entries, func(is forge.Issue) bool { return is.Ref.Ref == "3" }) {
		t.Fatalf("entries = %+v, want issue 3 of the restarted page", got.Entries)
	}
	if !got.Complete || !got.Position.Equal(hours(4).Add(-5*time.Minute)) {
		t.Fatalf("position = %v, complete = %v", got.Position, got.Complete)
	}
}

// TestReadPositionFilteredFullPageReadOn checks, for both lists, that a full
// page whose entries were all left out is read on from the page's latest
// update time, which also moves the position when nothing later is read.
func TestReadPositionFilteredFullPageReadOn(t *testing.T) {
	since, latest, later := hours(1), hours(2), hours(3)
	wantQueries := []forge.ListQuery{{Since: since, Page: 1}, {Since: latest, Page: 1}}
	for _, tc := range []struct {
		name         string
		nextEntries  bool
		wantPosition time.Time
	}{
		{"entries on the next page", true, later.Add(-5 * time.Minute)},
		{"empty next page", false, latest.Add(-5 * time.Minute)},
	} {
		t.Run("issues, "+tc.name, func(t *testing.T) {
			var next forge.IssuePage
			if tc.nextEntries {
				next = forge.IssuePage{Issues: []forge.Issue{listed("1", later)}, Latest: later}
			}
			s := &listScript{issues: func(q forge.ListQuery) forge.IssuePage {
				if q.Since.Equal(since) {
					return forge.IssuePage{Full: true, Latest: latest}
				}
				return next
			}}
			got, err := readList(t.Context(), since, kinds{reader: s}.issuePage, issueUpdated)
			checkRead(t, got, err, s.queries, wantQueries, len(next.Issues), tc.wantPosition)
		})
		t.Run("comments, "+tc.name, func(t *testing.T) {
			var next forge.CommentPage
			if tc.nextEntries {
				next = forge.CommentPage{Comments: []forge.Comment{{Updated: later}}, Latest: later}
			}
			s := &listScript{comments: func(q forge.ListQuery) forge.CommentPage {
				if q.Since.Equal(since) {
					return forge.CommentPage{Full: true, Latest: latest}
				}
				return next
			}}
			got, err := readList(t.Context(), since, kinds{reader: s}.commentPage, commentUpdated)
			checkRead(t, got, err, s.queries, wantQueries, len(next.Comments), tc.wantPosition)
		})
	}
}

func checkRead[T any](t *testing.T, got listRead[T], err error, queries, wantQueries []forge.ListQuery, wantEntries int, wantPosition time.Time) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(queries, wantQueries) {
		t.Fatalf("queries = %+v, want %+v", queries, wantQueries)
	}
	if len(got.Entries) != wantEntries || !got.Complete || !got.Position.Equal(wantPosition) {
		t.Fatalf("entries = %d, complete = %v, position = %v; want %d, true, %v", len(got.Entries), got.Complete, got.Position, wantEntries, wantPosition)
	}
}

func TestReadPositionErrorKeepsPosition(t *testing.T) {
	boom := errors.New("boom")
	d := &listDouble{pageSize: 2, failAt: 2, err: boom, items: []item{{1, hours(1)}, {2, hours(2)}, {3, hours(3)}}}
	got, err := readList(t.Context(), t0, d.fetch, itemTime)
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	if !got.Position.Equal(t0) || got.Complete {
		t.Fatalf("got %+v", got)
	}
}
