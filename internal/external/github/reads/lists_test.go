package reads

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const (
	issuesPath   = repoAPI + "/issues"
	commentsPath = repoAPI + "/issues/comments"
	itemA        = "01234567-89ab-7def-8123-456789abcdef"
	itemB        = "11234567-89ab-7def-8123-456789abcdef"
)

func issueQuery(page, since string) map[string]string {
	m := map[string]string{"sort": "updated", "direction": "asc", "per_page": "100", "page": page, "state": "all"}
	if since != "" {
		m["since"] = since
	}
	return m
}

func queryOf(m map[string]string) map[string][]string {
	q := map[string][]string{}
	for k, v := range m {
		q[k] = []string{v}
	}
	return q
}

func TestListIssuesSince(t *testing.T) {
	since := time.Date(2027, 1, 1, 12, 30, 45, 999_000_000, time.FixedZone("x", 8*3600))
	tests := []struct {
		name  string
		q     forge.ListQuery
		query map[string]string
		cond  string
	}{
		{"zero since", forge.ListQuery{Page: 1}, issueQuery("1", ""), " (conditional)"},
		{"truncated since", forge.ListQuery{Since: since, Page: 3}, issueQuery("3", "2027-01-01T04:30:45Z"), " (conditional)"},
		{"fresh", forge.ListQuery{Page: 2, Fresh: true}, issueQuery("2", ""), ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFake(t)
			q := queryOf(tc.query)
			f.replyJSON(issuesPath, q, []rawIssue{})
			page, err := New(f, nil).ListIssues(t.Context(), probeRepo, tc.q)
			if err != nil {
				t.Fatalf("ListIssues: %v", err)
			}
			if page.Full || page.NotModified || len(page.Issues) != 0 {
				t.Errorf("page = %+v; want empty", page)
			}
			wantRequests(t, f, requestKey(issuesPath, q)+tc.cond)
		})
	}
	t.Run("invalid", func(t *testing.T) {
		f := newFake(t)
		if _, err := New(f, nil).ListIssues(t.Context(), probeRepo, forge.ListQuery{}); !errors.Is(err, external.ErrInvalid) {
			t.Errorf("page 0: err = %v; want ErrInvalid", err)
		}
		wantRequests(t, f)
	})
}

// TestListIssuesExcludesPullRequests checks that pull requests are left out
// of the page but count for Full and Latest.
func TestListIssuesExcludesPullRequests(t *testing.T) {
	base := time.Date(2027, 1, 1, 4, 0, 0, 0, time.UTC)
	var raw []map[string]any
	for i := 1; i <= 100; i++ {
		e := map[string]any{
			"number": i, "html_url": "https://github.com/probe-owner/probe-repo/issues/x", "state": "open", "body": nil,
			"updated_at": base.Add(time.Duration(i) * time.Second),
		}
		if i == 7 || i == 100 {
			e["pull_request"] = map[string]any{"url": "u"}
		}
		raw = append(raw, e)
	}
	f := newFake(t)
	f.replyJSON(issuesPath, queryOf(issueQuery("1", "")), raw)
	page, err := New(f, nil).ListIssues(t.Context(), probeRepo, forge.ListQuery{Page: 1})
	if err != nil {
		t.Fatalf("ListIssues: %v", err)
	}
	if !page.Full || len(page.Issues) != 98 {
		t.Errorf("Full = %v, issues = %d; want true, 98", page.Full, len(page.Issues))
	}
	if want := base.Add(100 * time.Second); !page.Latest.Equal(want) {
		t.Errorf("Latest = %v; want %v, the update time of pull request 100", page.Latest, want)
	}
	for _, in := range page.Issues {
		if in.Ref.Ref == "7" || in.Ref.Ref == "100" {
			t.Errorf("pull request %s listed", in.Ref.Ref)
		}
	}
}

// TestListIssuesNotModified checks that a not-modified reply gives the page
// of the cached body the transport returns with it, marked NotModified.
func TestListIssuesNotModified(t *testing.T) {
	var issues []map[string]any
	for i := 1; i <= 100; i++ {
		issues = append(issues, map[string]any{"number": i, "html_url": "u", "state": "open"})
	}
	cachedIssues, err := json.Marshal(issues)
	if err != nil {
		t.Fatal(err)
	}
	f := newFake(t)
	f.reply(issuesPath, queryOf(issueQuery("1", "")), http.StatusNotModified, cachedIssues)
	page, err := New(f, nil).ListIssues(t.Context(), probeRepo, forge.ListQuery{Page: 1})
	if err != nil {
		t.Fatalf("ListIssues: %v", err)
	}
	if !page.NotModified || !page.Full || len(page.Issues) != 100 {
		t.Errorf("NotModified = %v, Full = %v, issues = %d; want true, true, 100", page.NotModified, page.Full, len(page.Issues))
	}

	cachedComments, err := json.Marshal([]map[string]any{{
		"id": 9, "html_url": "https://github.com/probe-owner/probe-repo/issues/3#issuecomment-9",
		"issue_url": "https://api.github.com/repos/probe-owner/probe-repo/issues/3", "user": map[string]any{"login": "a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	f.reply(commentsPath, queryOf(map[string]string{"sort": "updated", "direction": "asc", "per_page": "100", "page": "1"}), http.StatusNotModified, cachedComments)
	cp, err := New(f, nil).ListComments(t.Context(), probeRepo, forge.ListQuery{Page: 1})
	if err != nil || !cp.NotModified || cp.Full || len(cp.Comments) != 1 || cp.Comments[0].ID != "9" {
		t.Errorf("comments = %+v, %v; want comment 9, NotModified", cp, err)
	}
}

func TestIssueMarker(t *testing.T) {
	line := func(id string) string { return "<!-- deepflow-item: " + id + " -->" }
	tests := []struct {
		name, body, want string
	}{
		{"golden", "text\n" + line(itemA) + "\nmore", itemA},
		{"golden only", line(itemA), itemA},
		{"crlf", "text\r\n" + line(itemA) + "\r\n", itemA},
		{"none", "no marker here", ""},
		{"invalid id", line("not-an-id"), ""},
		{"two items", line(itemA) + "\n" + line(itemB), ""},
		{"two items then first again", line(itemA) + "\n" + line(itemB) + "\n" + line(itemA), ""},
		{"same item twice", line(itemA) + "\n" + line(itemA), itemA},
		{"invalid and valid", line("bad") + "\n" + line(itemA), itemA},
		{"not a line of its own", "x " + line(itemA), ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := issueMarker(tc.body); got != ids.ItemID(tc.want) {
				t.Errorf("issueMarker = %q; want %q", got, tc.want)
			}
		})
	}
	if got := issueMarker(line(itemA)); got != "01234567-89ab-7def-8123-456789abcdef" {
		t.Errorf("golden line gave %q", got)
	}
}

func TestCloseReasonMapping(t *testing.T) {
	str := func(s string) any { return s }
	tests := []struct {
		name   string
		state  string
		reason any
		want   external.CloseReason
	}{
		{"completed", "closed", str("completed"), external.CloseCompleted},
		{"not planned", "closed", str("not_planned"), external.CloseNotPlanned},
		{"duplicate", "closed", str("duplicate"), external.CloseNotPlanned},
		{"null", "closed", nil, external.CloseCompleted},
		{"unknown", "closed", str("something_new"), external.CloseCompleted},
		{"open", "open", str("not_planned"), ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFake(t)
			f.replyJSON(issuesPath, queryOf(issueQuery("1", "")), []map[string]any{
				{"number": 5, "html_url": "u", "state": tc.state, "state_reason": tc.reason},
			})
			page, err := New(f, nil).ListIssues(t.Context(), probeRepo, forge.ListQuery{Page: 1})
			if err != nil || len(page.Issues) != 1 {
				t.Fatalf("ListIssues = %+v, %v", page, err)
			}
			if got := page.Issues[0]; got.CloseReason != tc.want || got.Open != (tc.state == "open") {
				t.Errorf("issue = %+v; want reason %q", got, tc.want)
			}
		})
	}
}

func TestListIssuesSample(t *testing.T) {
	f := newFake(t)
	f.replyFile(issuesPath, queryOf(issueQuery("1", "")), "q3-issues-per-page-5-p1")
	page, err := New(f, nil).ListIssues(t.Context(), probeRepo, forge.ListQuery{Page: 1})
	if err != nil {
		t.Fatalf("ListIssues: %v", err)
	}
	if page.Full || len(page.Issues) != 5 {
		t.Fatalf("Full = %v, issues = %d; want false, 5", page.Full, len(page.Issues))
	}
	first := page.Issues[0]
	want := forge.Issue{
		Ref:     external.IssueRef{Ref: "27", URL: "https://github.com/probe-owner/probe-repo/issues/27"},
		Open:    true,
		Created: time.Date(2027, 1, 1, 4, 50, 29, 0, time.UTC),
		Updated: time.Date(2027, 1, 1, 4, 50, 29, 0, time.UTC),
	}
	if first != want {
		t.Errorf("first = %+v; want %+v", first, want)
	}
	if last := page.Issues[4]; last.Ref.Ref != "23" || !last.Open {
		t.Errorf("last = %+v", last)
	}
	if u := page.Issues[2]; !u.Updated.After(u.Created) {
		t.Errorf("issue 25 updated %v not after created %v", u.Updated, u.Created)
	}
}

func TestListComments(t *testing.T) {
	commentQuery := func(page, since string) map[string][]string {
		m := issueQuery(page, since)
		delete(m, "state")
		return queryOf(m)
	}
	t.Run("sample", func(t *testing.T) {
		f := newFake(t)
		q := commentQuery("1", "2027-01-01T04:46:00Z")
		f.replyFile(commentsPath, q, "q3-comment-t1-poll-1")
		since := time.Date(2027, 1, 1, 4, 46, 0, 500, time.UTC)
		page, err := New(f, nil).ListComments(t.Context(), probeRepo, forge.ListQuery{Since: since, Page: 1})
		if err != nil {
			t.Fatalf("ListComments: %v", err)
		}
		wantRequests(t, f, requestKey(commentsPath, q)+" (conditional)")
		if page.Full || len(page.Comments) != 1 {
			t.Fatalf("page = %+v", page)
		}
		want := forge.Comment{
			Comment: external.Comment{
				ID:     "8273311561",
				URL:    "https://github.com/probe-owner/probe-repo/issues/25#issuecomment-8273311561",
				Author: "probe-owner",
				At:     time.Date(2027, 1, 1, 4, 46, 15, 0, time.UTC),
			},
			Issue:   external.IssueRef{Ref: "25", URL: "https://github.com/probe-owner/probe-repo/issues/25"},
			Updated: time.Date(2027, 1, 1, 4, 46, 15, 0, time.UTC),
		}
		if page.Comments[0] != want {
			t.Errorf("comment = %+v; want %+v", page.Comments[0], want)
		}
	})
	t.Run("pull request comment dropped", func(t *testing.T) {
		f := newFake(t)
		base := time.Date(2027, 1, 1, 4, 0, 0, 0, time.UTC)
		mk := func(id int, kind string) map[string]any {
			return map[string]any{
				"id": id, "html_url": "https://github.com/probe-owner/probe-repo/" + kind + "/3#issuecomment-" + strings.Repeat("9", 3),
				"issue_url":  "https://api.github.com/repos/probe-owner/probe-repo/issues/3",
				"user":       map[string]any{"login": "a"},
				"updated_at": base.Add(time.Duration(id) * time.Minute),
			}
		}
		f.replyJSON(commentsPath, commentQuery("2", ""), []map[string]any{mk(2, "issues"), mk(3, "pull")})
		page, err := New(f, nil).ListComments(t.Context(), probeRepo, forge.ListQuery{Page: 2, Fresh: true})
		if err != nil {
			t.Fatalf("ListComments: %v", err)
		}
		if len(page.Comments) != 1 || page.Comments[0].ID != "2" {
			t.Errorf("comments = %+v; want only comment 2", page.Comments)
		}
		if want := base.Add(3 * time.Minute); !page.Latest.Equal(want) {
			t.Errorf("Latest = %v; want %v, the update time of the pull request comment", page.Latest, want)
		}
		if page.Full {
			t.Error("Full = true for two entries")
		}
		wantRequests(t, f, requestKey(commentsPath, commentQuery("2", "")))
	})
	t.Run("transport error", func(t *testing.T) {
		f := newFake(t)
		f.fail(commentsPath, commentQuery("1", ""), 0, errUnreachable)
		if _, err := New(f, nil).ListComments(t.Context(), probeRepo, forge.ListQuery{Page: 1}); !errors.Is(err, external.ErrUnreachable) {
			t.Errorf("err = %v; want ErrUnreachable", err)
		}
	})
}
