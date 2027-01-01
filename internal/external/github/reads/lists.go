package reads

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const (
	markerPrefix = "<!-- deepflow-item: "
	markerSuffix = " -->"
)

type rawIssue struct {
	Number      int64           `json:"number"`
	HTMLURL     string          `json:"html_url"`
	State       string          `json:"state"`
	StateReason *string         `json:"state_reason"`
	Body        *string         `json:"body"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	PullRequest json.RawMessage `json:"pull_request"`
}

type rawComment struct {
	ID        int64     `json:"id"`
	HTMLURL   string    `json:"html_url"`
	IssueURL  string    `json:"issue_url"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
	User      struct {
		Login string `json:"login"`
	} `json:"user"`
}

// ListIssues lists one page of the repository's issues by update time,
// oldest first, pull requests left out. Full and Latest are decided on the
// entries GitHub returned, before pull requests are dropped. A not-modified
// reply gives the page of the cached body.
func (r *Reader) ListIssues(ctx context.Context, repo forge.Repo, q forge.ListQuery) (forge.IssuePage, error) {
	var raw []rawIssue
	notModified, err := r.listPage(ctx, repo, "/issues", q, "issues", &raw)
	if err != nil {
		return forge.IssuePage{}, err
	}
	page := forge.IssuePage{Full: len(raw) >= perPage, NotModified: notModified}
	for _, in := range raw {
		if in.UpdatedAt.After(page.Latest) {
			page.Latest = in.UpdatedAt
		}
		if len(in.PullRequest) > 0 && string(in.PullRequest) != "null" {
			continue
		}
		issue := forge.Issue{
			Ref:     external.IssueRef{Ref: strconv.FormatInt(in.Number, 10), URL: in.HTMLURL},
			Open:    in.State == "open",
			Created: in.CreatedAt,
			Updated: in.UpdatedAt,
		}
		if in.Body != nil {
			issue.Item = issueMarker(*in.Body)
		}
		if !issue.Open {
			reason := ""
			if in.StateReason != nil {
				reason = *in.StateReason
			}
			issue.CloseReason = closeReason(reason)
		}
		page.Issues = append(page.Issues, issue)
	}
	return page, nil
}

// ListComments lists one page of the repository's issue comments with the
// ordering, selection and paging of ListIssues. Comments on pull requests
// are left out.
func (r *Reader) ListComments(ctx context.Context, repo forge.Repo, q forge.ListQuery) (forge.CommentPage, error) {
	var raw []rawComment
	notModified, err := r.listPage(ctx, repo, "/issues/comments", q, "comments", &raw)
	if err != nil {
		return forge.CommentPage{}, err
	}
	page := forge.CommentPage{Full: len(raw) >= perPage, NotModified: notModified}
	for _, c := range raw {
		if c.UpdatedAt.After(page.Latest) {
			page.Latest = c.UpdatedAt
		}
		pageURL, _, _ := strings.Cut(c.HTMLURL, "#")
		if isPullRequestURL(pageURL) {
			continue
		}
		num := c.IssueURL[strings.LastIndex(c.IssueURL, "/")+1:]
		if checkRef(num) != nil {
			return forge.CommentPage{}, fmt.Errorf("reads: comment %d: issue_url %q has no issue number", c.ID, c.IssueURL)
		}
		page.Comments = append(page.Comments, forge.Comment{
			Comment: external.Comment{
				ID:     strconv.FormatInt(c.ID, 10),
				URL:    c.HTMLURL,
				Author: c.User.Login,
				At:     c.CreatedAt,
			},
			Issue:   external.IssueRef{Ref: num, URL: pageURL},
			Updated: c.UpdatedAt,
		})
	}
	return page, nil
}

// listPage reads one page of the list at suffix below the repository into v,
// the cached body when GitHub answered not modified, and reports whether it
// did.
func (r *Reader) listPage(ctx context.Context, repo forge.Repo, suffix string, q forge.ListQuery, list string, v any) (bool, error) {
	base, err := repoPath(repo)
	if err != nil {
		return false, err
	}
	if q.Page < 1 {
		return false, fmt.Errorf("%w: page %d", external.ErrInvalid, q.Page)
	}
	query := url.Values{}
	query.Set("sort", "updated")
	query.Set("direction", "asc")
	query.Set("per_page", strconv.Itoa(perPage))
	query.Set("page", strconv.Itoa(q.Page))
	if !q.Since.IsZero() {
		query.Set("since", q.Since.UTC().Truncate(time.Second).Format("2006-01-02T15:04:05Z"))
	}
	if suffix == "/issues" {
		query.Set("state", "all")
	}
	path := base + suffix
	status, body, err := r.t.Get(ctx, path, query, !q.Fresh)
	if err != nil {
		return false, err
	}
	notModified := status == http.StatusNotModified
	if !notModified && (status < 200 || status > 299) {
		return false, fmt.Errorf("reads: GET %s: unexpected status %d", path, status)
	}
	if err = json.Unmarshal(body, v); err != nil {
		return false, fmt.Errorf("reads: read %s: decode reply: %w", list, err)
	}
	return notModified, nil
}

// isPullRequestURL reports whether u, a web link without fragment, names a
// pull request.
func isPullRequestURL(u string) bool {
	parsed, err := url.Parse(u)
	if err != nil {
		return false
	}
	segs := strings.Split(strings.Trim(parsed.Path, "/"), "/")
	return len(segs) >= 2 && segs[len(segs)-2] == "pull"
}

// closeReason maps GitHub's state_reason of a closed issue.
func closeReason(stateReason string) external.CloseReason {
	switch stateReason {
	case "not_planned", "duplicate":
		return external.CloseNotPlanned
	}
	return external.CloseCompleted
}

// issueMarker returns the item named by the marker lines of body, empty
// unless the lines name exactly one valid item.
func issueMarker(body string) ids.ItemID {
	var found ids.ItemID
	conflict := false
	for line := range strings.Lines(body) {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, markerPrefix) || !strings.HasSuffix(line, markerSuffix) || len(line) < len(markerPrefix)+len(markerSuffix) {
			continue
		}
		item, err := ids.Parse[ids.ItemID](line[len(markerPrefix) : len(line)-len(markerSuffix)])
		if err != nil {
			continue
		}
		if found != "" && found != item {
			conflict = true
		}
		found = item
	}
	if conflict {
		return ""
	}
	return found
}
