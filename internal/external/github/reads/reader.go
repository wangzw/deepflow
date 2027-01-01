// Package reads is the read side of the GitHub forge: repository, branch,
// list and check reads over the GitHub REST API. Requests go through a
// Transport and check data is judged by a Judge, both given to New.
package reads

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"strconv"
	"strings"
	"unicode"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// Transport sends GET requests to the GitHub REST API.
type Transport interface {
	// Get reads path, which lies below the API root, starts with "/" and is
	// already escaped, with query. A conditional read sends the validator
	// cached for the URL; when nothing changed it returns status 304, the
	// cached body and a nil error. status is the HTTP status whenever a reply
	// arrived and body the body of a 2xx reply. Failures wrap the sentinels
	// of package external.
	Get(ctx context.Context, path string, query url.Values, conditional bool) (status int, body []byte, err error)
}

// Judge judges the check data of one commit.
type Judge func(CheckData) (external.Conclusion, error)

// Reader reads GitHub. It keeps no state between calls and is safe for
// concurrent use when its Transport and Judge are.
type Reader struct {
	t     Transport
	judge Judge
}

// New returns a Reader that sends requests through t and judges check data
// with judge.
func New(t Transport, judge Judge) *Reader {
	return &Reader{t: t, judge: judge}
}

const (
	perPage  = 100
	maxPages = 10
)

func repoPath(repo forge.Repo) (string, error) {
	owner, name, ok := strings.Cut(repo.Path, "/")
	if !ok || !validRepoSegment(owner) || !validRepoSegment(name) {
		return "", fmt.Errorf("%w: repository path %q is not owner/name", external.ErrInvalid, repo.Path)
	}
	return "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(name), nil
}

func validRepoSegment(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
		default:
			return false
		}
	}
	return true
}

func checkBranch(branch string) error {
	for seg := range strings.SplitSeq(branch, "/") {
		if seg == "" || seg == "." || seg == ".." || strings.ContainsFunc(seg, unicode.IsControl) {
			return fmt.Errorf("%w: branch name %q", external.ErrInvalid, branch)
		}
	}
	return nil
}

func escapeBranch(branch string) string {
	segs := strings.Split(branch, "/")
	for i, s := range segs {
		segs[i] = url.PathEscape(s)
	}
	return strings.Join(segs, "/")
}

func checkCommit(commit string) error {
	if (len(commit) != 40 && len(commit) != 64) || strings.ContainsFunc(commit, notLowerHex) {
		return fmt.Errorf("%w: commit id %q", external.ErrInvalid, commit)
	}
	return nil
}

func notLowerHex(r rune) bool {
	return (r < '0' || r > '9') && (r < 'a' || r > 'f')
}

func checkRef(ref string) error {
	if ref == "" || ref[0] == '0' || strings.ContainsFunc(ref, notDigit) {
		return fmt.Errorf("%w: ref %q is not a decimal number", external.ErrInvalid, ref)
	}
	return nil
}

func notDigit(r rune) bool {
	return r < '0' || r > '9'
}

// get reads path with query without a conditional request and decodes the
// JSON body into v. Transport errors are returned unchanged.
func (r *Reader) get(ctx context.Context, path string, query url.Values, v any) error {
	status, body, err := r.t.Get(ctx, path, query, false)
	if err != nil {
		return err
	}
	if status < 200 || status > 299 {
		return fmt.Errorf("reads: GET %s: unexpected status %d", path, status)
	}
	if err = json.Unmarshal(body, v); err != nil {
		return fmt.Errorf("reads: GET %s: decode reply: %w", path, err)
	}
	return nil
}

// readPages reads the list at path page by page, perPage entries a page, and
// returns the entries that entries takes from each decoded page. It stops at
// the first page holding fewer than perPage entries; a list that still fills
// page maxPages is an error naming it.
func readPages[P, T any](ctx context.Context, r *Reader, list, path string, query url.Values, entries func(*P) []T) ([]T, error) {
	var all []T
	for page := 1; page <= maxPages; page++ {
		q := url.Values{}
		maps.Copy(q, query)
		q.Set("per_page", strconv.Itoa(perPage))
		q.Set("page", strconv.Itoa(page))
		var p P
		if err := r.get(ctx, path, q, &p); err != nil {
			return nil, err
		}
		got := entries(&p)
		all = append(all, got...)
		if len(got) < perPage {
			return all, nil
		}
	}
	return nil, fmt.Errorf("reads: %s fills %d pages of %d entries; longer lists are not read", list, maxPages, perPage)
}
