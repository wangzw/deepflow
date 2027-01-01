package writes

import (
	"context"
	"fmt"
	"maps"
	"net/url"
	"strconv"
	"strings"
	"unicode"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const (
	// perPage is the page size asked of GitHub's lists.
	perPage = 100
	// maxPages is the most pages a multi-page read reads.
	maxPages = 10
)

// repository is a checked repository path.
type repository struct {
	owner, name string
}

// parseRepo returns the owner and name of repo. A path that is not
// owner/name, or whose owner or name is ".", ".." or holds a control
// character, gives an error wrapping external.ErrInvalid.
func parseRepo(repo forge.Repo) (repository, error) {
	owner, name, ok := strings.Cut(repo.Path, "/")
	if !ok || !validSegment(owner) || !validSegment(name) || strings.Contains(name, "/") ||
		strings.IndexFunc(repo.Path, unicode.IsControl) >= 0 {
		return repository{}, fmt.Errorf("%w: repository path %q is not owner/name", external.ErrInvalid, repo.Path)
	}
	return repository{owner: owner, name: name}, nil
}

// path returns the request path /repos/{owner}/{name} followed by segs, each
// of them escaped with url.PathEscape.
func (r repository) path(segs ...string) string {
	var b strings.Builder
	b.WriteString("/repos/")
	b.WriteString(url.PathEscape(r.owner))
	b.WriteByte('/')
	b.WriteString(url.PathEscape(r.name))
	for _, s := range segs {
		b.WriteByte('/')
		b.WriteString(url.PathEscape(s))
	}
	return b.String()
}

// branchRefPath returns the request path of the branch's ref,
// /repos/{owner}/{name}/git/refs/heads/{branch}, each segment of the branch
// escaped and the slashes between them kept.
func (r repository) branchRefPath(branch string) string {
	segs := append([]string{"git", "refs", "heads"}, strings.Split(branch, "/")...)
	return r.path(segs...)
}

// refNumber returns the number a ref names. A ref that is not a decimal
// number of ASCII digits fitting int64 gives an error wrapping
// external.ErrInvalid.
func refNumber(ref string) (int64, error) {
	if ref == "" || strings.TrimLeft(ref, "0123456789") != "" {
		return 0, fmt.Errorf("%w: ref %q is not a decimal number", external.ErrInvalid, ref)
	}
	n, err := strconv.ParseInt(ref, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: ref %q is out of range", external.ErrInvalid, ref)
	}
	return n, nil
}

// refText returns the ref of number n.
func refText(n int64) string {
	return strconv.FormatInt(n, 10)
}

// checkBranch returns an error wrapping external.ErrInvalid when branch has an
// empty, "." or ".." segment or a control character.
func checkBranch(branch string) error {
	for _, seg := range strings.Split(branch, "/") {
		if !validSegment(seg) {
			return fmt.Errorf("%w: branch name %q has an empty, \".\" or \"..\" segment", external.ErrInvalid, branch)
		}
	}
	if strings.IndexFunc(branch, unicode.IsControl) >= 0 {
		return fmt.Errorf("%w: branch name %q has a control character", external.ErrInvalid, branch)
	}
	return nil
}

// checkCommit returns an error wrapping external.ErrInvalid when commit is not
// 40 or 64 lowercase hexadecimal digits.
func checkCommit(commit string) error {
	if (len(commit) != 40 && len(commit) != 64) || strings.TrimLeft(commit, "0123456789abcdef") != "" {
		return fmt.Errorf("%w: commit id %q is not 40 or 64 lowercase hexadecimal digits", external.ErrInvalid, commit)
	}
	return nil
}

// checkItem returns an error wrapping external.ErrInvalid when item is not
// canonical UUID text.
func checkItem(item ids.ItemID) error {
	if _, err := ids.Parse[ids.ItemID](string(item)); err != nil {
		return fmt.Errorf("%w: item %q: %w", external.ErrInvalid, item, err)
	}
	return nil
}

func validSegment(s string) bool {
	return s != "" && s != "." && s != ".."
}

// markerLine returns the line that marks an issue as opened for item.
func markerLine(item ids.ItemID) string {
	return "<!-- deepflow-item: " + string(item) + " -->"
}

// markedBody returns body, a blank line and the marker line of item, or the
// marker line alone when body is empty. An item that is not canonical UUID
// text gives an error wrapping external.ErrInvalid.
func markedBody(body string, item ids.ItemID) (string, error) {
	if err := checkItem(item); err != nil {
		return "", err
	}
	if body == "" {
		return markerLine(item), nil
	}
	return body + "\n\n" + markerLine(item), nil
}

// readPages calls read with pages 1, 2, … while read reports a full page and
// returns the first error read returns. When page maxPages is full it reads
// no further and returns an error naming list.
func readPages(list string, read func(page int) (full bool, err error)) error {
	for page := 1; page <= maxPages; page++ {
		full, err := read(page)
		if err != nil || !full {
			return err
		}
	}
	return fmt.Errorf("%s: more than %d pages", list, maxPages)
}

// pageQuery returns a copy of q that asks for page of perPage entries.
func pageQuery(q url.Values, page int) url.Values {
	p := make(url.Values, len(q)+2)
	maps.Copy(p, q)
	p.Set("per_page", strconv.Itoa(perPage))
	p.Set("page", strconv.Itoa(page))
	return p
}

// getPages reads the list at path with query page by page as readPages does.
// decode takes the body of one page and returns its number of entries; a page
// of perPage entries is full. The errors of the transport and of decode are
// returned unchanged.
func (w *Writer) getPages(ctx context.Context, list, path string, query url.Values, decode func(body []byte) (int, error)) error {
	return readPages(list, func(page int) (bool, error) {
		_, body, err := w.transport.Get(ctx, path, pageQuery(query, page), false)
		if err != nil {
			return false, err
		}
		n, err := decode(body)
		if err != nil {
			return false, err
		}
		return n == perPage, nil
	})
}
