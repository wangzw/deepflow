package writes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const goldenMarker = "<!-- deepflow-item: 01234567-89ab-7def-8123-456789abcdef -->"

// TestMarkerLine checks the marker line of an item and the issue body with
// and without the caller's text, and that an item that is not canonical UUID
// text is refused.
func TestMarkerLine(t *testing.T) {
	item := ids.ItemID("01234567-89ab-7def-8123-456789abcdef")
	if got := markerLine(item); got != goldenMarker {
		t.Errorf("markerLine = %q, want %q", got, goldenMarker)
	}
	for _, tc := range []struct{ body, want string }{
		{"", goldenMarker},
		{"Fix the flaky test.", "Fix the flaky test.\n\n" + goldenMarker},
		{"First line.\n\nSecond line.\n", "First line.\n\nSecond line.\n\n\n" + goldenMarker},
	} {
		got, err := markedBody(tc.body, item)
		if err != nil || got != tc.want {
			t.Errorf("markedBody(%q) = %q, %v; want %q, nil", tc.body, got, err, tc.want)
		}
	}
	for _, bad := range []ids.ItemID{"", "01234567-89AB-7DEF-8123-456789ABCDEF", "x -->\n<!-- deepflow-item: y"} {
		if got, err := markedBody("body", bad); !errors.Is(err, external.ErrInvalid) {
			t.Errorf("markedBody with item %q = %q, %v; want an error wrapping ErrInvalid", bad, got, err)
		}
	}
}

// TestRefNumbers checks that refs of decimal digits fitting int64 are accepted
// and every other ref is refused with ErrInvalid.
func TestRefNumbers(t *testing.T) {
	for _, tc := range []struct {
		ref  string
		want int64
	}{
		{"1", 1},
		{"12", 12},
		{"9223372036854775807", 9223372036854775807},
	} {
		got, err := refNumber(tc.ref)
		if err != nil || got != tc.want {
			t.Errorf("refNumber(%q) = %d, %v; want %d, nil", tc.ref, got, err, tc.want)
		}
		if text := refText(got); text != tc.ref {
			t.Errorf("refText(%d) = %q, want %q", got, text, tc.ref)
		}
	}
	for _, bad := range []string{
		"", "+12", "-12", "12a", " 12", "12 ", "1.5", "0x1f", "１２", "9223372036854775808", "99999999999999999999",
	} {
		if got, err := refNumber(bad); !errors.Is(err, external.ErrInvalid) {
			t.Errorf("refNumber(%q) = %d, %v; want an error wrapping ErrInvalid", bad, got, err)
		}
	}
}

// TestRequestPaths checks that the owner, the name and every segment of a
// branch are escaped and the slashes of the branch kept.
func TestRequestPaths(t *testing.T) {
	plain, err := parseRepo(forge.Repo{Path: "octo-org/hello.world"})
	if err != nil {
		t.Fatalf("parseRepo: %v", err)
	}
	odd, err := parseRepo(forge.Repo{Path: "some owner/re%po?#"})
	if err != nil {
		t.Fatalf("parseRepo: %v", err)
	}
	for _, tc := range []struct{ got, want string }{
		{plain.path("issues"), "/repos/octo-org/hello.world/issues"},
		{plain.path("issues", refText(12), "sub_issues"), "/repos/octo-org/hello.world/issues/12/sub_issues"},
		{odd.path("pulls", "7"), "/repos/some%20owner/re%25po%3F%23/pulls/7"},
		{odd.path("a/b"), "/repos/some%20owner/re%25po%3F%23/a%2Fb"},
		{plain.branchRefPath("main"), "/repos/octo-org/hello.world/git/refs/heads/main"},
		{plain.branchRefPath("deepflow/seg-1/x y"), "/repos/octo-org/hello.world/git/refs/heads/deepflow/seg-1/x%20y"},
		{odd.branchRefPath("feat/%2F?#/ü"), "/repos/some%20owner/re%25po%3F%23/git/refs/heads/feat/%252F%3F%23/%C3%BC"},
	} {
		if tc.got != tc.want {
			t.Errorf("path = %q, want %q", tc.got, tc.want)
		}
	}
}

// TestArgumentChecks checks the rules for repository paths, branch names and
// commit ids.
func TestArgumentChecks(t *testing.T) {
	t.Run("repository", func(t *testing.T) {
		for _, good := range []string{"o/r", "octo-org/hello.world", "a-b/.github"} {
			if _, err := parseRepo(forge.Repo{Path: good}); err != nil {
				t.Errorf("parseRepo(%q) = %v, want nil", good, err)
			}
		}
		for _, bad := range []string{"", "o", "o/", "/r", "o/r/x", "./r", "../r", "o/.", "o/..", "o\x00/r", "o/r\n"} {
			if _, err := parseRepo(forge.Repo{Path: bad}); !errors.Is(err, external.ErrInvalid) {
				t.Errorf("parseRepo(%q) = %v, want an error wrapping ErrInvalid", bad, err)
			}
		}
	})
	t.Run("branch", func(t *testing.T) {
		for _, good := range []string{"main", "feature/x", "release/1.2", "deepflow/seg-0123", "a..b/.c/d.", "ü/x y"} {
			if err := checkBranch(good); err != nil {
				t.Errorf("checkBranch(%q) = %v, want nil", good, err)
			}
		}
		for _, bad := range []string{
			"", "/main", "main/", "a//b", ".", "..", "./a", "a/.", "a/./b", "a/../b",
			"a\x00b", "a\tb", "a\nb", "a\x7fb", "a\u0085b",
		} {
			if err := checkBranch(bad); !errors.Is(err, external.ErrInvalid) {
				t.Errorf("checkBranch(%q) = %v, want an error wrapping ErrInvalid", bad, err)
			}
		}
	})
	t.Run("commit", func(t *testing.T) {
		sha1 := strings.Repeat("0123456789abcdef", 3)[:40]
		sha256 := strings.Repeat("0123456789abcdef", 4)
		for _, good := range []string{sha1, sha256} {
			if err := checkCommit(good); err != nil {
				t.Errorf("checkCommit(%q) = %v, want nil", good, err)
			}
		}
		for _, bad := range []string{
			"", sha1[:39], sha1 + "0", sha256[:63], sha256 + "0", strings.ToUpper(sha1),
			sha1[:39] + "g", sha256[:63] + " ", "main",
		} {
			if err := checkCommit(bad); !errors.Is(err, external.ErrInvalid) {
				t.Errorf("checkCommit(%q) = %v, want an error wrapping ErrInvalid", bad, err)
			}
		}
	})
}

// TestPageLoop checks that a multi-page read asks for 100 entries per page,
// keeps the caller's query, stops at the first page that is not full, stops
// with an error naming the list after ten full pages and returns the errors
// of the transport and of decoding unchanged.
func TestPageLoop(t *testing.T) {
	ctx := context.Background()
	path := repository{owner: "o", name: "r"}.path("pulls")
	pageQ := func(i int) url.Values { return values("state", "all", "per_page", "100", "page", strconv.Itoa(i)) }
	entries := func(t *testing.T, n int) fakeReply { return replyJSON(t, http.StatusOK, make([]struct{}, n)) }
	read := func(tr *fakeTransport, total *int) error {
		query := values("state", "all")
		err := New(tr, nil, nil).getPages(ctx, "pull requests", path, query, func(body []byte) (int, error) {
			var list []json.RawMessage
			if err := json.Unmarshal(body, &list); err != nil {
				return 0, fmt.Errorf("decode: %w", err)
			}
			*total += len(list)
			return len(list), nil
		})
		if len(query) != 1 {
			t.Errorf("caller's query changed to %v", query)
		}
		return err
	}

	t.Run("stops at a page that is not full", func(t *testing.T) {
		tr := newFakeTransport(t)
		tr.on(http.MethodGet, path, pageQ(1), entries(t, 100))
		tr.on(http.MethodGet, path, pageQ(2), entries(t, 100))
		tr.on(http.MethodGet, path, pageQ(3), entries(t, 5))
		total := 0
		if err := read(tr, &total); err != nil {
			t.Fatalf("getPages = %v, want nil", err)
		}
		if n := len(tr.recorded()); total != 205 || n != 3 {
			t.Errorf("read %d entries in %d calls, want 205 in 3", total, n)
		}
	})

	t.Run("ten full pages", func(t *testing.T) {
		tr := newFakeTransport(t)
		for i := 1; i <= 11; i++ {
			tr.on(http.MethodGet, path, pageQ(i), entries(t, 100))
		}
		total := 0
		if err := read(tr, &total); err == nil || !strings.Contains(err.Error(), "pull requests") {
			t.Errorf("getPages = %v, want an error naming the list", err)
		}
		if n := len(tr.recorded()); n != 10 {
			t.Errorf("made %d calls, want 10", n)
		}
	})

	t.Run("errors unchanged", func(t *testing.T) {
		unreachable := fmt.Errorf("fake transport: %w", external.ErrUnreachable)
		tr := newFakeTransport(t)
		tr.on(http.MethodGet, path, pageQ(1), entries(t, 100))
		tr.on(http.MethodGet, path, pageQ(2), failure(0, unreachable))
		total := 0
		if err := read(tr, &total); !errors.Is(err, unreachable) {
			t.Errorf("getPages = %v, want the transport's error", err)
		}

		tr = newFakeTransport(t)
		tr.on(http.MethodGet, path, pageQ(1), reply(http.StatusOK, "{"))
		var syntax *json.SyntaxError
		if err := read(tr, &total); !errors.As(err, &syntax) {
			t.Errorf("getPages = %v, want the decoding error", err)
		}
	})
}
