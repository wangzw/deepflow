package reads

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const (
	repoAPI  = "/repos/probe-owner/probe-repo"
	refMain  = repoAPI + "/git/ref/heads/main"
	headSHA  = "1782ec833afa44d365b93ccea65a256b052137e3"
	otherSHA = "0123456789abcdef0123456789abcdef01234567"
)

var probeRepo = forge.Repo{Path: "probe-owner/probe-repo"}

// TestReadRepo checks the repository read on sample q0-admin-repo, that a
// reply without the needed fields is an error, and that not found passes
// through.
func TestReadRepo(t *testing.T) {
	t.Run("sample", func(t *testing.T) {
		f := newFake(t)
		f.replyFile(repoAPI, nil, "q0-admin-repo")
		got, err := New(f, nil).ReadRepo(t.Context(), probeRepo)
		if err != nil {
			t.Fatalf("ReadRepo: %v", err)
		}
		want := forge.RepoInfo{ID: "1520141958", Path: "probe-owner/probe-repo", DefaultBranch: "main"}
		if got != want {
			t.Errorf("ReadRepo = %+v; want %+v", got, want)
		}
		wantRequests(t, f, "GET "+repoAPI)
	})
	t.Run("incomplete reply", func(t *testing.T) {
		f := newFake(t)
		f.replyJSON(repoAPI, nil, map[string]any{"id": 7, "full_name": "probe-owner/probe-repo"})
		if _, err := New(f, nil).ReadRepo(t.Context(), probeRepo); err == nil {
			t.Error("ReadRepo without default_branch succeeded")
		}
	})
	t.Run("not found", func(t *testing.T) {
		f := newFake(t)
		f.fail(repoAPI, nil, http.StatusNotFound, errNotFound)
		_, err := New(f, nil).ReadRepo(t.Context(), probeRepo)
		if !errors.Is(err, errNotFound) {
			t.Errorf("ReadRepo error = %v; want %v", err, errNotFound)
		}
	})
}

// TestHead checks the branch head read on sample q2-setup-ff-head, the
// repository read that confirms an absent branch, and the path of a branch
// whose name holds slashes and characters to escape.
func TestHead(t *testing.T) {
	cases := []struct {
		name     string
		branch   string
		script   func(f *fakeTransport)
		want     external.BranchHead
		wantErr  error
		requests []string
	}{
		{
			name:     "sample",
			branch:   "main",
			script:   func(f *fakeTransport) { f.replyFile(refMain, nil, "q2-setup-ff-head") },
			want:     external.BranchHead{Head: headSHA, Exists: true},
			requests: []string{"GET " + refMain},
		},
		{
			name:   "absent branch in a readable repository",
			branch: "main",
			script: func(f *fakeTransport) {
				f.fail(refMain, nil, http.StatusNotFound, errNotFound)
				f.replyFile(repoAPI, nil, "q0-admin-repo")
			},
			want:     external.BranchHead{Exists: false},
			requests: []string{"GET " + refMain, "GET " + repoAPI},
		},
		{
			name:   "repository not found",
			branch: "main",
			script: func(f *fakeTransport) {
				f.fail(refMain, nil, http.StatusNotFound, errNotFound)
				f.fail(repoAPI, nil, http.StatusNotFound, errNotFound)
			},
			wantErr:  external.ErrNotFound,
			requests: []string{"GET " + refMain, "GET " + repoAPI},
		},
		{
			name:   "repository read fails otherwise",
			branch: "main",
			script: func(f *fakeTransport) {
				f.fail(refMain, nil, http.StatusNotFound, errNotFound)
				f.fail(repoAPI, nil, http.StatusTooManyRequests, errRateLimited)
			},
			wantErr:  errRateLimited,
			requests: []string{"GET " + refMain, "GET " + repoAPI},
		},
		{
			name:   "slash in the branch name",
			branch: "feature/a b%#",
			script: func(f *fakeTransport) {
				f.replyJSON(repoAPI+"/git/ref/heads/feature/a%20b%25%23", nil,
					map[string]any{"object": map[string]any{"sha": otherSHA, "type": "commit"}})
			},
			want:     external.BranchHead{Head: otherSHA, Exists: true},
			requests: []string{"GET " + repoAPI + "/git/ref/heads/feature/a%20b%25%23"},
		},
		{
			name:   "reply names no commit",
			branch: "main",
			script: func(f *fakeTransport) {
				f.replyJSON(refMain, nil, map[string]any{"object": map[string]any{"sha": otherSHA, "type": "tag"}})
			},
			wantErr:  errAny,
			requests: []string{"GET " + refMain},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFake(t)
			tc.script(f)
			got, err := New(f, nil).Head(t.Context(), probeRepo, tc.branch)
			checkErr(t, err, tc.wantErr)
			if err == nil && got != tc.want {
				t.Errorf("Head = %+v; want %+v", got, tc.want)
			}
			wantRequests(t, f, tc.requests...)
		})
	}
}

// TestContains checks that a commit equal to the head needs no compare, the
// mapping of the compare states, and the answers for a commit GitHub does not
// know and for an absent branch.
func TestContains(t *testing.T) {
	compare := repoAPI + "/compare/" + otherSHA + "..." + headSHA
	t.Run("commit is the head", func(t *testing.T) {
		f := newFake(t)
		f.replyFile(refMain, nil, "q2-setup-ff-head")
		got, err := New(f, nil).Contains(t.Context(), probeRepo, "main", headSHA)
		if err != nil || !got {
			t.Errorf("Contains = %v, %v; want true", got, err)
		}
		wantRequests(t, f, "GET "+refMain)
	})
	for status, want := range map[string]bool{"ahead": true, "identical": true, "behind": false, "diverged": false} {
		t.Run(status, func(t *testing.T) {
			f := newFake(t)
			f.replyFile(refMain, nil, "q2-setup-ff-head")
			f.replyJSON(compare, nil, map[string]any{"status": status})
			got, err := New(f, nil).Contains(t.Context(), probeRepo, "main", otherSHA)
			if err != nil || got != want {
				t.Errorf("Contains = %v, %v; want %v", got, err, want)
			}
			wantRequests(t, f, "GET "+refMain, "GET "+compare)
		})
	}
	t.Run("unknown compare status", func(t *testing.T) {
		f := newFake(t)
		f.replyFile(refMain, nil, "q2-setup-ff-head")
		f.replyJSON(compare, nil, map[string]any{"status": "sideways"})
		if _, err := New(f, nil).Contains(t.Context(), probeRepo, "main", otherSHA); err == nil {
			t.Error("Contains with an unknown compare status succeeded")
		}
	})
	t.Run("unknown commit", func(t *testing.T) {
		f := newFake(t)
		f.replyFile(refMain, nil, "q2-setup-ff-head")
		f.fail(compare, nil, http.StatusNotFound, errNotFound)
		got, err := New(f, nil).Contains(t.Context(), probeRepo, "main", otherSHA)
		if err != nil || got {
			t.Errorf("Contains = %v, %v; want false, nil", got, err)
		}
	})
	t.Run("absent branch", func(t *testing.T) {
		f := newFake(t)
		f.fail(refMain, nil, http.StatusNotFound, errNotFound)
		f.replyFile(repoAPI, nil, "q0-admin-repo")
		_, err := New(f, nil).Contains(t.Context(), probeRepo, "main", otherSHA)
		if !errors.Is(err, external.ErrNotFound) {
			t.Errorf("Contains error = %v; want ErrNotFound", err)
		}
		wantRequests(t, f, "GET "+refMain, "GET "+repoAPI)
	})
}

// TestCapacity checks that GitHub reports no capacity and sends no request.
func TestCapacity(t *testing.T) {
	f := newFake(t)
	got, err := New(f, nil).Capacity(t.Context(), probeRepo)
	if err != nil || got != (external.Capacity{Provided: false}) {
		t.Errorf("Capacity = %+v, %v; want not provided", got, err)
	}
	wantRequests(t, f)
}

// TestRejectsInvalidArguments checks that each kind of malformed argument is
// an invalid-argument error and sends nothing, and that well-formed ones pass.
func TestRejectsInvalidArguments(t *testing.T) {
	calls := map[string]read{}
	for _, p := range []string{"", "owner", "owner/", "/name", "owner/name/extra", "own er/name", "../name", "owner/..", "owner/na?me", "owner/name%2F"} {
		repo := forge.Repo{Path: p}
		calls["ReadRepo repo="+strconv.Quote(p)] = func(ctx context.Context, r *Reader) error {
			_, err := r.ReadRepo(ctx, repo)
			return err
		}
		calls["Head repo="+strconv.Quote(p)] = func(ctx context.Context, r *Reader) error {
			_, err := r.Head(ctx, repo, "main")
			return err
		}
		calls["Contains repo="+strconv.Quote(p)] = func(ctx context.Context, r *Reader) error {
			_, err := r.Contains(ctx, repo, "main", headSHA)
			return err
		}
		calls["Capacity repo="+strconv.Quote(p)] = func(ctx context.Context, r *Reader) error {
			_, err := r.Capacity(ctx, repo)
			return err
		}
	}
	for _, b := range []string{"", "/", "a//b", "a/", "/a", ".", "..", "a/./b", "a/../b", "a\x00b", "a\nb", "a\x7fb", "a\u0085b"} {
		calls["Head branch="+strconv.Quote(b)] = func(ctx context.Context, r *Reader) error {
			_, err := r.Head(ctx, probeRepo, b)
			return err
		}
		calls["Contains branch="+strconv.Quote(b)] = func(ctx context.Context, r *Reader) error {
			_, err := r.Contains(ctx, probeRepo, b, headSHA)
			return err
		}
	}
	for _, c := range []string{"", "abc", strings.Repeat("a", 39), strings.Repeat("a", 41), strings.ToUpper(headSHA), strings.Repeat("g", 40), strings.Repeat("a", 63), strings.Repeat("a", 65)} {
		calls["Contains commit="+strconv.Quote(c)] = func(ctx context.Context, r *Reader) error {
			_, err := r.Contains(ctx, probeRepo, "main", c)
			return err
		}
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			f := newFake(t)
			if err := call(t.Context(), New(f, nil)); !errors.Is(err, external.ErrInvalid) {
				t.Errorf("error = %v; want ErrInvalid", err)
			}
			wantRequests(t, f)
		})
	}
	t.Run("ref", func(t *testing.T) {
		for _, ref := range []string{"", "0", "012", "-1", "+1", "1a", "1 ", "\u0661"} {
			if err := checkRef(ref); !errors.Is(err, external.ErrInvalid) {
				t.Errorf("checkRef(%q) = %v; want ErrInvalid", ref, err)
			}
		}
	})
	t.Run("well-formed", func(t *testing.T) {
		for _, p := range []string{"o/n", "Owner-1/name_2.x", "owner/.github"} {
			if _, err := repoPath(forge.Repo{Path: p}); err != nil {
				t.Errorf("repoPath(%q) = %v", p, err)
			}
		}
		for _, b := range []string{"main", "feature/x", "a b/c%d", "v1.0", "release/2027/01"} {
			if err := checkBranch(b); err != nil {
				t.Errorf("checkBranch(%q) = %v", b, err)
			}
		}
		for _, c := range []string{headSHA, strings.Repeat("0123456789abcdef", 4)} {
			if err := checkCommit(c); err != nil {
				t.Errorf("checkCommit(%q) = %v", c, err)
			}
		}
		for _, ref := range []string{"1", "12", "1000000"} {
			if err := checkRef(ref); err != nil {
				t.Errorf("checkRef(%q) = %v", ref, err)
			}
		}
	})
}

// TestTransportErrorsPassThrough checks that every read returns the
// transport's failures so that errors.Is and errors.As still find the
// transport's error, its sentinel and the *external.RejectedError.
func TestTransportErrorsPassThrough(t *testing.T) {
	compare := repoAPI + "/compare/" + otherSHA + "..." + headSHA
	failures := map[string]struct {
		status   int
		err      error
		sentinel error
	}{
		"unreachable":   {0, errUnreachable, external.ErrUnreachable},
		"rate limited":  {http.StatusTooManyRequests, errRateLimited, external.ErrRateLimited},
		"token invalid": {http.StatusUnauthorized, errTokenInvalid, external.ErrTokenInvalid},
		"rejected":      {http.StatusForbidden, errRejected, external.ErrRejected},
	}
	reads := map[string]func(f *fakeTransport, status int, fail error) read{
		"ReadRepo": func(f *fakeTransport, status int, fail error) read {
			f.fail(repoAPI, nil, status, fail)
			return func(ctx context.Context, r *Reader) error {
				_, err := r.ReadRepo(ctx, probeRepo)
				return err
			}
		},
		"Head": func(f *fakeTransport, status int, fail error) read {
			f.fail(refMain, nil, status, fail)
			return readHead
		},
		"Head repository confirmation": func(f *fakeTransport, status int, fail error) read {
			f.fail(refMain, nil, http.StatusNotFound, errNotFound)
			f.fail(repoAPI, nil, status, fail)
			return readHead
		},
		"Contains head": func(f *fakeTransport, status int, fail error) read {
			f.fail(refMain, nil, status, fail)
			return readContains
		},
		"Contains compare": func(f *fakeTransport, status int, fail error) read {
			f.replyFile(refMain, nil, "q2-setup-ff-head")
			f.fail(compare, nil, status, fail)
			return readContains
		},
	}
	for readName, script := range reads {
		for failName, fc := range failures {
			t.Run(readName+"/"+failName, func(t *testing.T) {
				f := newFake(t)
				err := script(f, fc.status, fc.err)(t.Context(), New(f, nil))
				if !errors.Is(err, fc.err) || !errors.Is(err, fc.sentinel) {
					t.Fatalf("error = %v; want %v", err, fc.err)
				}
				var rej *external.RejectedError
				if errors.As(err, &rej) != errors.Is(fc.sentinel, external.ErrRejected) {
					t.Errorf("errors.As(*RejectedError) = %v for %v", rej, err)
				}
				if rej != nil && rej.Text != "Resource not accessible by integration" {
					t.Errorf("RejectedError.Text = %q", rej.Text)
				}
			})
		}
	}
}

// TestReadPages checks that a multi-page read follows the pages up to a short
// one with the caller's query kept, returns transport errors unchanged, and
// fails naming the list when the last allowed page is still full.
func TestReadPages(t *testing.T) {
	const list = repoAPI + "/things"
	entries := func(p *[]int) []int { return *p }
	pageOf := func(from, n int) []int {
		s := make([]int, n)
		for i := range s {
			s[i] = from + i
		}
		return s
	}
	pageQuery := func(page int) string {
		return "GET " + list + "?filter=latest&page=" + strconv.Itoa(page) + "&per_page=100"
	}
	t.Run("short last page", func(t *testing.T) {
		f := newFake(t)
		f.replyJSON(list, values("filter", "latest", "page", "1", "per_page", "100"), pageOf(0, 100))
		f.replyJSON(list, values("filter", "latest", "page", "2", "per_page", "100"), pageOf(100, 3))
		q := values("filter", "latest")
		got, err := readPages(t.Context(), New(f, nil), "things", list, q, entries)
		if err != nil || len(got) != 103 || got[102] != 102 {
			t.Fatalf("readPages = %d entries, %v; want 103", len(got), err)
		}
		if q.Encode() != "filter=latest" {
			t.Errorf("caller's query changed to %q", q.Encode())
		}
		wantRequests(t, f, pageQuery(1), pageQuery(2))
	})
	t.Run("empty list", func(t *testing.T) {
		f := newFake(t)
		f.replyJSON(list, values("filter", "latest", "page", "1", "per_page", "100"), []int{})
		got, err := readPages(t.Context(), New(f, nil), "things", list, values("filter", "latest"), entries)
		if err != nil || len(got) != 0 {
			t.Errorf("readPages = %v, %v; want no entries", got, err)
		}
	})
	t.Run("transport error", func(t *testing.T) {
		f := newFake(t)
		f.replyJSON(list, values("filter", "latest", "page", "1", "per_page", "100"), pageOf(0, 100))
		f.fail(list, values("filter", "latest", "page", "2", "per_page", "100"), http.StatusTooManyRequests, errRateLimited)
		if _, err := readPages(t.Context(), New(f, nil), "things", list, values("filter", "latest"), entries); !errors.Is(err, errRateLimited) {
			t.Errorf("readPages error = %v; want %v", err, errRateLimited)
		}
	})
	t.Run("too long", func(t *testing.T) {
		f := newFake(t)
		var want []string
		for page := 1; page <= maxPages; page++ {
			f.replyJSON(list, values("filter", "latest", "page", strconv.Itoa(page), "per_page", "100"), pageOf(0, 100))
			want = append(want, pageQuery(page))
		}
		_, err := readPages(t.Context(), New(f, nil), "things", list, values("filter", "latest"), entries)
		if err == nil || !strings.Contains(err.Error(), "things") {
			t.Errorf("readPages error = %v; want one naming the list", err)
		}
		wantRequests(t, f, want...)
	})
}

type read = func(ctx context.Context, r *Reader) error

func readHead(ctx context.Context, r *Reader) error {
	_, err := r.Head(ctx, probeRepo, "main")
	return err
}

func readContains(ctx context.Context, r *Reader) error {
	_, err := r.Contains(ctx, probeRepo, "main", otherSHA)
	return err
}

// errAny as a wanted error asks only for some error.
var errAny = errors.New("any error")

func checkErr(t *testing.T, err, want error) {
	t.Helper()
	switch {
	case want == nil && err != nil:
		t.Errorf("error = %v; want none", err)
	case errors.Is(want, errAny):
		if err == nil {
			t.Error("error = nil; want one")
		}
	case want != nil && !errors.Is(err, want):
		t.Errorf("error = %v; want %v", err, want)
	}
}
