package registry_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
	"github.com/wangzw/deepflow/internal/external/registry"
)

// writeClone writes a main clone at dir whose origin is remote, without an
// origin when remote is empty.
func writeClone(t *testing.T, dir, remote string) {
	t.Helper()
	config := "[core]\n\tbare = false\n"
	if remote != "" {
		config += "[remote \"origin\"]\n\turl = " + remote + "\n"
	}
	writeFile(t, filepath.Join(dir, ".git", "HEAD"), "ref: refs/heads/main\n")
	writeFile(t, filepath.Join(dir, ".git", "config"), config)
}

// markShallow makes the clone at dir shallow.
func markShallow(t *testing.T, dir string) {
	t.Helper()
	writeFile(t, filepath.Join(dir, ".git", "shallow"), "0123456789abcdef0123456789abcdef01234567\n")
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// testClone is a main clone a test registers.
type testClone struct {
	dir, remote string
	info        forge.RepoInfo
}

// clone writes a main clone at rel under the project root with its origin on
// the rig's forge, adds its repository to the forge and scripts a token.
func (r *rig) clone(t *testing.T, rel string) testClone {
	t.Helper()
	name := strings.ReplaceAll(rel, "/", "-")
	return r.cloneWith(t, rel, forgeURL+"/owner/"+name+".git", forge.RepoInfo{ID: "id-" + name, Path: "owner/" + name, DefaultBranch: "main"})
}

// cloneWith is clone with the given remote and repository.
func (r *rig) cloneWith(t *testing.T, rel, remote string, info forge.RepoInfo) testClone {
	t.Helper()
	c := testClone{dir: filepath.Join(r.projectRoot, rel), remote: remote, info: info}
	writeClone(t, c.dir, remote)
	r.forge.AddRepo(remote, info)
	r.tokens.SetToken(forgeURL, "fake-Token1", nil)
	return c
}

// wantReason fails unless err is a *external.RegistrationError with reason.
func wantReason(t *testing.T, err error, reason external.RefusalReason) *external.RegistrationError {
	t.Helper()
	var re *external.RegistrationError
	if !errors.As(err, &re) || re.Reason != reason {
		t.Fatalf("error = %v, want a %s refusal", err, reason)
	}
	return re
}

// wantNoPath fails unless err is an error none of whose chain has a text
// containing one of paths once every occurrence of dir, the directory the
// caller gave, is taken out.
func wantNoPath(t *testing.T, err error, dir string, paths ...string) {
	t.Helper()
	if err == nil {
		t.Fatal("no error")
	}
	for _, e := range errorChain(err) {
		text := e.Error()
		if dir != "" {
			text = strings.ReplaceAll(text, dir, "")
		}
		for _, p := range paths {
			if strings.Contains(text, p) {
				t.Errorf("error text %q names the configured directory %s", e.Error(), p)
			}
		}
	}
}

// errorChain returns err and every error it wraps, depth first.
func errorChain(err error) []error {
	chain := []error{err}
	if next := errors.Unwrap(err); next != nil {
		chain = append(chain, errorChain(next)...)
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		for _, next := range multi.Unwrap() {
			chain = append(chain, errorChain(next)...)
		}
	}
	return chain
}

// wantNoForgeCalls fails if a token, forge or credential call was made.
func (r *rig) wantNoForgeCalls(t *testing.T) {
	t.Helper()
	if n, calls, creds := r.tokens.RefreshCalls(), r.forge.Calls(), r.creds.called(); n != 0 || len(calls) != 0 || len(creds) != 0 {
		t.Errorf("token refreshes %d, forge calls %v, credential updates %v; want none", n, calls, creds)
	}
}

// wantNoStoreCalls fails if the store was called.
func (r *rig) wantNoStoreCalls(t *testing.T) {
	t.Helper()
	if calls := r.store.callLog(); len(calls) != 0 {
		t.Errorf("store calls = %v, want none", calls)
	}
}

// wantNothingSaved fails if SavePending was called.
func (r *rig) wantNothingSaved(t *testing.T) {
	t.Helper()
	if calls := r.store.callsTo(mSavePending); len(calls) != 0 {
		t.Errorf("SavePending calls = %v, want none", calls)
	}
}

// TestRegisterInvalidDirectory checks that a directory that is not absolute
// and clean, a context without a tenant, and a directory not strictly inside
// a project root, lexically or through a link, are refused before anything is
// called.
func TestRegisterInvalidDirectory(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, r *rig) (context.Context, string)
		check func(t *testing.T, err error)
	}{
		{"relative", func(t *testing.T, r *rig) (context.Context, string) {
			return r.ctx, "projects/a"
		}, wantInvalid},
		{"unclean", func(t *testing.T, r *rig) (context.Context, string) {
			r.clone(t, "a")
			return r.ctx, r.projectRoot + "/./a"
		}, wantInvalid},
		{"dot-dot escape from a project root", func(t *testing.T, r *rig) (context.Context, string) {
			outside := t.TempDir()
			writeClone(t, outside, forgeURL+"/owner/a.git")
			return r.ctx, r.projectRoot + "/../" + filepath.Base(outside)
		}, wantInvalid},
		{"no tenant", func(t *testing.T, r *rig) (context.Context, string) {
			return context.Background(), r.clone(t, "a").dir
		}, func(t *testing.T, err error) {
			if err == nil {
				t.Fatal("no error without a tenant")
			}
			for _, s := range externalSentinels {
				if errors.Is(err, s) {
					t.Errorf("error %v matches %v", err, s)
				}
			}
		}},
		{"outside every project root", func(t *testing.T, r *rig) (context.Context, string) {
			outside := t.TempDir()
			writeClone(t, outside, forgeURL+"/owner/a.git")
			return r.ctx, outside
		}, wantOutside},
		{"a project root itself", func(t *testing.T, r *rig) (context.Context, string) {
			writeClone(t, r.projectRoot, forgeURL+"/owner/a.git")
			return r.ctx, r.projectRoot
		}, wantOutside},
		{"sibling sharing a project root's prefix", func(t *testing.T, r *rig) (context.Context, string) {
			dir := r.projectRoot + "x/a"
			writeClone(t, dir, forgeURL+"/owner/a.git")
			return r.ctx, dir
		}, wantOutside},
		{"link escaping a project root", func(t *testing.T, r *rig) (context.Context, string) {
			outside := t.TempDir()
			writeClone(t, outside, forgeURL+"/owner/a.git")
			dir := filepath.Join(r.projectRoot, "a")
			if err := os.Symlink(outside, dir); err != nil {
				t.Fatal(err)
			}
			return r.ctx, dir
		}, func(t *testing.T, err error) {
			if re := wantReason(t, err, external.RefusedNotRepositoryRoot); re.Cause == nil {
				t.Errorf("refusal %v has no cause", re)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.forge.AddRepo(forgeURL+"/owner/a.git", forge.RepoInfo{ID: "id-a", DefaultBranch: "main"})
			r.tokens.SetToken(forgeURL, "fake-Token1", nil)
			ctx, dir := tc.setup(t, r)
			_, err := r.reg.Register(ctx, dir)
			tc.check(t, err)
			r.wantNoForgeCalls(t)
			r.wantNoStoreCalls(t)
		})
	}
}

// TestRegisterRefusalsNameNoProjectRoot checks that the refusals of a
// directory outside every project root and of a project root that cannot be
// opened name no project root beyond the directory given, in their texts and
// causes, and that the cause still matches its sentinel.
func TestRegisterRefusalsNameNoProjectRoot(t *testing.T) {
	base := t.TempDir()
	p1, p2, missing := filepath.Join(base, "p1"), filepath.Join(base, "p2"), filepath.Join(base, "missing")
	for _, dir := range []string{p1, p2} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	outside := filepath.Join(base, "elsewhere", "a")
	writeClone(t, outside, forgeURL+"/owner/a.git")
	for _, tc := range []struct {
		name  string
		roots []string
		dir   string
		want  external.RefusalReason
		cause error
	}{
		{"outside every project root", []string{p1, p2}, outside, external.RefusedOutsideProjectRoots, nil},
		{"project root that cannot be opened", []string{missing, p2}, filepath.Join(missing, "a"), external.RefusedNotRepositoryRoot, fs.ErrNotExist},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			o := r.options()
			o.ProjectRoots = tc.roots
			reg, err := registry.New(o)
			if err != nil {
				t.Fatal(err)
			}
			_, err = reg.Register(r.ctx, tc.dir)
			wantReason(t, err, tc.want)
			if tc.cause != nil && !errors.Is(err, tc.cause) {
				t.Errorf("error %v does not match %v", err, tc.cause)
			}
			wantNoPath(t, err, tc.dir, tc.roots...)
			r.wantNoForgeCalls(t)
			r.wantNoStoreCalls(t)
		})
	}
}

func wantInvalid(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, external.ErrInvalid) {
		t.Fatalf("error = %v, want ErrInvalid", err)
	}
}

func wantOutside(t *testing.T, err error) {
	t.Helper()
	wantReason(t, err, external.RefusedOutsideProjectRoots)
}

// Stages of Register up to which a refusal has reached: the forge, then the
// store.
const (
	beforeForge = iota
	beforeStore
	beforeSave
)

// TestRegisterRefusalOrder checks each refusal alone and, in pairs, that the
// earlier one wins, without a store write and without reaching the forge or
// the store before their turn.
func TestRegisterRefusalOrder(t *testing.T) {
	tokenFails := func(r *rig) {
		r.tokens.SetToken(forgeURL, "", &external.TokenError{Failure: external.TokenUnobtainable, Text: "not logged in"})
	}
	credentialFails := func(r *rig) { r.creds.failNext(errors.New("credential module unavailable")) }
	mismatch := func(r *rig) {
		p := r.project("a")
		p.Root = filepath.Join(r.projectRoot, "elsewhere")
		r.store.addProject(r.ctx, p, forgeURL, repoOf(p), remoteOf(forgeURL, p))
	}
	unknownRepo := func(t *testing.T, r *rig) string {
		dir := filepath.Join(r.projectRoot, "a")
		writeClone(t, dir, forgeURL+"/owner/a.git")
		r.tokens.SetToken(forgeURL, "fake-Token1", nil)
		return dir
	}
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, r *rig) string
		want  external.RefusalReason
		stage int
	}{
		{"outside project roots", func(t *testing.T, r *rig) string {
			dir := t.TempDir()
			writeClone(t, dir, forgeURL+"/owner/a.git")
			return dir
		}, external.RefusedOutsideProjectRoots, beforeForge},
		{"not a repository root", func(t *testing.T, r *rig) string {
			dir := filepath.Join(r.projectRoot, "a")
			writeFile(t, filepath.Join(dir, "README"), "a\n")
			return dir
		}, external.RefusedNotRepositoryRoot, beforeForge},
		{"no origin", func(t *testing.T, r *rig) string {
			dir := filepath.Join(r.projectRoot, "a")
			writeClone(t, dir, "")
			return dir
		}, external.RefusedNoOrigin, beforeForge},
		{"credentials in remote", func(t *testing.T, r *rig) string {
			dir := filepath.Join(r.projectRoot, "a")
			writeClone(t, dir, "https://alice:secret@forge.test/owner/a.git")
			return dir
		}, external.RefusedCredentialsInRemote, beforeForge},
		{"unsupported forge", func(t *testing.T, r *rig) string {
			dir := filepath.Join(r.projectRoot, "a")
			writeClone(t, dir, "https://elsewhere.test/owner/a.git")
			return dir
		}, external.RefusedUnsupportedForge, beforeForge},
		{"shallow clone", func(t *testing.T, r *rig) string {
			c := r.clone(t, "a")
			markShallow(t, c.dir)
			return c.dir
		}, external.RefusedShallowClone, beforeForge},
		{"token unobtainable", func(t *testing.T, r *rig) string {
			c := r.clone(t, "a")
			tokenFails(r)
			return c.dir
		}, external.RefusedTokenUnobtainable, beforeStore},
		{"repository unreadable", unknownRepo, external.RefusedRepositoryUnreadable, beforeStore},
		{"credential update", func(t *testing.T, r *rig) string {
			c := r.clone(t, "a")
			credentialFails(r)
			return c.dir
		}, external.RefusedCredentialUpdate, beforeStore},
		{"directory mismatch", func(t *testing.T, r *rig) string {
			c := r.clone(t, "a")
			mismatch(r)
			return c.dir
		}, external.RefusedDirectoryMismatch, beforeSave},
		{"directory overlap", func(t *testing.T, r *rig) string {
			c := r.clone(t, "outer/inner")
			q := r.project("outer")
			r.store.addProject(r.ctx, q, forgeURL, repoOf(q), remoteOf(forgeURL, q))
			return c.dir
		}, external.RefusedDirectoryOverlap, beforeSave},
		{"outside project roots before not a repository root", func(t *testing.T, r *rig) string {
			return t.TempDir()
		}, external.RefusedOutsideProjectRoots, beforeForge},
		{"not a repository root before shallow clone", func(t *testing.T, r *rig) string {
			dir := filepath.Join(r.projectRoot, "a")
			markShallow(t, dir)
			return dir
		}, external.RefusedNotRepositoryRoot, beforeForge},
		{"no origin before shallow clone", func(t *testing.T, r *rig) string {
			dir := filepath.Join(r.projectRoot, "a")
			writeClone(t, dir, "")
			markShallow(t, dir)
			return dir
		}, external.RefusedNoOrigin, beforeForge},
		{"credentials in remote before unsupported forge", func(t *testing.T, r *rig) string {
			dir := filepath.Join(r.projectRoot, "a")
			writeClone(t, dir, "https://alice:secret@elsewhere.test/owner/a.git")
			return dir
		}, external.RefusedCredentialsInRemote, beforeForge},
		{"unsupported forge before shallow clone", func(t *testing.T, r *rig) string {
			dir := filepath.Join(r.projectRoot, "a")
			writeClone(t, dir, "https://elsewhere.test/owner/a.git")
			markShallow(t, dir)
			return dir
		}, external.RefusedUnsupportedForge, beforeForge},
		{"shallow clone before token unobtainable", func(t *testing.T, r *rig) string {
			c := r.clone(t, "a")
			markShallow(t, c.dir)
			tokenFails(r)
			return c.dir
		}, external.RefusedShallowClone, beforeForge},
		{"token unobtainable before repository unreadable", func(t *testing.T, r *rig) string {
			dir := unknownRepo(t, r)
			tokenFails(r)
			return dir
		}, external.RefusedTokenUnobtainable, beforeStore},
		{"repository unreadable before credential update", func(t *testing.T, r *rig) string {
			dir := unknownRepo(t, r)
			credentialFails(r)
			return dir
		}, external.RefusedRepositoryUnreadable, beforeStore},
		{"credential update before directory mismatch", func(t *testing.T, r *rig) string {
			c := r.clone(t, "a")
			credentialFails(r)
			mismatch(r)
			return c.dir
		}, external.RefusedCredentialUpdate, beforeStore},
		{"directory mismatch before directory overlap", func(t *testing.T, r *rig) string {
			c := r.clone(t, "a")
			mismatch(r)
			q := r.project("a/sub")
			r.store.addProject(r.ctx, q, forgeURL, repoOf(q), remoteOf(forgeURL, q))
			return c.dir
		}, external.RefusedDirectoryMismatch, beforeSave},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			dir := tc.setup(t, r)
			_, err := r.reg.Register(r.ctx, dir)
			wantReason(t, err, tc.want)
			switch tc.stage {
			case beforeForge:
				r.wantNoForgeCalls(t)
				r.wantNoStoreCalls(t)
			case beforeStore:
				r.wantNoStoreCalls(t)
			}
			r.wantNothingSaved(t)
		})
	}
}

// patternForge is a forge double with its own token patterns.
type patternForge struct {
	*forgetest.Forge
	patterns []*regexp.Regexp
}

func (f patternForge) TokenPatterns() []*regexp.Regexp { return f.patterns }

// oneRemoteForge is a forge double that also recognises remote as repo.
type oneRemoteForge struct {
	*forgetest.Forge
	remote string
	repo   forge.Repo
}

func (f oneRemoteForge) Recognize(remote string) (forge.Repo, bool) {
	if remote == f.remote {
		return f.repo, true
	}
	return f.Forge.Recognize(remote)
}

// TestRegisterCredentialsInRemote checks that a remote with a password or
// with text in the form of any forge's token is refused without quoting it,
// and that user names without a password are accepted.
func TestRegisterCredentialsInRemote(t *testing.T) {
	newRigWithSecondForge := func(t *testing.T) *rig {
		t.Helper()
		second := patternForge{forgetest.NewForge("https://second.test", clocktest.New(start)), []*regexp.Regexp{regexp.MustCompile(`other-[0-9]+`)}}
		return newRig(t, second)
	}
	for _, tc := range []struct{ name, remote, secret string }{
		{"password in HTTPS user information", "https://alice:pw-Secret42@forge.test/owner/a.git", "pw-Secret42"},
		{"token as HTTPS user name", "https://fake-Abc123@forge.test/owner/a.git", "fake-Abc123"},
		{"token in the path", "https://forge.test/owner/fake-Xyz789.git", "fake-Xyz789"},
		{"scp-like user with a password", "alice:pw-Secret42@forge.test:owner/a.git", "pw-Secret42"},
		{"scp-like user with a password and an @ in the path", "alice:pw-Secret42@forge.test:owner/re@po.git", "pw-Secret42"},
		{"token pattern of another forge", "https://forge.test/owner/other-12345.git", "other-12345"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRigWithSecondForge(t)
			dir := filepath.Join(r.projectRoot, "a")
			writeClone(t, dir, tc.remote)
			_, err := r.reg.Register(r.ctx, dir)
			re := wantReason(t, err, external.RefusedCredentialsInRemote)
			for _, text := range []string{re.Text, err.Error()} {
				if strings.Contains(text, tc.secret) || strings.Contains(text, tc.remote) {
					t.Errorf("refusal text %q quotes the credential or the remote", text)
				}
			}
			r.wantNoForgeCalls(t)
			r.wantNoStoreCalls(t)
		})
	}
	for _, remote := range []string{
		"https://alice@forge.test/owner/a.git",
		"ssh://git@forge.test/owner/a.git",
		"git@forge.test:owner/a.git",
	} {
		t.Run("accepted "+remote, func(t *testing.T) {
			r := newRigWithSecondForge(t)
			c := r.cloneWith(t, "a", remote, forge.RepoInfo{ID: "id-a", Path: "owner/a", DefaultBranch: "main"})
			pr, err := r.reg.Register(r.ctx, c.dir)
			if err != nil || pr.RemoteURL != remote {
				t.Fatalf("Register = %+v, %v; want remote %s", pr, err, remote)
			}
		})
	}
	t.Run("accepted scp-like user with an @ in the path", func(t *testing.T) {
		r := newRig(t)
		const remote = "git@forge.test:owner/re@po.git"
		c := r.cloneWith(t, "a", remote, forge.RepoInfo{ID: "id-a", Path: "owner/re@po", DefaultBranch: "main"})
		o := r.options()
		o.Forges = []forge.Forge{oneRemoteForge{r.forge, remote, forge.Repo{Path: "owner/re@po"}}}
		reg, err := registry.New(o)
		if err != nil {
			t.Fatal(err)
		}
		pr, err := reg.Register(r.ctx, c.dir)
		if err != nil || pr.RemoteURL != remote {
			t.Fatalf("Register = %+v, %v; want remote %s", pr, err, remote)
		}
	})
}

// TestRegisterForgeFailures checks that a token that cannot be obtained, a
// repository that cannot be read and a credential that cannot be updated are
// refused with the failure as a matching Cause and save nothing.
func TestRegisterForgeFailures(t *testing.T) {
	type failure struct {
		name   string
		inject func(r *rig)
		want   external.RefusalReason
		cause  error
	}
	tokenErr := &external.TokenError{Failure: external.TokenUnobtainable, Text: "not logged in"}
	credErr := errors.New("credential module unavailable")
	cases := []failure{
		{"token unobtainable", func(r *rig) { r.tokens.SetToken(forgeURL, "", tokenErr) }, external.RefusedTokenUnobtainable, tokenErr},
		{"credential update", func(r *rig) { r.creds.failNext(credErr) }, external.RefusedCredentialUpdate, credErr},
	}
	for _, sentinel := range []error{external.ErrRateLimited, external.ErrTokenInvalid, external.ErrUnreachable, external.ErrNotFound, external.ErrRejected} {
		cases = append(cases, failure{"read repository " + sentinel.Error(), func(r *rig) {
			r.forge.FailNext(forgetest.MethodReadRepo, fmt.Errorf("%w: reading owner/a", sentinel))
		}, external.RefusedRepositoryUnreadable, sentinel})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			c := r.clone(t, "a")
			tc.inject(r)
			_, err := r.reg.Register(r.ctx, c.dir)
			re := wantReason(t, err, tc.want)
			if !errors.Is(err, tc.cause) || !errors.Is(re.Cause, tc.cause) || !errors.Is(err, external.ErrRegistrationRefused) {
				t.Errorf("error %v (cause %v) does not match %v and ErrRegistrationRefused", err, re.Cause, tc.cause)
			}
			r.wantNoStoreCalls(t)
		})
	}
}

// recorder records the calls of several fakes in their order.
type recorder struct {
	mu     sync.Mutex
	events []string
}

func (rec *recorder) add(event string) {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	rec.events = append(rec.events, event)
}

type recordingTokens struct {
	registry.Tokens
	rec *recorder
}

func (t recordingTokens) Refresh(ctx context.Context, forgeURL string) (string, error) {
	t.rec.add("Refresh")
	return t.Tokens.Refresh(ctx, forgeURL)
}

type recordingForge struct {
	*forgetest.Forge
	rec *recorder
}

func (f recordingForge) ReadRepo(ctx context.Context, repo forge.Repo) (forge.RepoInfo, error) {
	f.rec.add("ReadRepo")
	return f.Forge.ReadRepo(ctx, repo)
}

type recordingCredentials struct {
	registry.Credentials
	rec *recorder
}

func (c recordingCredentials) UpdateCredential(ctx context.Context, forgeURL string) error {
	c.rec.add("UpdateCredential")
	return c.Credentials.UpdateCredential(ctx, forgeURL)
}

// TestRegisterCallOrder checks that Register refreshes the token once, then
// reads the repository, then updates the credential, and only then reaches the
// store.
func TestRegisterCallOrder(t *testing.T) {
	r := newRig(t)
	c := r.clone(t, "a")
	rec := &recorder{}
	o := r.options()
	o.Forges = []forge.Forge{recordingForge{r.forge, rec}}
	o.Tokens = recordingTokens{r.tokens, rec}
	o.Credentials = recordingCredentials{r.creds, rec}
	for _, m := range []string{mProjectByRepo, mListWithPending, mProjectRepo, mSavePending} {
		r.store.onCall(m, func() { rec.add(m) })
	}
	reg, err := registry.New(o)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = reg.Register(r.ctx, c.dir); err != nil {
		t.Fatalf("Register: %v", err)
	}
	want := []string{"Refresh", "ReadRepo", "UpdateCredential", mProjectByRepo, mListWithPending, mSavePending}
	if strings.Join(rec.events, " ") != strings.Join(want, " ") {
		t.Errorf("calls = %v, want %v", rec.events, want)
	}
	if n := r.tokens.RefreshCalls(); n != 1 {
		t.Errorf("token refreshes = %d, want 1", n)
	}
}

// TestRegisterNewProject checks the pending first registration of a
// repository not yet registered.
func TestRegisterNewProject(t *testing.T) {
	r := newRig(t)
	r.clock.Advance(time.Hour)
	remote := "https://FORGE.test/owner/one.git"
	info := forge.RepoInfo{ID: "id-one", Path: "owner/one", DefaultBranch: "trunk"}
	c := r.cloneWith(t, "one", remote, info)
	pr, err := r.reg.Register(r.ctx, c.dir)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if _, err = ids.Parse[ids.ProjectID](string(pr.Project)); err != nil {
		t.Errorf("project id %q: %v", pr.Project, err)
	}
	want := external.PendingRegistration{Project: pr.Project, Name: "owner/one", RemoteURL: remote, DefaultBranch: "trunk", New: true}
	if pr != want {
		t.Errorf("Register = %+v, want %+v", pr, want)
	}
	e, ok := r.store.pendingEntry(r.ctx, pr.Project)
	wantProject := external.Project{
		ID: pr.Project, Name: "owner/one", Root: c.dir, MemoryDir: filepath.Join(r.memoryRoot, string(pr.Project)),
		DefaultBranch: "trunk", Pending: true,
	}
	if !ok || e.project != wantProject || e.remote != remote || e.forgeURL != forgeURL || e.repo != info || !e.isNew {
		t.Errorf("pending entry = %+v (%v), want project %+v, remote %s, forge %s, repository %+v, new", e, ok, wantProject, remote, forgeURL, info)
	}
	if calls := r.store.callsTo(mSavePending); len(calls) != 1 || !calls[0].at.Equal(start.Add(time.Hour)) {
		t.Errorf("SavePending calls = %+v, want one at %v", calls, start.Add(time.Hour))
	}
	if _, err = os.Stat(wantProject.MemoryDir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("memory directory stat = %v, want it not created", err)
	}
	other, err := r.reg.Register(r.ctx, r.clone(t, "two").dir)
	if err != nil || other.Project == pr.Project {
		t.Errorf("second new project = %+v, %v; want a fresh id", other, err)
	}
}

// TestRegisterUpdate checks that registering a project's repository from its
// directory again saves an update that keeps its id and memory directory.
func TestRegisterUpdate(t *testing.T) {
	r := newRig(t)
	p := r.project("one")
	r.store.addProject(r.ctx, p, forgeURL, repoOf(p), remoteOf(forgeURL, p))
	c := r.cloneWith(t, "one", remoteOf(forgeURL, p), forge.RepoInfo{ID: "id-one", Path: "owner/one", DefaultBranch: "trunk"})
	pr, err := r.reg.Register(r.ctx, c.dir)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if pr.Project != p.ID || pr.New || pr.DefaultBranch != "trunk" {
		t.Errorf("Register = %+v, want an update of %s to trunk", pr, p.ID)
	}
	e, ok := r.store.pendingEntry(r.ctx, p.ID)
	if !ok || e.isNew || e.project.MemoryDir != p.MemoryDir || e.project.Root != p.Root {
		t.Errorf("pending entry = %+v (%v), want an update keeping %s and %s", e, ok, p.MemoryDir, p.Root)
	}
	if got, err := r.reg.Project(r.ctx, nil, p.ID); err != nil || got.DefaultBranch != "main" {
		t.Errorf("Project = %+v, %v; want the confirmed project unchanged", got, err)
	}
}

// TestRegisterReplacesPending checks that a second registration of a
// repository replaces the first pending one.
func TestRegisterReplacesPending(t *testing.T) {
	r := newRig(t)
	c := r.clone(t, "a")
	first, err := r.reg.Register(r.ctx, c.dir)
	if err != nil {
		t.Fatalf("first Register: %v", err)
	}
	second, err := r.reg.Register(r.ctx, c.dir)
	if err != nil || second.Project == first.Project || !second.New {
		t.Fatalf("second Register = %+v, %v; want a new pending registration", second, err)
	}
	if _, err = r.reg.Project(r.ctx, nil, first.Project); !errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("Project(first) error = %v, want ErrProjectNotFound", err)
	}
	if got, err := r.reg.Project(r.ctx, nil, second.Project); err != nil || !got.Pending {
		t.Errorf("Project(second) = %+v, %v; want the pending first registration", got, err)
	}
}

// TestRegisterDirectoryMismatch checks that a repository registered with
// another directory is refused with a text naming that directory.
func TestRegisterDirectoryMismatch(t *testing.T) {
	r := newRig(t)
	c := r.clone(t, "a")
	p := r.project("a")
	p.Root = filepath.Join(r.projectRoot, "elsewhere")
	r.store.addProject(r.ctx, p, forgeURL, repoOf(p), remoteOf(forgeURL, p))
	_, err := r.reg.Register(r.ctx, c.dir)
	if re := wantReason(t, err, external.RefusedDirectoryMismatch); !strings.Contains(re.Text, p.Root) {
		t.Errorf("refusal text %q does not name %s", re.Text, p.Root)
	}
	r.wantNothingSaved(t)
}

// TestRegisterDirectoryOverlap checks which registered roots overlapping the
// directory refuse it: confirmed projects and pending first registrations of
// other repositories do; a pending registration of the same repository, the
// project's own update and a sibling sharing a prefix do not.
func TestRegisterDirectoryOverlap(t *testing.T) {
	confirmed := func(r *rig, name string) external.Project {
		q := r.project(name)
		r.store.addProject(r.ctx, q, forgeURL, repoOf(q), remoteOf(forgeURL, q))
		return q
	}
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, r *rig) (string, []string)
	}{
		{"equal to a project's root", func(t *testing.T, r *rig) (string, []string) {
			c := r.clone(t, "a")
			q := r.project("other")
			q.Root = c.dir
			r.store.addProject(r.ctx, q, forgeURL, repoOf(q), remoteOf(forgeURL, q))
			return c.dir, []string{q.Name, q.Root}
		}},
		{"inside a project's root", func(t *testing.T, r *rig) (string, []string) {
			q := confirmed(r, "outer")
			return r.clone(t, "outer/inner").dir, []string{q.Name, q.Root}
		}},
		{"containing a project's root", func(t *testing.T, r *rig) (string, []string) {
			q := confirmed(r, "a/sub")
			return r.clone(t, "a").dir, []string{q.Name, q.Root}
		}},
		{"pending first registration of another repository", func(t *testing.T, r *rig) (string, []string) {
			q := r.project("outer")
			r.store.addPending(r.ctx, q, forgeURL, repoOf(q), remoteOf(forgeURL, q))
			return r.clone(t, "outer/inner").dir, []string{q.Root, "in progress"}
		}},
	} {
		t.Run("refused "+tc.name, func(t *testing.T) {
			r := newRig(t)
			dir, texts := tc.setup(t, r)
			_, err := r.reg.Register(r.ctx, dir)
			re := wantReason(t, err, external.RefusedDirectoryOverlap)
			for _, text := range texts {
				if !strings.Contains(re.Text, text) {
					t.Errorf("refusal text %q does not contain %q", re.Text, text)
				}
			}
			r.wantNothingSaved(t)
		})
	}
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, r *rig) string
	}{
		{"pending registration of the same repository", func(t *testing.T, r *rig) string {
			c := r.clone(t, "outer/inner")
			q := r.project("outer")
			r.store.addPending(r.ctx, q, forgeURL, c.info, c.remote)
			return c.dir
		}},
		{"the project's own update", func(t *testing.T, r *rig) string {
			confirmed(r, "a")
			return r.clone(t, "a").dir
		}},
		{"sibling sharing a prefix", func(t *testing.T, r *rig) string {
			confirmed(r, "a")
			return r.clone(t, "ab").dir
		}},
	} {
		t.Run("accepted "+tc.name, func(t *testing.T) {
			r := newRig(t)
			dir := tc.setup(t, r)
			if _, err := r.reg.Register(r.ctx, dir); err != nil {
				t.Fatalf("Register: %v", err)
			}
		})
	}
}

// countingCredentials is a registry.Credentials that closes both when its
// second call has returned.
type countingCredentials struct {
	registry.Credentials
	calls atomic.Int32
	both  chan struct{}
}

func (c *countingCredentials) UpdateCredential(ctx context.Context, forgeURL string) error {
	err := c.Credentials.UpdateCredential(ctx, forgeURL)
	if c.calls.Add(1) == 2 {
		close(c.both)
	}
	return err
}

// TestRegisterConcurrentOverlap checks that of two concurrent registrations
// of nested directories of different repositories exactly one is saved and
// the other refused, when the first to save waits there until the other has
// passed every step before the directory checks.
func TestRegisterConcurrentOverlap(t *testing.T) {
	r := newRig(t)
	dirs := []string{r.clone(t, "outer").dir, r.clone(t, "outer/inner").dir}
	creds := &countingCredentials{Credentials: r.creds, both: make(chan struct{})}
	o := r.options()
	o.Credentials = creds
	reg, err := registry.New(o)
	if err != nil {
		t.Fatal(err)
	}
	var saves atomic.Int32
	var returned sync.Once
	anyReturned := make(chan struct{})
	r.store.onCall(mSavePending, func() {
		if saves.Add(1) == 1 {
			select {
			case <-creds.both:
			case <-anyReturned:
			}
		}
	})
	errs := make([]error, len(dirs))
	var wg sync.WaitGroup
	for i, dir := range dirs {
		wg.Go(func() {
			defer returned.Do(func() { close(anyReturned) })
			_, errs[i] = reg.Register(r.ctx, dir)
		})
	}
	wg.Wait()
	refused := 0
	for _, err := range errs {
		if err != nil {
			wantReason(t, err, external.RefusedDirectoryOverlap)
			refused++
		}
	}
	if saved := r.store.callsTo(mSavePending); refused != 1 || len(saved) != 1 {
		t.Errorf("errors %v, SavePending calls %v; want one refusal and one save", errs, saved)
	}
	if n := creds.calls.Load(); n != 2 {
		t.Errorf("credential updates = %d, want 2", n)
	}
}

// TestRegisterStoreFailure checks that store failures are returned as they
// are, not as refusals.
func TestRegisterStoreFailure(t *testing.T) {
	for _, method := range []string{mProjectByRepo, mListWithPending, mProjectRepo, mSavePending} {
		t.Run(method, func(t *testing.T) {
			r := newRig(t)
			c := r.clone(t, "outer/inner")
			q := r.project("outer")
			r.store.addPending(r.ctx, q, forgeURL, c.info, c.remote)
			boom := errors.New("store unavailable")
			r.store.failNext(method, boom)
			_, err := r.reg.Register(r.ctx, c.dir)
			var re *external.RegistrationError
			if !errors.Is(err, boom) || errors.As(err, &re) {
				t.Fatalf("error = %v, want the store error as it is", err)
			}
			if !r.store.hasPending(r.ctx, q.ID) {
				t.Error("the earlier pending registration was replaced")
			}
		})
	}
}

// materials is external.Materials without ForgeTokenCredential.
type materials interface {
	RemoteURL(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (string, error)
	ForgeGuide(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (string, error)
	Forges(ctx context.Context) ([]external.Forge, error)
}

// TestRegistrySatisfiesContract checks that a Registry is an
// external.Projects and offers external.Materials but ForgeTokenCredential.
func TestRegistrySatisfiesContract(t *testing.T) {
	var _ external.Projects = (*registry.Registry)(nil)
	var _ materials = (*registry.Registry)(nil)
	var _ materials = external.Materials(nil)
}
