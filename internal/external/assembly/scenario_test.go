package assembly_test

import (
	"context"
	"crypto/x509"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/assembly"
	"github.com/wangzw/deepflow/internal/external/internal/store"
)

const (
	// otherRepo is a repository the fake GitHub only answers the read of.
	otherRepo   = "acme/gadget"
	otherRepoID = 4202
)

var (
	firstToken  = "ghp_" + strings.Repeat("F1rs", 9)
	secondToken = "gho_" + strings.Repeat("S2cd", 9)
	headOne     = strings.Repeat("1a", 20)
	headTwo     = strings.Repeat("2b", 20)
)

// scenario drives external's real module, over the rig's database, roster,
// credential fake, manual clock and log capture, against the fake GitHub and
// the fake gh, with a project root and a memory root of its own. gh starts
// logged in with firstToken, which the fake GitHub accepts.
type scenario struct {
	*rig
	github      *fakeGitHub
	tokenFile   string
	projectRoot string
	memoryRoot  string
}

// capabilities are the module's capabilities a scenario calls.
type capabilities struct {
	projects external.Projects
	obs      external.Observations
	issues   external.Issues
	checks   external.Checks
}

func newScenario(t *testing.T) *scenario {
	t.Helper()
	clk := clocktest.New(clockStart)
	s := &scenario{
		github: newFakeGitHub(t, clk), tokenFile: installFakeGH(t), projectRoot: t.TempDir(), memoryRoot: t.TempDir(),
	}
	if err := s.login(firstToken); err != nil {
		t.Fatalf("log gh in: %v", err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(s.github.server.Certificate())
	d := open(t)
	s.rig = &rig{
		t: t, db: d, store: store.New(d), roster: &roster{t: t, tenants: []tenant.Tenant{active(tenantAlpha)}},
		creds: newCredFake(), clock: clk, logs: newLogCapture(),
	}
	options := external.Options{ProjectRoots: []string{s.projectRoot}, MemoryRoot: s.memoryRoot}
	s.module = assembly.ModuleForTest(options, assembly.TestSeams{GitHubAPI: s.github.server.URL, RootCAs: roots})
	return s
}

// login logs the fake gh in with token and has the fake GitHub accept it.
func (s *scenario) login(token string) error {
	s.github.accept(token)
	return os.WriteFile(s.tokenFile, []byte(token+"\n"), 0o600)
}

func (s *scenario) logout() error { return os.Remove(s.tokenFile) }

// run drives the module to StageStart and runs action there with a context
// in tenantAlpha, failing the test when the drive or action fails.
func (s *scenario) run(action func(ctx context.Context, c capabilities) error) {
	s.t.Helper()
	err := s.drive(core.StageStart, func(_ context.Context, reg *core.Registry) error {
		projects, err1 := core.Resolve[external.Projects](reg)
		obs, err2 := core.Resolve[external.Observations](reg)
		issues, err3 := core.Resolve[external.Issues](reg)
		checks, err4 := core.Resolve[external.Checks](reg)
		if err := errors.Join(err1, err2, err3, err4); err != nil {
			return err
		}
		return action(enter(s.t, tenantAlpha), capabilities{projects: projects, obs: obs, issues: issues, checks: checks})
	})
	if err != nil {
		s.t.Fatalf("drive: %v", err)
	}
}

// clone writes the files of a main clone of repo, whose origin is its HTTPS
// remote on GitHub, into a new directory under the project root and returns
// the directory.
func (s *scenario) clone(repo string) (string, error) {
	dir := filepath.Join(s.projectRoot, path.Base(repo))
	if err := os.MkdirAll(filepath.Join(dir, ".git"), 0o700); err != nil {
		return "", err
	}
	config := "[remote \"origin\"]\n\turl = " + githubURL + "/" + repo + ".git\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n"
	return dir, errors.Join(
		os.WriteFile(filepath.Join(dir, ".git", "HEAD"), []byte("ref: refs/heads/main\n"), 0o600),
		os.WriteFile(filepath.Join(dir, ".git", "config"), []byte(config), 0o600),
	)
}

// confirmProject registers and confirms a main clone of fakeRepo and waits
// until the first round has listed the comments, its last request.
func (s *scenario) confirmProject(ctx context.Context, c capabilities) (ids.ProjectID, error) {
	dir, err := s.clone(fakeRepo)
	if err != nil {
		return "", err
	}
	p, err := c.projects.Register(ctx, dir)
	if err != nil {
		return "", fmt.Errorf("register: %w", err)
	}
	mark := s.github.mark()
	if err = c.projects.Confirm(ctx, p.Project); err != nil {
		return "", fmt.Errorf("confirm: %w", err)
	}
	return p.Project, s.github.waitServed(mark, "listing the comments in the first round",
		matching(http.MethodGet, fakeAPIRepo+"/issues/comments"))
}

// waitChanges waits on ChangesAppended until project has at least n changes
// and returns them.
func waitChanges(ctx context.Context, obs external.Observations, project ids.ProjectID, n int) ([]external.Change, error) {
	ctx, cancel := context.WithTimeout(ctx, waitLimit)
	defer cancel()
	seq := obs.ChangesAppended()
	for {
		seen := seq.ChangeSeq()
		changes, err := obs.Changes(ctx, nil, project, 0, 100)
		if err != nil || len(changes) >= n {
			return changes, err
		}
		if _, err = seq.WaitChange(ctx, seen); err != nil {
			return nil, fmt.Errorf("%d of %d changes: %w", len(changes), n, err)
		}
	}
}

// describe names a change by its kind and the fields that kind sets.
func describe(c external.Change) string {
	switch c.Kind {
	case external.ChangeIssueClosed:
		return fmt.Sprintf("%s #%s %s", c.Kind, c.Issue.Ref, c.CloseReason)
	case external.ChangeIssueCommented:
		if c.Comment == nil {
			return fmt.Sprintf("%s #%s without a comment", c.Kind, c.Issue.Ref)
		}
		return fmt.Sprintf("%s #%s comment %s by %s", c.Kind, c.Issue.Ref, c.Comment.ID, c.Comment.Author)
	case external.ChangeBranchMoved:
		return fmt.Sprintf("%s %s %s..%s gone=%v", c.Kind, c.Branch, c.OldHead, c.NewHead, c.BranchGone)
	case external.ChangeTokenInvalid:
		return fmt.Sprintf("%s %s", c.Kind, c.TokenFailure)
	}
	return string(c.Kind)
}

// forgeCredential returns a copy of a credential the fake holds in tenant id
// and how many it holds there.
func (f *credFake) forgeCredential(id tenant.ID) (fakeCred, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t := f.tenants[id]
	if t == nil {
		return fakeCred{}, 0
	}
	for _, c := range t.creds {
		cred := *c
		cred.fields = maps.Clone(c.fields)
		return cred, len(t.creds)
	}
	return fakeCred{}, 0
}

// methodsSince returns the methods called after the first n calls, in order,
// and the number of calls so far.
func (f *credFake) methodsSince(n int) ([]string, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var methods []string
	for _, c := range f.calls[min(n, len(f.calls)):] {
		methods = append(methods, c.method)
	}
	return methods, len(f.calls)
}

// tablesMention reports whether any value of any row of external's tables
// contains s; it never prints s.
func tablesMention(t *testing.T, d db.Database, s string) bool {
	t.Helper()
	ctx := enter(t, tenantAlpha)
	for _, table := range externalTables {
		found, err := tableMentions(ctx, d, table, s)
		if err != nil {
			t.Fatalf("scan %s: %v", table, err)
		}
		if found {
			return true
		}
	}
	return false
}

func tableMentions(ctx context.Context, d db.Database, table, s string) (bool, error) {
	rows, err := d.DB().WithContext(ctx).Raw("SELECT * FROM " + table).Rows()
	if err != nil {
		return false, err
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return false, err
	}
	values := make([]sql.NullString, len(columns))
	dest := make([]any, len(columns))
	for i := range values {
		dest[i] = &values[i]
	}
	found := false
	for rows.Next() {
		if err = rows.Scan(dest...); err != nil {
			return false, err
		}
		found = found || slices.ContainsFunc(values, func(v sql.NullString) bool { return strings.Contains(v.String, s) })
	}
	return found, rows.Err()
}

// TestScenarioRegisterToConfirm checks registration through the module:
// Register runs gh, reads the repository and registers the token credential;
// Confirm creates the memory directory, grows the projects' sequence, lists
// the project and starts its observation; a second registration withdrawn
// leaves nothing behind.
func TestScenarioRegisterToConfirm(t *testing.T) {
	s := newScenario(t)
	s.github.addRepo(otherRepo, otherRepoID)
	var confirmed, withdrawn ids.ProjectID
	s.run(func(ctx context.Context, c capabilities) error {
		dir, err := s.clone(fakeRepo)
		if err != nil {
			return err
		}
		mark := s.github.mark()
		p, err := c.projects.Register(ctx, dir)
		if err != nil {
			return fmt.Errorf("register: %w", err)
		}
		confirmed = p.Project
		want := external.PendingRegistration{
			Project: p.Project, Name: fakeRepo, RemoteURL: githubURL + "/" + fakeRepo + ".git", DefaultBranch: "main", New: true,
		}
		if p != want {
			t.Errorf("Register = %+v, want %+v", p, want)
		}
		if n := len(s.github.requestsSince(mark, matching(http.MethodGet, fakeAPIRepo))); n != 1 {
			t.Errorf("Register read the repository %d times, want once", n)
		}
		cred, n := s.creds.forgeCredential(tenantAlpha)
		if n != 1 || cred.disabled || string(cred.fields[external.CredentialFieldUsername]) != "x-access-token" ||
			string(cred.fields[external.CredentialFieldPassword]) != firstToken {
			t.Errorf("%d credentials after Register; want one, enabled, of x-access-token and the token gh printed", n)
		}

		seq := c.projects.ChangeSeq()
		mark = s.github.mark()
		if err = c.projects.Confirm(ctx, p.Project); err != nil {
			return fmt.Errorf("confirm: %w", err)
		}
		if got := c.projects.ChangeSeq(); got <= seq {
			t.Errorf("the projects' sequence is %d after Confirm, want above %d", got, seq)
		}
		project, err := c.projects.Project(ctx, nil, p.Project)
		if err != nil {
			return err
		}
		info, statErr := os.Stat(project.MemoryDir)
		if statErr != nil || !info.IsDir() || filepath.Dir(project.MemoryDir) != s.memoryRoot {
			t.Errorf("memory directory %s of the confirmed project: %v; want a directory in the memory root", project.MemoryDir, statErr)
		}
		listed, err := c.projects.ListProjects(ctx, nil)
		if err != nil {
			return err
		}
		if len(listed) != 1 || listed[0].ID != p.Project || listed[0].Pending {
			t.Errorf("ListProjects after Confirm = %+v, want the confirmed project alone", listed)
		}
		for _, list := range []string{"/issues", "/issues/comments"} {
			if err = s.github.waitServed(mark, "listing "+list+" in the first round", matching(http.MethodGet, fakeAPIRepo+list)); err != nil {
				return err
			}
		}

		other, err := s.clone(otherRepo)
		if err != nil {
			return err
		}
		second, err := c.projects.Register(ctx, other)
		if err != nil {
			return fmt.Errorf("register the second repository: %w", err)
		}
		withdrawn = second.Project
		if err = c.projects.Withdraw(ctx, second.Project); err != nil {
			return fmt.Errorf("withdraw: %w", err)
		}
		if _, err = c.projects.Project(ctx, nil, second.Project); !errors.Is(err, external.ErrProjectNotFound) {
			t.Errorf("Project of the withdrawn registration: %v, want ErrProjectNotFound", err)
		}
		return nil
	})
	if n := pendingCount(t, s.db, tenantAlpha); n != 0 {
		t.Errorf("%d pending registrations after the withdrawal, want none", n)
	}
	if got := projectIDs(t, s.store, tenantAlpha); !slices.Equal(got, []ids.ProjectID{confirmed}) {
		t.Errorf("projects %v, want %s alone", got, confirmed)
	}
	if _, err := os.Stat(filepath.Join(s.memoryRoot, string(withdrawn))); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("memory directory of the withdrawn registration: %v, want none", err)
	}
}

// TestScenarioObservationChanges checks that rounds at the interval set by
// SetObservation append a close, a comment and a branch move seen on the
// forge as changes in number order, and that State shows them without the
// comment's body.
func TestScenarioObservationChanges(t *testing.T) {
	const body = "comment body kept on the forge"
	s := newScenario(t)
	s.github.push("main", headOne)
	item := ids.New[ids.ItemID]()
	s.run(func(ctx context.Context, c capabilities) error {
		project, err := s.confirmProject(ctx, c)
		if err != nil {
			return err
		}
		issue, err := c.issues.OpenIssue(ctx, "open-unit", project, item, "Unit", "Unit body.")
		if err != nil {
			return fmt.Errorf("open the issue: %w", err)
		}
		bc, err := c.checks.BranchConclusion(ctx, project, "main")
		if err != nil {
			return fmt.Errorf("BranchConclusion of main: %w", err)
		}
		if bc.Head != headOne {
			t.Errorf("BranchConclusion of main has head %s, want %s", bc.Head, headOne)
		}
		// After the writes the first round has long armed its next round with
		// the default interval, so only the rescheduling brings it forward.
		if err = c.projects.SetObservation(ctx, project, time.Second); err != nil {
			return fmt.Errorf("set the interval: %w", err)
		}

		// A project's rounds run one at a time and each is recorded before the
		// next starts. The first round listed the issues before the comments,
		// which confirmProject waited for, so the listing after mark is the
		// second round's and shows the first round recorded, a branch step
		// that read main late included. Reading the checks of main is the last
		// request of a round, so the read after that listing shows the second
		// round done with the issues, the comments and main's head; only then
		// does the test change the fake GitHub.
		mark := s.github.mark()
		s.clock.Advance(time.Second)
		listed, err := s.github.waitServedPast(mark, "listing the issues in the second round",
			matching(http.MethodGet, fakeAPIRepo+"/issues"))
		if err != nil {
			return err
		}
		status := matching(http.MethodGet, fakeAPIRepo+"/commits/"+headOne+"/status")
		if err = s.github.waitServed(listed, "reading the checks of main in the second round", status); err != nil {
			return err
		}
		n, err := strconv.ParseInt(issue.Ref, 10, 64)
		if err != nil {
			return fmt.Errorf("the fake's issue ref %q: %w", issue.Ref, err)
		}
		comment := s.github.comment(n, "octocat", body)
		s.github.closeIssue(n, "not_planned")
		s.github.push("main", headTwo)
		s.clock.Advance(time.Second)

		changes, err := waitChanges(ctx, c.obs, project, 3)
		if err != nil {
			return err
		}
		got := make([]string, len(changes))
		for i, ch := range changes {
			got[i] = describe(ch)
			if i > 0 && ch.Number <= changes[i-1].Number {
				t.Errorf("change %d has number %d after %d", i, ch.Number, changes[i-1].Number)
			}
			if ch.Kind != external.ChangeBranchMoved && ch.Issue != issue {
				t.Errorf("%s names issue %+v, want %+v", ch.Kind, ch.Issue, issue)
			}
		}
		want := []string{
			"issue-closed #" + issue.Ref + " not-planned",
			"issue-commented #" + issue.Ref + " comment " + strconv.FormatInt(comment, 10) + " by octocat",
			"branch-moved main " + headOne + ".." + headTwo + " gone=false",
		}
		if !slices.Equal(got, want) {
			t.Errorf("changes %q, want %q", got, want)
		}

		state, err := c.obs.State(ctx, nil, project)
		if err != nil {
			return err
		}
		if len(state.Issues) != 1 || state.Issues[0].Item != item || state.Issues[0].Open ||
			len(state.Issues[0].Comments) != 1 || state.Issues[0].Comments[0].ID != strconv.FormatInt(comment, 10) {
			t.Errorf("State issues %+v, want the closed issue of the item with its one comment", state.Issues)
		}
		if len(state.Branches) != 1 || state.Branches[0].Branch != "main" || state.Branches[0].Head != headTwo || !state.Branches[0].Exists {
			t.Errorf("State branches %+v, want main at %s", state.Branches, headTwo)
		}
		if strings.Contains(fmt.Sprintf("%+v", state), body) || strings.Contains(fmt.Sprintf("%+v", changes), body) {
			t.Error("State or a change carries the comment's body")
		}
		return nil
	})
	if tablesMention(t, s.db, body) {
		t.Error("external's tables hold the comment's body")
	}
}

// TestScenarioUnknownThenSameKey checks that a write sent without a reply is
// verified on resubmission with its key and not sent again: a close by its
// state, an open by its marker once the lookup wait has passed; a new key for
// the same item then returns the same issue without a request.
func TestScenarioUnknownThenSameKey(t *testing.T) {
	s := newScenario(t)
	first, second := ids.New[ids.ItemID](), ids.New[ids.ItemID]()
	s.run(func(ctx context.Context, c capabilities) error {
		project, err := s.confirmProject(ctx, c)
		if err != nil {
			return err
		}
		issue, err := c.issues.OpenIssue(ctx, "open-first", project, first, "First", "First body.")
		if err != nil {
			return fmt.Errorf("open the first issue: %w", err)
		}
		update := fakeAPIRepo + "/issues/" + issue.Ref
		s.github.dropNext(http.MethodPatch, update)
		mark := s.github.mark()
		if err = c.issues.CloseIssue(ctx, "close-first", project, issue, external.CloseCompleted); !errors.Is(err, external.ErrUnknown) {
			t.Errorf("CloseIssue answered by a dropped connection: %v, want ErrUnknown", err)
		}
		if err = c.issues.CloseIssue(ctx, "close-first", project, issue, external.CloseCompleted); err != nil {
			t.Errorf("CloseIssue again with its key: %v", err)
		}
		if n := len(s.github.requestsSince(mark, matching(http.MethodPatch, update))); n != 1 {
			t.Errorf("the issue was updated %d times, want once", n)
		}

		create := matching(http.MethodPost, fakeAPIRepo+"/issues")
		s.github.dropNext(http.MethodPost, fakeAPIRepo+"/issues")
		mark = s.github.mark()
		if _, err = c.issues.OpenIssue(ctx, "open-second", project, second, "Second", "Second body."); !errors.Is(err, external.ErrUnknown) {
			t.Errorf("OpenIssue answered by a dropped connection: %v, want ErrUnknown", err)
		}
		s.clock.Advance(15 * time.Second)
		found, err := c.issues.OpenIssue(ctx, "open-second", project, second, "Second", "Second body.")
		if err != nil {
			return fmt.Errorf("OpenIssue again with its key: %w", err)
		}
		if n := len(s.github.requestsSince(mark, create)); n != 1 || found.Ref == issue.Ref || found.Ref == "" {
			t.Errorf("OpenIssue again = %+v after %d creates; want the one issue created for the second item", found, n)
		}
		mark = s.github.mark()
		again, err := c.issues.OpenIssue(ctx, "open-second-new-key", project, second, "Second", "Second body.")
		if err != nil || again != found {
			t.Errorf("OpenIssue with a new key = %+v, %v; want %+v", again, err, found)
		}
		if n := len(s.github.requestsSince(mark, anyRequest)); n != 0 {
			t.Errorf("OpenIssue with a new key made %d requests, want none", n)
		}
		return nil
	})
}

// TestScenarioTokenInvalidAndRestored checks that a round without a token
// disables the credential and appends token-invalid, that writes are then
// refused without a request, that a round after gh logs in again replaces and
// enables the credential and appends token-restored, and that no token
// reaches a log record, a change, State or external's tables.
func TestScenarioTokenInvalidAndRestored(t *testing.T) {
	s := newScenario(t)
	item := ids.New[ids.ItemID]()
	var changes []external.Change
	var state external.State
	s.run(func(ctx context.Context, c capabilities) error {
		project, err := s.confirmProject(ctx, c)
		if err != nil {
			return err
		}
		if err = c.projects.SetObservation(ctx, project, time.Second); err != nil {
			return fmt.Errorf("set the interval: %w", err)
		}
		if err = s.logout(); err != nil {
			return err
		}
		s.clock.Advance(time.Second)
		invalid, err := waitChanges(ctx, c.obs, project, 1)
		if err != nil {
			return err
		}
		if got := describe(invalid[0]); got != "token-invalid unobtainable" {
			t.Errorf("change after gh logged out: %s, want token-invalid unobtainable", got)
		}
		if cred, _ := s.creds.forgeCredential(tenantAlpha); !cred.disabled {
			t.Error("the token credential is enabled after a round without a token")
		}

		mark := s.github.mark()
		if _, err = c.issues.OpenIssue(ctx, "open-while-invalid", project, item, "Unit", "Unit body."); !errors.Is(err, external.ErrTokenInvalid) {
			t.Errorf("OpenIssue while the token is invalid: %v, want ErrTokenInvalid", err)
		}
		if n := len(s.github.requestsSince(mark, anyRequest)); n != 0 {
			t.Errorf("the refused write made %d requests, want none", n)
		}

		_, calls := s.creds.methodsSince(0)
		if err = s.login(secondToken); err != nil {
			return err
		}
		s.clock.Advance(time.Second)
		if changes, err = waitChanges(ctx, c.obs, project, 2); err != nil {
			return err
		}
		if got := describe(changes[len(changes)-1]); len(changes) != 2 || got != string(external.ChangeTokenRestored) {
			t.Errorf("%d changes, the last %s; want token-invalid, then token-restored", len(changes), got)
		}
		methods, _ := s.creds.methodsSince(calls)
		replace := slices.Index(methods, "Replace")
		if replace < 0 || !slices.Contains(methods[replace:], "Enable") {
			t.Errorf("credential calls after gh logged in again: %v; want Replace, then Enable", methods)
		}
		if cred, _ := s.creds.forgeCredential(tenantAlpha); cred.disabled ||
			string(cred.fields[external.CredentialFieldPassword]) != secondToken {
			t.Error("the token credential is not enabled with the token gh printed after logging in again")
		}
		state, err = c.obs.State(ctx, nil, project)
		return err
	})
	for name, token := range map[string]string{"first": firstToken, "second": secondToken} {
		if s.logs.mentions(token) {
			t.Errorf("a log record carries the %s token", name)
		}
		if strings.Contains(fmt.Sprintf("%+v", changes), token) || strings.Contains(fmt.Sprintf("%+v", state), token) {
			t.Errorf("a change or State carries the %s token", name)
		}
		if tablesMention(t, s.db, token) {
			t.Errorf("external's tables hold the %s token", name)
		}
	}
}

// TestScenarioRateLimitPause checks that a write answered with a rate limit
// gives its reset time, that a later write is refused with that resume time
// without a request, and that the refused write's key is sent once and
// succeeds after the clock passes it.
func TestScenarioRateLimitPause(t *testing.T) {
	s := newScenario(t)
	first, second := ids.New[ids.ItemID](), ids.New[ids.ItemID]()
	reset := clockStart.Add(30 * time.Second)
	s.run(func(ctx context.Context, c capabilities) error {
		project, err := s.confirmProject(ctx, c)
		if err != nil {
			return err
		}
		create := matching(http.MethodPost, fakeAPIRepo+"/issues")
		s.github.failNext(http.MethodPost, fakeAPIRepo+"/issues", http.StatusForbidden, map[string]string{
			"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": strconv.FormatInt(reset.Unix(), 10),
		})
		var limited *external.RateLimitError
		_, err = c.issues.OpenIssue(ctx, "open-limited", project, first, "First", "First body.")
		if !errors.As(err, &limited) || !limited.ResumeAt.Equal(reset) {
			t.Errorf("OpenIssue answered with a rate limit: %v, want a *RateLimitError resuming at %v", err, reset)
		}
		mark := s.github.mark()
		_, err = c.issues.OpenIssue(ctx, "open-later", project, second, "Second", "Second body.")
		if !errors.As(err, &limited) || !limited.ResumeAt.Equal(reset) {
			t.Errorf("OpenIssue during the pause: %v, want a *RateLimitError resuming at %v", err, reset)
		}
		if n := len(s.github.requestsSince(mark, anyRequest)); n != 0 {
			t.Errorf("the write refused during the pause made %d requests, want none", n)
		}

		s.clock.Advance(reset.Sub(s.clock.Now()) + time.Second)
		mark = s.github.mark()
		issue, err := c.issues.OpenIssue(ctx, "open-later", project, second, "Second", "Second body.")
		if err != nil {
			return fmt.Errorf("OpenIssue after the pause: %w", err)
		}
		if n := len(s.github.requestsSince(mark, create)); n != 1 || issue.Ref == "" {
			t.Errorf("OpenIssue after the pause = %+v after %d creates, want one create", issue, n)
		}
		return nil
	})
}

// projectIDs returns the ids of the confirmed projects of tenant id.
func projectIDs(t *testing.T, st *store.Store, id tenant.ID) []ids.ProjectID {
	t.Helper()
	projects, err := st.ListProjects(enter(t, id), nil)
	if err != nil {
		t.Fatalf("list projects of %s: %v", id, err)
	}
	var out []ids.ProjectID
	for _, p := range projects {
		out = append(out, p.ID)
	}
	return out
}
