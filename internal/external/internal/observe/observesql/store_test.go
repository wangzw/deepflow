package observesql_test

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/internal/observe"
	"github.com/wangzw/deepflow/internal/external/internal/observe/observesql"
	"github.com/wangzw/deepflow/internal/external/internal/observe/observetest"
	"github.com/wangzw/deepflow/internal/external/internal/store"
	"github.com/wangzw/deepflow/internal/external/migrations"
)

const (
	tenantA tenant.ID = "sql-tenant-a"
	tenantB tenant.ID = "sql-tenant-b"
)

var t0 = time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)

// open returns a handle on a fresh SQLite database with external's migrations
// and speed's tenant isolation. Failed statements are logged to t, because the
// contract provokes them on purpose.
func open(t *testing.T) *gorm.DB {
	t.Helper()
	declared := core.Module{Name: external.ModuleName, Resources: []any{migrations.Migrations()}}
	return dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true, Log: t}, catalog.Module(), declared).DB()
}

func enter(t *testing.T, id tenant.ID) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), id)
}

// setup writes the rows of other units through the models of package store.
type setup struct{ db *gorm.DB }

var _ observetest.Setup = setup{}

func (s setup) AddProject(ctx context.Context, project ids.ProjectID, since time.Time) error {
	p := string(project)
	return s.db.WithContext(ctx).Create(&store.ProjectRow{
		ID: p, Name: p, RemoteURL: "https://forge.test/o/" + p + ".git", ForgeURL: "https://forge.test",
		RepoID: p, RepoPath: "o/" + p, DefaultBranch: "main", RegisteredAt: since.UTC(), ConfirmedAt: since.UTC(),
	}).Error
}

func (s setup) AddPending(ctx context.Context, project ids.ProjectID) error {
	p := string(project)
	return s.db.WithContext(ctx).Create(&store.PendingRegistrationRow{
		ProjectID: p, Name: p, RemoteURL: "https://forge.test/o/" + p + ".git", ForgeURL: "https://forge.test",
		RepoID: p, RepoPath: "o/" + p, DefaultBranch: "main", IsNew: true, CreatedAt: t0,
	}).Error
}

func (s setup) AddIssue(ctx context.Context, project ids.ProjectID, is external.IssueState) error {
	return s.db.WithContext(ctx).Create(&store.IssueRow{
		ProjectID: string(project), ItemID: string(is.Item), IssueRef: is.Issue.Ref, IssueURL: is.Issue.URL, Open: is.Open,
	}).Error
}

func (s setup) AddTargetBranch(ctx context.Context, project ids.ProjectID, branch string) error {
	return s.db.WithContext(ctx).Create(&store.TargetBranchRow{ProjectID: string(project), Branch: branch}).Error
}

func (s setup) SetInterval(ctx context.Context, project ids.ProjectID, d time.Duration) error {
	return s.db.WithContext(ctx).Model(&store.ProjectRow{}).Where("id = ?", string(project)).
		Update("observe_interval", d).Error
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// TestSQLStoreContract checks the SQL store against the rules of the
// observation store port.
func TestSQLStoreContract(t *testing.T) {
	observetest.RunStoreContract(t, func(t *testing.T) observetest.Fixture {
		handle := open(t)
		return observetest.Fixture{Store: observesql.New(handle, clocktest.New(t0)), Setup: setup{handle}, Enter: enter}
	})
}

// TestSQLStoreSatisfiesPort checks that the SQL store implements
// observe.Store.
func TestSQLStoreSatisfiesPort(t *testing.T) {
	var _ observe.Store = (*observesql.Store)(nil)
}

func reopened(p ids.ProjectID, ref string) external.Change {
	return external.Change{Project: p, Kind: external.ChangeIssueReopened, At: t0, Issue: external.IssueRef{Ref: ref}}
}

// numbered returns the issue refs of the changes of projects ordered by
// number, and fails unless the numbers are 1 to n without a gap.
func numbered(t *testing.T, s *observesql.Store, ctx context.Context, projects ...ids.ProjectID) []string {
	t.Helper()
	byNumber := map[int64]string{}
	for _, p := range projects {
		cs, err := s.Changes(ctx, nil, p, 0, 1000)
		must(t, err)
		for _, c := range cs {
			byNumber[c.Number] = c.Issue.Ref
		}
	}
	refs := make([]string, len(byNumber))
	for n, ref := range byNumber {
		if n < 1 || n > int64(len(refs)) {
			t.Fatalf("change numbers %v are not 1 to %d", byNumber, len(refs))
		}
		refs[n-1] = ref
	}
	return refs
}

// TestSQLStoreChangeNumbersFollowCommitOrder checks that change numbers follow
// the order in which the saves of two projects commit, whether they save in
// turn through every Save method or at the same time.
func TestSQLStoreChangeNumbersFollowCommitOrder(t *testing.T) {
	handle := open(t)
	s := observesql.New(handle, clocktest.New(t0))
	projects := []ids.ProjectID{"p", "q"}

	ctx := enter(t, tenantA)
	for _, p := range projects {
		must(t, setup{handle}.AddProject(ctx, p, t0))
	}
	saves := []func(p ids.ProjectID, cs []external.Change) error{
		func(p ids.ProjectID, cs []external.Change) error { return s.SaveIssues(ctx, p, nil, cs, t0) },
		func(p ids.ProjectID, cs []external.Change) error { return s.SaveComments(ctx, p, nil, cs, t0) },
		func(p ids.ProjectID, cs []external.Change) error { return s.SaveBranches(ctx, p, nil, cs) },
	}
	var want []string
	for i, save := range saves {
		for _, p := range projects {
			ref := fmt.Sprintf("%s%d", p, i)
			must(t, save(p, []external.Change{reopened(p, ref+"a"), reopened(p, ref+"b")}))
			want = append(want, ref+"a", ref+"b")
		}
	}
	if got := numbered(t, s, ctx, projects...); !reflect.DeepEqual(got, want) {
		t.Errorf("saves in turn numbered %v; want %v", got, want)
	}

	ctx = enter(t, tenantB)
	const rounds = 20
	var wg sync.WaitGroup
	for _, p := range projects {
		must(t, setup{handle}.AddProject(ctx, p, t0))
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range rounds {
				if err := s.SaveIssues(ctx, p, nil, []external.Change{reopened(p, fmt.Sprintf("%s%02d", p, i))}, t0); err != nil {
					t.Errorf("save %d of %s: %v", i, p, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	got := numbered(t, s, ctx, projects...)
	if len(got) != 2*rounds {
		t.Fatalf("concurrent saves numbered %d changes; want %d", len(got), 2*rounds)
	}
	next := map[byte]int{}
	for _, ref := range got {
		if want := fmt.Sprintf("%c%02d", ref[0], next[ref[0]]); ref != want {
			t.Fatalf("concurrent saves numbered %v; %s comes where %s should", got, ref, want)
		}
		next[ref[0]]++
	}
}

// TestSQLStoreBranchesObservedAt checks that every save of a target branch
// records the store clock's time as when the branch was observed, and leaves
// the other branches alone.
func TestSQLStoreBranchesObservedAt(t *testing.T) {
	handle := open(t)
	clk := clocktest.New(t0)
	s := observesql.New(handle, clk)
	ctx := enter(t, tenantA)
	must(t, setup{handle}.AddProject(ctx, "p", t0))
	must(t, setup{handle}.AddTargetBranch(ctx, "p", "main"))
	must(t, setup{handle}.AddTargetBranch(ctx, "p", "release"))
	observedAt := func() map[string]*time.Time {
		t.Helper()
		var rows []store.TargetBranchRow
		must(t, dbtx.ReadOnly(ctx, handle, nil, func(tx *gorm.DB) error {
			return tx.Where("project_id = ?", "p").Find(&rows).Error
		}))
		out := map[string]*time.Time{}
		for _, r := range rows {
			out[r.Branch] = r.ObservedAt
		}
		return out
	}
	saved := []external.BranchState{{Branch: "main", Head: "h1", Exists: true}}

	for _, at := range []time.Time{t0.Add(time.Hour), t0.Add(2 * time.Hour)} {
		clk.Set(at)
		must(t, s.SaveBranches(ctx, "p", saved, nil))
		got := observedAt()
		if got["main"] == nil || !got["main"].Equal(at) {
			t.Errorf("main observed at %v after a save at %v", got["main"], at)
		}
		if got["release"] != nil {
			t.Errorf("release observed at %v, though no save named it", got["release"])
		}
	}
}

// TestSQLStoreTenantScoped checks that two tenants holding the same project,
// issue, comment and branch keys each write only their own rows and number
// their changes on their own.
func TestSQLStoreTenantScoped(t *testing.T) {
	handle := open(t)
	s := observesql.New(handle, clocktest.New(t0))
	issue := external.IssueState{Item: "item", Issue: external.IssueRef{Ref: "1", URL: "https://forge.test/o/p/issues/1"}, Open: true}
	a, b := enter(t, tenantA), enter(t, tenantB)
	for _, ctx := range []context.Context{a, b} {
		must(t, setup{handle}.AddProject(ctx, "p", t0))
		must(t, setup{handle}.AddIssue(ctx, "p", issue))
		must(t, setup{handle}.AddTargetBranch(ctx, "p", "main"))
	}
	c1 := forge.Comment{Comment: external.Comment{ID: "c1", URL: "https://forge.test/c1", Author: "u", At: t0}, Issue: issue.Issue, Updated: t0}
	commented := external.Change{Project: "p", Kind: external.ChangeIssueCommented, At: t0, Issue: issue.Issue, Comment: &c1.Comment}
	closed := external.Change{Project: "p", Kind: external.ChangeIssueClosed, At: t0, Issue: issue.Issue}

	must(t, s.SaveIssues(a, "p", []external.IssueState{{Issue: issue.Issue, Open: false}}, []external.Change{closed}, t0.Add(time.Hour)))
	must(t, s.SaveComments(a, "p", []forge.Comment{c1}, []external.Change{commented}, t0.Add(2*time.Hour)))
	must(t, s.SaveBranches(a, "p", []external.BranchState{{Branch: "main", Head: "h", Exists: true}}, nil))
	must(t, s.SaveRound(a, "p", external.Round{Started: t0.Add(time.Hour), Succeeded: true}))

	st, err := s.State(b, nil, "p")
	must(t, err)
	if want := (external.State{Project: "p", Issues: []external.IssueState{issue}, Since: t0}); !reflect.DeepEqual(st, want) {
		t.Errorf("State of the other tenant = %+v; want %+v", st, want)
	}
	if is, cm, err := s.Progress(b, "p"); err != nil || !is.Equal(t0) || !cm.Equal(t0) {
		t.Errorf("Progress of the other tenant = %v, %v, %v; want %v", is, cm, err, t0)
	}
	if got, err := s.StoredComments(b, "p", []string{"c1"}); err != nil || len(got) != 0 {
		t.Errorf("StoredComments of the other tenant = %v, %v", got, err)
	}

	must(t, s.SaveComments(b, "p", []forge.Comment{c1}, []external.Change{commented}, t0))
	if got, err := s.StoredComments(b, "p", []string{"c1"}); err != nil || !reflect.DeepEqual(got, []string{"c1"}) {
		t.Errorf("StoredComments after the other tenant saved the same comment = %v, %v", got, err)
	}
	for _, tc := range []struct {
		id   tenant.ID
		ctx  context.Context
		want []int64
	}{{tenantA, a, []int64{1, 2}}, {tenantB, b, []int64{1}}} {
		cs, err := s.Changes(tc.ctx, nil, "p", 0, 10)
		must(t, err)
		var got []int64
		for _, c := range cs {
			got = append(got, c.Number)
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("change numbers of %s = %v; want %v", tc.id, got, tc.want)
		}
	}
}
