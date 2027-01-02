package writesql_test

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock"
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
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
	"github.com/wangzw/deepflow/internal/external/internal/store"
	"github.com/wangzw/deepflow/internal/external/internal/writes"
	"github.com/wangzw/deepflow/internal/external/internal/writes/writesql"
	"github.com/wangzw/deepflow/internal/external/internal/writes/writestest"
	"github.com/wangzw/deepflow/internal/external/migrations"
)

const (
	tenantA  tenant.ID     = "t_alpha"
	tenantB  tenant.ID     = "t_beta"
	proj     ids.ProjectID = "project-1"
	forgeURL               = "https://forge.test"
	remote                 = "https://forge.test/acme/app.git"
)

var epoch = time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)

// open returns a fresh database with external's migrations applied and
// speed's tenant isolation installed. Failed statements are logged to t, so a
// test may provoke them on purpose.
func open(t *testing.T) *gorm.DB {
	t.Helper()
	declared := core.Module{Name: external.ModuleName, Resources: []any{migrations.Migrations()}}
	d := dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true, Log: t}, catalog.Module(), declared)
	return d.DB()
}

func enter(t *testing.T, id tenant.ID) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), id)
}

func put(t *testing.T, s writes.Store, ctx context.Context, r writes.Record, issue *external.IssueState) {
	t.Helper()
	if err := s.Put(ctx, r, issue); err != nil {
		t.Fatalf("Put %q: %v", r.Key, err)
	}
}

// rows returns the rows of T in the context's tenant matching the condition.
func rows[T any](t *testing.T, gdb *gorm.DB, ctx context.Context, query string, args ...any) []T {
	t.Helper()
	var out []T
	if err := gdb.WithContext(ctx).Where(query, args...).Find(&out).Error; err != nil {
		t.Fatal(err)
	}
	return out
}

// service returns a Service over s whose fake forge holds one repository,
// with proj registered on it.
func service(t *testing.T, s writes.Store, clk clock.Clock) (*writes.Service, *forgetest.Forge, forge.Repo) {
	t.Helper()
	fg := forgetest.NewForge(forgeURL, clk)
	fg.AddRepo(remote, forge.RepoInfo{ID: "repo-1", DefaultBranch: "main"})
	repo, ok := fg.Recognize(remote)
	if !ok {
		t.Fatalf("the forge does not recognize %s", remote)
	}
	projects := externaltest.New()
	projects.AddProject(external.Project{ID: proj, Name: "app", DefaultBranch: "main"}, remote)
	svc, err := writes.New(writes.Options{
		Store: s, Projects: projects, Forges: []forge.Forge{fg}, Gate: forgetest.NewGate(), Clock: clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	return svc, fg, repo
}

// writeTxCounter passes statements to the pool it wraps and counts the
// transactions begun on it that are not read-only.
type writeTxCounter struct {
	gorm.ConnPool
	n atomic.Int64
}

// BeginTx implements gorm.ConnPoolBeginner.
func (c *writeTxCounter) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	if opts == nil || !opts.ReadOnly {
		c.n.Add(1)
	}
	switch b := c.ConnPool.(type) {
	case gorm.TxBeginner:
		tx, err := b.BeginTx(ctx, opts)
		if err != nil {
			return nil, err
		}
		return tx, nil
	case gorm.ConnPoolBeginner:
		return b.BeginTx(ctx, opts)
	}
	return nil, gorm.ErrInvalidTransaction
}

// countWriteTxs returns a handle on gdb's database and the number of write
// transactions begun through it so far.
func countWriteTxs(gdb *gorm.DB) (*gorm.DB, *atomic.Int64) {
	c := &writeTxCounter{ConnPool: gdb.Statement.ConnPool}
	counted := gdb.Session(&gorm.Session{NewDB: true, Context: context.Background()})
	counted.Statement.ConnPool = c
	return counted, &c.n
}

// kindNamed returns external's query kind called name.
func kindNamed(t *testing.T, name string) querykind.Kind {
	t.Helper()
	for _, k := range store.Kinds() {
		if k.Descriptor().Name == name {
			return k
		}
	}
	t.Fatalf("no query kind %s", name)
	return nil
}

func sameRecord(a, b writes.Record) bool {
	return a.Key == b.Key && a.Project == b.Project && a.Op == b.Op && a.Digest == b.Digest &&
		a.State == b.State && a.Sent.At.Equal(b.Sent.At) && a.Sent.Reruns == b.Sent.Reruns &&
		a.Outcome == b.Outcome && a.Failure == b.Failure && a.Text == b.Text
}

// TestSQLStoreContract checks that the SQL store passes the store contract
// suite.
func TestSQLStoreContract(t *testing.T) {
	writestest.RunStoreContract(t, func(t *testing.T) writestest.Fixture {
		return writestest.Fixture{Store: writesql.New(open(t), clocktest.New(epoch)), Enter: enter}
	})
}

// TestSQLStoreSatisfiesPort checks that every field of a record survives the
// tables, that the queried fields are columns and that a Put failing in the
// database writes nothing.
func TestSQLStoreSatisfiesPort(t *testing.T) {
	gdb := open(t)
	var s writes.Store = writesql.New(gdb, clocktest.New(epoch))
	ctx := enter(t, tenantA)
	east := time.FixedZone("UTC+8", 8*3600)

	opened := writes.Record{
		Key: "k-open", Project: proj, Digest: "d-open", State: writes.StateSucceeded,
		Op: forge.Op{
			Kind: forge.OpOpenIssue, Item: "item-1", Title: "title", Body: "body\nwith \"quotes\"",
			Issue: external.IssueRef{Ref: "i0", URL: "u0"}, Parent: external.IssueRef{Ref: "p"},
			Child: external.IssueRef{Ref: "c"}, Reason: external.CloseNotPlanned, Branch: "b",
			Target: "main", Head: "h", Expected: "e", Next: "n",
			Request: external.CheckRequestRef{Ref: "req-1", URL: "ru"},
		},
		Sent: forge.Sent{At: time.Date(2027, 1, 1, 17, 0, 0, 123456789, east), Reruns: 2},
		Outcome: forge.Outcome{
			Issue:       external.IssueRef{Ref: "i1", URL: "u1"},
			Request:     external.CheckRequestRef{Ref: "req-2", URL: "ru2"},
			FastForward: external.FastForwardResult{Outcome: external.FastForwardProtectionRejected, Text: "refused"},
		},
	}
	failed := writes.Record{
		Key: "k-retry", Project: proj, Digest: "d-retry", State: writes.StateFailed,
		Op:      forge.Op{Kind: forge.OpRetryCheck, Request: external.CheckRequestRef{Ref: "req-3"}},
		Sent:    forge.Sent{At: epoch, Reruns: 4},
		Failure: external.CauseNotApplied, Text: "not applied",
	}
	put(t, s, ctx, opened, &external.IssueState{Item: "item-1", Issue: opened.Outcome.Issue, Open: true})
	put(t, s, ctx, failed, nil)
	for _, want := range []writes.Record{opened, failed} {
		got, ok, err := s.Record(ctx, want.Key)
		if err != nil || !ok || !sameRecord(got, want) {
			t.Errorf("Record %q = %+v, %v, %v; want %+v", want.Key, got, ok, err, want)
		}
	}

	row := rows[store.WriteRecordRow](t, gdb, ctx, "idempotency_key = ?", "k-open")[0]
	if row.OpKind != "open-issue" || row.ItemID != "item-1" || row.RequestRef != "req-1" || row.State != "succeeded" {
		t.Errorf("query columns = %q, %q, %q, %q", row.OpKind, row.ItemID, row.RequestRef, row.State)
	}
	if failedRow := rows[store.WriteRecordRow](t, gdb, ctx, "idempotency_key = ?", "k-retry")[0]; failedRow.Outcome != "" {
		t.Errorf("a failed record stores outcome %q, want none", failedRow.Outcome)
	}
	issue := rows[store.IssueRow](t, gdb, ctx, "project_id = ? AND item_id = ?", proj, "item-1")
	if len(issue) != 1 || issue[0].IssueRef != "i1" || issue[0].IssueURL != "u1" || !issue[0].Open {
		t.Errorf("issue rows = %+v, want i1 open", issue)
	}

	// The issue row's insert fails on the unique issue reference; the record
	// written before it in the same Put is rolled back.
	clash := writes.Record{
		Key: "k-clash", Project: proj, Digest: "d-clash", State: writes.StateSucceeded,
		Op:   forge.Op{Kind: forge.OpOpenIssue, Item: "item-2", Title: "t", Body: "b"},
		Sent: forge.Sent{At: epoch},
	}
	if err := s.Put(ctx, clash, &external.IssueState{Item: "item-2", Issue: external.IssueRef{Ref: "i1"}, Open: true}); err == nil {
		t.Fatal("Put whose issue row clashes returned nil")
	}
	if _, ok, err := s.Record(ctx, "k-clash"); err != nil || ok {
		t.Errorf("Record after a failing Put = %v, %v; want no record", ok, err)
	}
}

// TestSQLStoreSucceededIsFinal checks that a succeeded row is never replaced,
// by a later store over the same database or by concurrent puts.
func TestSQLStoreSucceededIsFinal(t *testing.T) {
	gdb := open(t)
	s := writesql.New(gdb, clocktest.New(epoch))
	ctx := enter(t, tenantA)
	done := writes.Record{
		Key: "k1", Project: proj, Digest: "d1", State: writes.StateSucceeded,
		Op:      forge.Op{Kind: forge.OpFastForward, Branch: "main", Expected: "e", Next: "n"},
		Sent:    forge.Sent{At: epoch},
		Outcome: forge.Outcome{FastForward: external.FastForwardResult{Outcome: external.FastForwardSucceeded}},
	}
	put(t, s, ctx, done, nil)
	before := rows[store.WriteRecordRow](t, gdb, ctx, "idempotency_key = ?", "k1")

	// A store opened later over the same database, as after a restart.
	later := writesql.New(gdb, clocktest.New(epoch))
	for _, state := range []writes.State{writes.StateSent, writes.StateFailed, writes.StateSucceeded} {
		r := done
		r.State, r.Digest, r.Sent.At = state, "d2", epoch.Add(time.Minute)
		r.Outcome = forge.Outcome{FastForward: external.FastForwardResult{Outcome: external.FastForwardHeadMoved}}
		if err := later.Put(ctx, r, nil); err == nil {
			t.Errorf("Put over a succeeded record as %q returned nil", state)
		}
	}
	if after := rows[store.WriteRecordRow](t, gdb, ctx, "idempotency_key = ?", "k1"); !reflect.DeepEqual(after, before) {
		t.Errorf("row after refused puts = %+v, want %+v", after, before)
	}

	// Concurrent puts of one sent key: once the succeeded put has committed,
	// no failed put replaces it.
	sent := done
	sent.Key, sent.State, sent.Outcome = "k2", writes.StateSent, forge.Outcome{}
	put(t, s, ctx, sent, nil)
	var wg sync.WaitGroup
	for i := range 9 {
		wg.Go(func() {
			r := sent
			if i == 4 {
				r.State, r.Outcome = writes.StateSucceeded, done.Outcome
			} else {
				r.State, r.Failure, r.Text = writes.StateFailed, external.CauseRejected, "refused"
			}
			err := s.Put(ctx, r, nil)
			if r.State == writes.StateSucceeded && err != nil {
				t.Errorf("succeeded Put: %v", err)
			}
		})
	}
	wg.Wait()
	if got, _, err := s.Record(ctx, "k2"); err != nil || got.State != writes.StateSucceeded || got.Outcome != done.Outcome {
		t.Errorf("Record after concurrent puts = %+v, %v; want succeeded", got, err)
	}
}

// TestSQLStoreStampsRecordTimes checks that every Put sets updated_at from the
// clock, that a Put finishing the record sets finished_at and that a Put
// sending it again clears finished_at.
func TestSQLStoreStampsRecordTimes(t *testing.T) {
	gdb := open(t)
	clk := clocktest.New(epoch)
	s := writesql.New(gdb, clk)
	ctx := enter(t, tenantA)
	r := writes.Record{
		Key: "k1", Project: proj, Digest: "d1",
		Op:   forge.Op{Kind: forge.OpCloseIssue, Issue: external.IssueRef{Ref: "i1"}, Reason: external.CloseCompleted},
		Sent: forge.Sent{At: epoch},
	}
	for _, step := range []struct {
		state    writes.State
		finished bool
	}{
		{writes.StateSent, false},
		{writes.StateFailed, true},
		{writes.StateSent, false},
		{writes.StateSucceeded, true},
	} {
		clk.Advance(time.Minute)
		now := clk.Now()
		r.State, r.Sent.At = step.state, now
		put(t, s, ctx, r, nil)
		row := rows[store.WriteRecordRow](t, gdb, ctx, "idempotency_key = ?", "k1")[0]
		if row.UpdatedAt == nil || !row.UpdatedAt.Equal(now) {
			t.Errorf("updated_at after a %q Put = %v, want %v", step.state, row.UpdatedAt, now)
		}
		switch {
		case step.finished && (row.FinishedAt == nil || !row.FinishedAt.Equal(now)):
			t.Errorf("finished_at after a %q Put = %v, want %v", step.state, row.FinishedAt, now)
		case !step.finished && row.FinishedAt != nil:
			t.Errorf("finished_at after a %q Put = %v, want none", step.state, row.FinishedAt)
		}
	}
}

// TestUnsentRecordShowsNoSendTime checks that external.write_records shows no
// send time for a write that succeeded without a send, and the send time of
// one that was sent.
func TestUnsentRecordShowsNoSendTime(t *testing.T) {
	gdb := open(t)
	clk := clocktest.New(epoch)
	svc, fg, repo := service(t, writesql.New(gdb, clk), clk)
	ctx := enter(t, tenantA)
	issue := fg.AddIssue(repo, forge.Issue{Open: true}).Ref
	if err := svc.ReopenIssue(ctx, "k-unsent", proj, issue); err != nil {
		t.Fatal(err)
	}
	if err := svc.CloseIssue(ctx, "k-sent", proj, issue, external.CloseCompleted); err != nil {
		t.Fatal(err)
	}
	kind := kindNamed(t, "external.write_records")
	err := dbtx.ReadOnly(ctx, gdb, nil, func(tx *gorm.DB) error {
		for _, c := range []struct {
			key  string
			want any
		}{{"k-unsent", nil}, {"k-sent", epoch.Format(time.RFC3339Nano)}} {
			rec, err := kind.Get(ctx, tx, c.key)
			if err != nil {
				return err
			}
			if got := rec["sent_at"]; got != c.want {
				t.Errorf("sent_at of %s = %v, want %v", c.key, got, c.want)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestSQLStoreStampsTargetBranch checks that recorded_at is the instant a
// target branch was first recorded.
func TestSQLStoreStampsTargetBranch(t *testing.T) {
	gdb := open(t)
	clk := clocktest.New(epoch)
	s := writesql.New(gdb, clk)
	ctx := enter(t, tenantA)
	for range 2 {
		if err := s.AddTargetBranch(ctx, proj, "main"); err != nil {
			t.Fatalf("AddTargetBranch: %v", err)
		}
		clk.Advance(time.Minute)
	}
	got := rows[store.TargetBranchRow](t, gdb, ctx, "project_id = ? AND branch = ?", proj, "main")
	if len(got) != 1 || got[0].RecordedAt == nil || !got[0].RecordedAt.Equal(epoch) {
		t.Errorf("target branch rows = %+v, want one recorded at %v", got, epoch)
	}
}

// TestSecondReadOpensNoWriteTransaction checks that a conclusion read opens a
// write transaction only to record a target branch the first time: a second
// read of the same branch opens none.
func TestSecondReadOpensNoWriteTransaction(t *testing.T) {
	gdb, writeTxs := countWriteTxs(open(t))
	clk := clocktest.New(epoch)
	svc, fg, repo := service(t, writesql.New(gdb, clk), clk)
	ctx := enter(t, tenantA)
	req, err := svc.StartCheck(ctx, "k1", proj, "task/x", "c1", "main")
	if err != nil {
		t.Fatal(err)
	}
	fg.SetHead(repo, "stable", "c2")
	for _, c := range []struct {
		name string
		read func() error
	}{
		{"SegmentConclusion", func() error {
			_, err := svc.SegmentConclusion(ctx, proj, req, "c1", "release")
			return err
		}},
		{"BranchConclusion", func() error {
			_, err := svc.BranchConclusion(ctx, proj, "stable")
			return err
		}},
	} {
		for i, want := range []int64{1, 0} {
			before := writeTxs.Load()
			if err := c.read(); err != nil {
				t.Fatalf("%s: %v", c.name, err)
			}
			if got := writeTxs.Load() - before; got != want {
				t.Errorf("read %d of %s opened %d write transactions, want %d", i+1, c.name, got, want)
			}
		}
	}
}

// TestSQLStoreTargetBranchRecordedMeanwhile checks that a target branch
// another caller records between the check for it and the insert is not an
// error.
func TestSQLStoreTargetBranchRecordedMeanwhile(t *testing.T) {
	gdb := open(t)
	clk := clocktest.New(epoch)
	s := writesql.New(gdb, clk)
	ctx := enter(t, tenantA)
	var once sync.Once
	insertFirst := func(tx *gorm.DB) {
		if tx.Statement.Table != (store.TargetBranchRow{}).TableName() {
			return
		}
		once.Do(func() {
			_, err := tx.Statement.ConnPool.ExecContext(tx.Statement.Context,
				"INSERT INTO external_target_branches (tenant_id, project_id, branch, recorded_at) VALUES (?, ?, ?, ?)",
				string(tenantA), string(proj), "main", epoch.Add(-time.Minute))
			if err != nil {
				t.Errorf("insert the other caller's row: %v", err)
			}
		})
	}
	if err := gdb.Callback().Create().Before("gorm:create").Register("test:recorded-meanwhile", insertFirst); err != nil {
		t.Fatal(err)
	}
	if err := s.AddTargetBranch(ctx, proj, "main"); err != nil {
		t.Errorf("AddTargetBranch = %v, want nil", err)
	}
	got := rows[store.TargetBranchRow](t, gdb, ctx, "project_id = ? AND branch = ?", proj, "main")
	if len(got) != 1 || got[0].RecordedAt == nil || !got[0].RecordedAt.Equal(epoch.Add(-time.Minute)) {
		t.Errorf("target branch rows = %+v, want the other caller's row", got)
	}
}

// TestSQLStoreTenantScoped checks that records, issue rows and target branches
// of one project and key are kept per tenant.
func TestSQLStoreTenantScoped(t *testing.T) {
	gdb := open(t)
	s := writesql.New(gdb, clocktest.New(epoch))
	a, b := enter(t, tenantA), enter(t, tenantB)
	rec := writes.Record{
		Key: "k1", Project: proj, Digest: "d1", State: writes.StateSucceeded,
		Op:   forge.Op{Kind: forge.OpOpenIssue, Item: "item", Title: "t", Body: "b"},
		Sent: forge.Sent{At: epoch},
	}
	refs := map[tenant.ID]external.IssueRef{tenantA: {Ref: "ia"}, tenantB: {Ref: "ib"}}
	for _, c := range []struct {
		id  tenant.ID
		ctx context.Context
	}{{tenantA, a}, {tenantB, b}} {
		r := rec
		r.Outcome = forge.Outcome{Issue: refs[c.id]}
		put(t, s, c.ctx, r, &external.IssueState{Item: "item", Issue: refs[c.id], Open: true})
		for range 2 {
			if err := s.AddTargetBranch(c.ctx, proj, "main"); err != nil {
				t.Fatalf("AddTargetBranch in %s: %v", c.id, err)
			}
		}
	}
	for _, c := range []struct {
		id  tenant.ID
		ctx context.Context
	}{{tenantA, a}, {tenantB, b}} {
		if got, ok, err := s.IssueOf(c.ctx, proj, "item"); err != nil || !ok || got != refs[c.id] {
			t.Errorf("IssueOf in %s = %+v, %v, %v; want %+v", c.id, got, ok, err, refs[c.id])
		}
		if got, _, err := s.Record(c.ctx, "k1"); err != nil || got.Outcome.Issue != refs[c.id] {
			t.Errorf("Record in %s = %+v, %v; want outcome %+v", c.id, got, err, refs[c.id])
		}
		recs := rows[store.WriteRecordRow](t, gdb, c.ctx, "1 = 1")
		issues := rows[store.IssueRow](t, gdb, c.ctx, "1 = 1")
		branches := rows[store.TargetBranchRow](t, gdb, c.ctx, "1 = 1")
		if len(recs) != 1 || recs[0].TenantID != c.id || len(issues) != 1 || issues[0].TenantID != c.id ||
			len(branches) != 1 || branches[0].TenantID != c.id || branches[0].Branch != "main" {
			t.Errorf("rows in %s = %+v, %+v, %+v; want one of each in the tenant", c.id, recs, issues, branches)
		}
	}
	if err := s.AddTargetBranch(context.Background(), proj, "main"); err == nil || errors.Is(err, external.ErrInvalid) {
		t.Errorf("AddTargetBranch without a tenant = %v, want a tenant error", err)
	}
}
