package kinds

import (
	"context"
	"errors"
	"net/url"
	"reflect"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/store"
	"github.com/wangzw/deepflow/internal/exec/migrations"
)

var epoch = time.Date(2027, 1, 1, 10, 0, 0, 0, time.UTC)

type fixture struct {
	db      *gorm.DB
	first   context.Context
	second  context.Context
	project ids.ProjectID
	// fetches are the first tenant's records, oldest first.
	fetches []store.Fetch
}

func openFixture(t *testing.T) *fixture {
	t.Helper()
	tables := core.Module{Name: "exec-tables", Resources: []any{db.Migrations{FS: migrations.FS}}}
	handle := dbtest.OpenWith(t, sqlitetest.Options{
		Query:            url.Values{"_pragma": {"foreign_keys(1)"}},
		DeclarationsOnly: true,
		Log:              t,
	}, catalog.Module(), tables).DB()
	fx := &fixture{
		db:      handle,
		first:   tenanttest.Enter(t, t.Context(), "tenant-one"),
		second:  tenanttest.Enter(t, t.Context(), "tenant-two"),
		project: ids.New[ids.ProjectID](),
	}
	sb := fx.sandbox(t, fx.first, "sb", fx.project)
	service := fx.sandbox(t, fx.first, "service", "")
	cmds := []store.Command{
		fx.command(t, fx.first, "c1", sb.ID),
		fx.command(t, fx.first, "c2", sb.ID),
		fx.command(t, fx.first, "c3", sb.ID),
		fx.command(t, fx.first, "c4", service.ID),
	}
	absent := []exec.MissingCredential{{Name: "b", Reason: exec.MissingAbsent}}
	unavailable := []exec.MissingCredential{{Name: "c", Reason: exec.MissingUnavailable}}
	fx.add(t, cmds[0], "o1", 0, []string{"a"}, nil)
	fx.add(t, cmds[0], "o2", time.Minute, []string{"a", "b"}, absent)
	fx.add(t, cmds[1], "o1", 2*time.Minute, []string{"a", "c"}, nil)
	fx.add(t, cmds[2], "o1", 3*time.Minute, []string{"c"}, unavailable)
	fx.add(t, cmds[3], "o2", 4*time.Minute, []string{"d"}, nil)

	other := fx.sandbox(t, fx.second, "sb", ids.New[ids.ProjectID]())
	cmd := fx.command(t, fx.second, "c1", other.ID)
	if _, err := store.InsertFetch(fx.second, handle, store.Fetch{Command: cmd.ID, Origin: "o1", At: epoch.Add(time.Hour), Names: []string{"x"}, OK: true}); err != nil {
		t.Fatal(err)
	}
	return fx
}

func (fx *fixture) sandbox(t *testing.T, ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID) store.Sandbox {
	t.Helper()
	s, created, err := store.CreateSandbox(ctx, fx.db, store.Sandbox{
		ID: ids.New[ids.SandboxID](), Key: key, Project: project, Kind: exec.KindSession, CreatedAt: epoch,
		Declaration: exec.Declaration{Image: "image:1"},
	})
	if err != nil || !created {
		t.Fatalf("CreateSandbox(%q) = created %v, error %v", key, created, err)
	}
	if err := store.TransitionSandbox(ctx, fx.db, s.ID, []store.SandboxState{store.SandboxCreating}, store.SandboxRunning, epoch); err != nil {
		t.Fatal(err)
	}
	return s
}

func (fx *fixture) command(t *testing.T, ctx context.Context, key ids.IdempotencyKey, sandbox ids.SandboxID) store.Command {
	t.Helper()
	c, created, err := store.InsertCommand(ctx, fx.db, store.Command{
		ID: ids.New[ids.CommandID](), Key: key, Sandbox: sandbox, Origin: "o1", Argv: []string{"true"}, Dir: "/work",
		State: exec.CommandStarting, CreatedAt: epoch, Timeout: time.Minute,
	})
	if err != nil || !created {
		t.Fatalf("InsertCommand(%q) = created %v, error %v", key, created, err)
	}
	return c
}

func (fx *fixture) add(t *testing.T, c store.Command, origin exec.OriginID, at time.Duration, names []string, missing []exec.MissingCredential) {
	t.Helper()
	f, err := store.InsertFetch(fx.first, fx.db, store.Fetch{
		Command: c.ID, Origin: origin, At: epoch.Add(at), Names: names, OK: len(missing) == 0, Missing: missing,
	})
	if err != nil {
		t.Fatalf("InsertFetch: %v", err)
	}
	fx.fetches = append(fx.fetches, f)
}

// newest returns the records of the first tenant that keep accepts, newest
// first.
func (fx *fixture) newest(keep func(store.Fetch) bool) []string {
	var out []string
	for _, f := range slices.Backward(fx.fetches) {
		if keep(f) {
			out = append(out, fetchID(f))
		}
	}
	return out
}

func summaryIDs(p querykind.Page) []string {
	out := make([]string, len(p.Items))
	for i, s := range p.Items {
		out[i] = s.ID
	}
	return out
}

func (fx *fixture) list(t *testing.T, ctx context.Context, filter map[string]any, cursor string, limit int) querykind.Page {
	t.Helper()
	p, err := NewFetchKind(fx.db).List(ctx, nil, querykind.ListRequest{Filter: filter, Cursor: cursor, Limit: limit})
	if err != nil {
		t.Fatalf("List(%v): %v", filter, err)
	}
	return p
}

func TestFetchKindDescriptor(t *testing.T) {
	kind := NewFetchKind(nil)
	d := kind.Descriptor()
	if err := querykind.Validate(d); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if d.Name != "exec.credential_fetch" || d.Module != exec.ModuleName || !slices.Equal(d.Tables, []string{"exec_credential_fetches"}) {
		t.Errorf("descriptor name %q, module %q, tables %v", d.Name, d.Module, d.Tables)
	}
	if err := querykind.Coverage([]string{"exec_credential_fetches"}, []querykind.Kind{kind}); err != nil {
		t.Errorf("Coverage: %v", err)
	}
}

func TestFetchKindList(t *testing.T) {
	fx := openFixture(t)
	all := fx.newest(func(store.Fetch) bool { return true })
	p := fx.list(t, fx.first, nil, "", 100)
	if got := summaryIDs(p); !slices.Equal(got, all) || p.Total != len(all) || p.Next != "" {
		t.Fatalf("all = %v total %d next %q; want %v total %d and no next", got, p.Total, p.Next, all, len(all))
	}
	newest := p.Items[0]
	if newest.Title != "d" || newest.Status != "ok" || !newest.Time.Equal(epoch.Add(4*time.Minute)) {
		t.Errorf("newest summary %+v", newest)
	}
	if s := p.Items[1]; s.Title != "c" || s.Status != "missing" {
		t.Errorf("missing summary %+v", s)
	}
	if s := p.Items[3]; s.Title != "a, b" {
		t.Errorf("title %q, want the comma-joined names", s.Title)
	}

	c1 := fx.fetches[0].Command
	cases := []struct {
		name   string
		filter map[string]any
		keep   func(store.Fetch) bool
	}{
		{"command", map[string]any{"command": string(c1)}, func(f store.Fetch) bool { return f.Command == c1 }},
		{"project", map[string]any{"project": string(fx.project)}, func(f store.Fetch) bool { return f.Project == fx.project }},
		{"origin", map[string]any{"origin": "o2"}, func(f store.Fetch) bool { return f.Origin == "o2" }},
		{"ok true", map[string]any{"ok": true}, func(f store.Fetch) bool { return f.OK }},
		{"ok false", map[string]any{"ok": false}, func(f store.Fetch) bool { return !f.OK }},
		{"from inclusive", map[string]any{"from": epoch.Add(time.Minute).Format(time.RFC3339)}, func(f store.Fetch) bool { return !f.At.Before(epoch.Add(time.Minute)) }},
		{"to exclusive", map[string]any{"to": epoch.Add(3 * time.Minute).Format(time.RFC3339)}, func(f store.Fetch) bool { return f.At.Before(epoch.Add(3 * time.Minute)) }},
		{"combined", map[string]any{
			"origin": "o1", "ok": true,
			"from": epoch.Format(time.RFC3339), "to": epoch.Add(3 * time.Minute).Format(time.RFC3339),
		}, func(f store.Fetch) bool { return f.Origin == "o1" && f.OK && f.At.Before(epoch.Add(3*time.Minute)) }},
	}
	for _, c := range cases {
		want := fx.newest(c.keep)
		p := fx.list(t, fx.first, c.filter, "", 100)
		if got := summaryIDs(p); !slices.Equal(got, want) || p.Total != len(want) {
			t.Errorf("filter %s: got %v total %d, want %v", c.name, got, p.Total, want)
		}
	}

	var seen []string
	cursor := ""
	total := len(all)
	for range 20 {
		p := fx.list(t, fx.first, nil, cursor, 1)
		if p.Total != total {
			t.Errorf("Total = %d while paging, want %d", p.Total, total)
		}
		seen = append(seen, summaryIDs(p)...)
		if cursor = p.Next; cursor == "" {
			break
		}
		if len(seen) == 2 {
			cmd := fx.command(t, fx.first, "c5", fx.sandboxOf(t))
			fx.add(t, cmd, "o1", time.Hour, []string{"late"}, nil)
			total++
		}
	}
	if !slices.Equal(seen, all) {
		t.Errorf("paging with a record added between pages = %v, want %v", seen, all)
	}

	for name, req := range map[string]querykind.ListRequest{
		"unknown key":  {Filter: map[string]any{"color": "red"}, Limit: 1},
		"bad ok":       {Filter: map[string]any{"ok": "yes"}, Limit: 1},
		"bad time":     {Filter: map[string]any{"from": "yesterday"}, Limit: 1},
		"empty string": {Filter: map[string]any{"command": ""}, Limit: 1},
		"cursor text":  {Cursor: "%%%", Limit: 1},
		"cursor parts": {Cursor: "YQ", Limit: 1},
	} {
		if _, err := NewFetchKind(fx.db).List(fx.first, nil, req); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("%s: error %v, want ErrInvalidFilter", name, err)
		}
	}
}

// sandboxOf returns the id of the first tenant's sandbox of the project.
func (fx *fixture) sandboxOf(t *testing.T) ids.SandboxID {
	t.Helper()
	c, err := store.GetCommand(fx.first, fx.db, fx.fetches[0].Command)
	if err != nil {
		t.Fatal(err)
	}
	return c.Sandbox
}

func TestFetchKindGet(t *testing.T) {
	fx := openFixture(t)
	kind := NewFetchKind(fx.db)
	f := fx.fetches[1]
	rec, err := kind.Get(fx.first, nil, fetchID(f))
	if err != nil {
		t.Fatal(err)
	}
	want := querykind.Record{
		"id":      fetchID(f),
		"command": string(f.Command),
		"seq":     f.Seq,
		"project": string(fx.project),
		"origin":  "o2",
		"at":      "2027-01-01T10:01:00Z",
		"names":   []string{"a", "b"},
		"ok":      false,
		"missing": []map[string]string{{"name": "b", "reason": "absent"}},
	}
	if !reflect.DeepEqual(rec, want) {
		t.Errorf("record = %v, want %v", rec, want)
	}
	for _, id := range []string{"", "nocolon", ":1", string(f.Command) + ":0", string(f.Command) + ":01", string(f.Command) + ":x", string(f.Command) + ":99", "other:1"} {
		if _, err := kind.Get(fx.first, nil, id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get(%q): error %v, want ErrNotFound", id, err)
		}
	}
}

func TestFetchKindTenants(t *testing.T) {
	fx := openFixture(t)
	p := fx.list(t, fx.second, nil, "", 100)
	if len(p.Items) != 1 || p.Total != 1 {
		t.Fatalf("second tenant sees %d items, total %d; want 1", len(p.Items), p.Total)
	}
	if p := fx.list(t, fx.first, nil, "", 100); p.Total != len(fx.fetches) {
		t.Errorf("first tenant total %d, want %d", p.Total, len(fx.fetches))
	}
	kind := NewFetchKind(fx.db)
	if _, err := kind.Get(fx.second, nil, fetchID(fx.fetches[0])); !errors.Is(err, querykind.ErrNotFound) {
		t.Errorf("Get of the first tenant's record in the second: error %v, want ErrNotFound", err)
	}
}

func TestFetchKindCallerTx(t *testing.T) {
	fx := openFixture(t)
	kind := NewFetchKind(fx.db)
	req := querykind.ListRequest{Limit: 10}
	err := dbtx.ReadOnly(fx.first, fx.db, nil, func(tx *gorm.DB) error {
		p, err := kind.List(fx.first, tx, req)
		if err != nil {
			return err
		}
		if p.Total != len(fx.fetches) {
			t.Errorf("Total in the caller's transaction = %d, want %d", p.Total, len(fx.fetches))
		}
		_, err = kind.Get(fx.first, tx, fetchID(fx.fetches[0]))
		return err
	})
	if err != nil {
		t.Fatalf("with the caller's transaction: %v", err)
	}
	if p, err := kind.List(fx.first, nil, req); err != nil || p.Total != len(fx.fetches) {
		t.Errorf("with a nil tx: total %d, error %v", p.Total, err)
	}
	if _, err := kind.List(fx.first, fx.db, req); !errors.Is(err, dbtx.ErrNotTransaction) {
		t.Errorf("List with a handle that is not a transaction: error %v, want ErrNotTransaction", err)
	}
	if _, err := kind.Get(fx.first, fx.db, fetchID(fx.fetches[0])); !errors.Is(err, dbtx.ErrNotTransaction) {
		t.Errorf("Get with a handle that is not a transaction: error %v, want ErrNotTransaction", err)
	}
}

func TestFetchKindNoValues(t *testing.T) {
	fx := openFixture(t)
	kind := NewFetchKind(fx.db)
	rec, err := kind.Get(fx.first, nil, fetchID(fx.fetches[1]))
	if err != nil {
		t.Fatal(err)
	}
	var got, want []string
	for k := range rec {
		got = append(got, k)
	}
	for _, f := range kind.Descriptor().Fields {
		want = append(want, f.Name)
	}
	sort.Strings(got)
	sort.Strings(want)
	if !slices.Equal(got, want) {
		t.Errorf("record keys %v, want the declared fields %v", got, want)
	}
}
