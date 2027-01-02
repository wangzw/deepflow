package kinds

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/store"
	"github.com/wangzw/deepflow/internal/exec/migrations"
)

type sandboxFixture struct {
	db      *gorm.DB
	first   context.Context
	second  context.Context
	project ids.ProjectID
	// boxes are the first tenant's sandboxes, oldest first.
	boxes []store.Sandbox
}

const (
	credentialID    = "cred-id-7f3a"
	credentialAlias = "token-alias-9c1d"
)

func openSandboxFixture(t *testing.T) *sandboxFixture {
	t.Helper()
	tables := core.Module{Name: "exec-tables", Resources: []any{db.Migrations{FS: migrations.FS}}}
	handle := dbtest.OpenWith(t, sqlitetest.Options{
		Query:            url.Values{"_pragma": {"foreign_keys(1)"}},
		DeclarationsOnly: true,
		Log:              t,
	}, catalog.Module(), tables).DB()
	fx := &sandboxFixture{
		db:      handle,
		first:   tenanttest.Enter(t, t.Context(), "tenant-one"),
		second:  tenanttest.Enter(t, t.Context(), "tenant-two"),
		project: ids.New[ids.ProjectID](),
	}
	fx.add(t, fx.first, "a", fx.project, exec.KindSession, 0, store.SandboxRunning)
	fx.add(t, fx.first, "b", fx.project, exec.KindDedicated, time.Minute, store.SandboxSuspended)
	fx.add(t, fx.first, "c", "", exec.KindSession, time.Minute, store.SandboxRunning)
	fx.add(t, fx.first, "d", fx.project, exec.KindSession, 2*time.Minute, store.SandboxDestroyed)
	fx.add(t, fx.second, "a", ids.New[ids.ProjectID](), exec.KindSession, 0, store.SandboxRunning)
	return fx
}

func (fx *sandboxFixture) add(t *testing.T, ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, kind exec.SandboxKind, at time.Duration, state store.SandboxState) {
	t.Helper()
	s, created, err := store.CreateSandbox(ctx, fx.db, store.Sandbox{
		ID: ids.New[ids.SandboxID](), Key: key, Project: project, Kind: kind, CreatedAt: epoch.Add(at),
		Labels:      map[string]string{"role": string(key)},
		Declaration: exec.Declaration{Image: "image:1", Mounts: []exec.Mount{{HostPath: "/src", ReadOnly: true}}, Env: map[string]string{"MODE": "test"}},
	})
	if err != nil || !created {
		t.Fatalf("CreateSandbox(%q) = created %v, error %v", key, created, err)
	}
	from := []store.SandboxState{store.SandboxCreating}
	if err = store.TransitionSandbox(ctx, fx.db, s.ID, from, store.SandboxRunning, epoch.Add(at+time.Second)); err != nil {
		t.Fatal(err)
	}
	if state != store.SandboxRunning {
		from = []store.SandboxState{store.SandboxRunning}
		if state == store.SandboxDestroyed {
			from = []store.SandboxState{store.SandboxRunning, store.SandboxSuspended}
		}
		if err = store.TransitionSandbox(ctx, fx.db, s.ID, from, state, epoch.Add(at+2*time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	got, err := store.GetSandbox(ctx, fx.db, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if ctx == fx.first {
		fx.boxes = append(fx.boxes, got)
	}
}

func (fx *sandboxFixture) newest(keep func(store.Sandbox) bool) []string {
	sorted := slices.Clone(fx.boxes)
	slices.SortFunc(sorted, func(a, b store.Sandbox) int {
		if c := b.CreatedAt.Compare(a.CreatedAt); c != 0 {
			return c
		}
		return strings.Compare(string(b.ID), string(a.ID))
	})
	var out []string
	for _, s := range sorted {
		if keep(s) {
			out = append(out, string(s.ID))
		}
	}
	return out
}

func (fx *sandboxFixture) list(t *testing.T, ctx context.Context, filter map[string]any, cursor string, limit int) querykind.Page {
	t.Helper()
	p, err := NewSandboxKind(fx.db).List(ctx, nil, querykind.ListRequest{Filter: filter, Cursor: cursor, Limit: limit})
	if err != nil {
		t.Fatalf("List(%v): %v", filter, err)
	}
	return p
}

func TestSandboxKindDescriptor(t *testing.T) {
	kind := NewSandboxKind(nil)
	d := kind.Descriptor()
	if err := querykind.Validate(d); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if d.Name != "exec.sandbox" || d.Module != exec.ModuleName || !slices.Equal(d.Tables, []string{"exec_sandboxes", "exec_sandbox_backends"}) {
		t.Errorf("descriptor name %q, module %q, tables %v", d.Name, d.Module, d.Tables)
	}
	if err := querykind.Coverage([]string{"exec_sandboxes", "exec_sandbox_backends"}, []querykind.Kind{kind}); err != nil {
		t.Errorf("Coverage: %v", err)
	}

	fx := openSandboxFixture(t)
	filters := map[string]any{"project": string(fx.project), "kind": "dedicated", "state": "suspended"}
	for _, f := range d.Filters {
		if _, ok := filters[f.Name]; !ok {
			t.Errorf("filter %q is not exercised by the test", f.Name)
		}
	}
	for name, value := range filters {
		filter := map[string]any{name: value}
		if err := querykind.CheckFilter(d, filter); err != nil {
			t.Errorf("CheckFilter(%v): %v", filter, err)
		}
		if _, err := NewSandboxKind(fx.db).List(fx.first, nil, querykind.ListRequest{Filter: filter, Limit: 1}); err != nil {
			t.Errorf("List(%v): %v", filter, err)
		}
	}
}

func TestSandboxKindListGet(t *testing.T) {
	fx := openSandboxFixture(t)
	all := fx.newest(func(store.Sandbox) bool { return true })
	p := fx.list(t, fx.first, nil, "", 100)
	if got := summaryIDs(p); !slices.Equal(got, all) || p.Total != len(all) || p.Next != "" {
		t.Fatalf("all = %v total %d next %q; want %v", got, p.Total, p.Next, all)
	}
	if s := p.Items[0]; s.Status != "destroyed" || !s.Time.Equal(epoch.Add(2*time.Minute)) || !strings.Contains(s.Title, "session") {
		t.Errorf("newest summary %+v", s)
	}

	cases := []struct {
		name   string
		filter map[string]any
		keep   func(store.Sandbox) bool
	}{
		{"project", map[string]any{"project": string(fx.project)}, func(s store.Sandbox) bool { return s.Project == fx.project }},
		{"kind", map[string]any{"kind": "dedicated"}, func(s store.Sandbox) bool { return s.Kind == exec.KindDedicated }},
		{"state", map[string]any{"state": "running"}, func(s store.Sandbox) bool { return s.State == store.SandboxRunning }},
		{"combined", map[string]any{"project": string(fx.project), "kind": "session", "state": "running"}, func(s store.Sandbox) bool {
			return s.Project == fx.project && s.Kind == exec.KindSession && s.State == store.SandboxRunning
		}},
	}
	for _, c := range cases {
		want := fx.newest(c.keep)
		p := fx.list(t, fx.first, c.filter, "", 100)
		if got := summaryIDs(p); !slices.Equal(got, want) || p.Total != len(want) {
			t.Errorf("filter %s: got %v total %d, want %v", c.name, got, p.Total, want)
		}
	}

	var seen []string
	for cursor, n := "", 0; n < 20; n++ {
		p := fx.list(t, fx.first, nil, cursor, 1)
		seen = append(seen, summaryIDs(p)...)
		if cursor = p.Next; cursor == "" {
			break
		}
	}
	if !slices.Equal(seen, all) {
		t.Errorf("paging = %v, want %v", seen, all)
	}

	for name, req := range map[string]querykind.ListRequest{
		"unknown key":  {Filter: map[string]any{"color": "red"}, Limit: 1},
		"bad kind":     {Filter: map[string]any{"kind": "other"}, Limit: 1},
		"bad state":    {Filter: map[string]any{"state": "gone"}, Limit: 1},
		"empty string": {Filter: map[string]any{"project": ""}, Limit: 1},
		"cursor text":  {Cursor: "%%%", Limit: 1},
		"cursor parts": {Cursor: "YQ", Limit: 1},
	} {
		if _, err := NewSandboxKind(fx.db).List(fx.first, nil, req); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("%s: error %v, want ErrInvalidFilter", name, err)
		}
	}

	kind := NewSandboxKind(fx.db)
	s := fx.boxes[0]
	for _, b := range []struct {
		id string
		at time.Duration
	}{{"first", time.Hour}, {"second", 2 * time.Hour}} {
		if err := store.SetBackend(fx.first, fx.db, s.ID, "backend-"+b.id, epoch.Add(b.at)); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.SetSigner(fx.first, fx.db, s.ID, "signer-1"); err != nil {
		t.Fatal(err)
	}
	plan := fmt.Sprintf(`{"version":1,"named":{"deploy":%q,"api":"other"},"aliases":{"named-deploy":%q},"digest":"x"}`, credentialID, credentialAlias)
	if err := store.SetPlan(fx.first, fx.db, s.ID, []byte(plan)); err != nil {
		t.Fatal(err)
	}
	rec, err := kind.Get(fx.first, nil, string(s.ID))
	if err != nil {
		t.Fatal(err)
	}
	want := querykind.Record{
		"id":      string(s.ID),
		"key":     "a",
		"project": string(fx.project),
		"kind":    "session",
		"labels":  map[string]string{"role": "a"},
		"declaration": map[string]any{
			"image":  "image:1",
			"mounts": []map[string]any{{"host_path": "/src", "read_only": true}},
			"env":    map[string]string{"MODE": "test"},
		},
		"state":         "running",
		"created_at":    "2027-01-01T10:00:00Z",
		"running_since": "2027-01-01T10:00:01Z",
		"suspended_at":  "",
		"destroyed_at":  "",
		"backend_id":    "backend-second",
		"backends": []map[string]any{
			{"id": "backend-first", "created_at": "2027-01-01T11:00:00Z", "retired_at": "2027-01-01T12:00:00Z"},
			{"id": "backend-second", "created_at": "2027-01-01T12:00:00Z", "retired_at": ""},
		},
		"signer_command_id": "signer-1",
		"credentials":       []string{"api", "deploy"},
	}
	if !reflect.DeepEqual(rec, want) {
		t.Errorf("record = %v\nwant %v", rec, want)
	}
	for _, id := range []string{"", "nothing", string(fx.boxes[0].ID) + "x"} {
		if _, err := kind.Get(fx.first, nil, id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get(%q): error %v, want ErrNotFound", id, err)
		}
	}
	if _, err := kind.Get(fx.second, nil, string(s.ID)); !errors.Is(err, querykind.ErrNotFound) {
		t.Errorf("Get of the first tenant's sandbox in the second: error %v, want ErrNotFound", err)
	}
	if p := fx.list(t, fx.second, nil, "", 100); p.Total != 1 || len(p.Items) != 1 {
		t.Errorf("second tenant sees %d items, total %d; want 1", len(p.Items), p.Total)
	}
}

func TestSandboxKindNoCredentialValue(t *testing.T) {
	fx := openSandboxFixture(t)
	kind := NewSandboxKind(fx.db)
	s := fx.boxes[0]
	plan := fmt.Sprintf(`{"version":1,"named":{"deploy":%q},"aliases":{"named-deploy":%q},"digest":"x"}`, credentialID, credentialAlias)
	if err := store.SetPlan(fx.first, fx.db, s.ID, []byte(plan)); err != nil {
		t.Fatal(err)
	}
	rec, err := kind.Get(fx.first, nil, string(s.ID))
	if err != nil {
		t.Fatal(err)
	}
	if got := rec["credentials"]; !reflect.DeepEqual(got, []string{"deploy"}) {
		t.Errorf("credentials = %v, want the names only", got)
	}
	text := fmt.Sprint(rec)
	for _, secret := range []string{credentialID, credentialAlias, "digest"} {
		if strings.Contains(text, secret) {
			t.Errorf("record contains %q: %s", secret, text)
		}
	}
	var declared []string
	for _, f := range kind.Descriptor().Fields {
		declared = append(declared, f.Name)
	}
	for key := range rec {
		if !slices.Contains(declared, key) {
			t.Errorf("record key %q is not a declared field", key)
		}
	}

	if err = store.SetPlan(fx.first, fx.db, s.ID, []byte("not json")); err != nil {
		t.Fatal(err)
	}
	rec, err = kind.Get(fx.first, nil, string(s.ID))
	if err != nil || len(rec["credentials"].([]string)) != 0 {
		t.Errorf("unreadable plan: credentials %v, error %v; want none and no error", rec["credentials"], err)
	}
}
