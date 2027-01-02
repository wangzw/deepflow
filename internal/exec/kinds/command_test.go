package kinds

import (
	"context"
	"errors"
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

type commandFixture struct {
	db       *gorm.DB
	first    context.Context
	second   context.Context
	project  ids.ProjectID
	sandboxs []ids.SandboxID
	// commands are the first tenant's, oldest first.
	commands []store.Command
}

func openCommandFixture(t *testing.T) *commandFixture {
	t.Helper()
	tables := core.Module{Name: "exec-tables", Resources: []any{db.Migrations{FS: migrations.FS}}}
	handle := dbtest.OpenWith(t, sqlitetest.Options{
		Query:            url.Values{"_pragma": {"foreign_keys(1)"}},
		DeclarationsOnly: true,
		Log:              t,
	}, catalog.Module(), tables).DB()
	fx := &commandFixture{
		db:      handle,
		first:   tenanttest.Enter(t, t.Context(), "tenant-one"),
		second:  tenanttest.Enter(t, t.Context(), "tenant-two"),
		project: ids.New[ids.ProjectID](),
	}
	sb := (&fixture{db: handle}).sandbox
	a := sb(t, fx.first, "sa", fx.project)
	b := sb(t, fx.first, "sb", "")
	other := sb(t, fx.second, "sa", ids.New[ids.ProjectID]())
	fx.sandboxs = []ids.SandboxID{a.ID, b.ID}
	fx.add(t, fx.first, "c1", a.ID, "o1", "/a", 0)
	fx.add(t, fx.first, "c2", b.ID, "o2", "/b", time.Minute)
	fx.add(t, fx.first, "c3", a.ID, "o1", "/b", time.Minute)
	fx.add(t, fx.first, "c4", a.ID, "o2", "/a", 2*time.Minute)
	fx.add(t, fx.second, "c1", other.ID, "o1", "/a", 0)

	fin := exec.CommandFinished
	run := exec.CommandRunning
	reason, code, yes := exec.EndExited, 3, true
	at := epoch.Add(time.Hour)
	bs, bc := "backend-sandbox", "backend-command"
	for i, u := range []store.CommandUpdate{
		{State: &run, StartedAt: &at, ConfirmedStarted: &yes, BackendSandboxID: &bs, BackendCommandID: &bc},
		{State: &fin, Reason: &reason, ExitCode: &code, FinishedAt: &at},
	} {
		from := []exec.CommandState{exec.CommandStarting}
		if i == 1 {
			from = []exec.CommandState{exec.CommandStarting, exec.CommandRunning}
		}
		target := fx.commands[i].ID
		if _, err := store.UpdateCommand(fx.first, handle, target, from, u); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.TouchOutput(fx.first, handle, fx.commands[0].ID, epoch.Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	for i := range fx.commands {
		got, err := store.GetCommand(fx.first, handle, fx.commands[i].ID)
		if err != nil {
			t.Fatal(err)
		}
		fx.commands[i] = got
	}
	return fx
}

func (fx *commandFixture) add(t *testing.T, ctx context.Context, key ids.IdempotencyKey, sandbox ids.SandboxID, origin exec.OriginID, clone string, at time.Duration) {
	t.Helper()
	c, created, err := store.InsertCommand(ctx, fx.db, store.Command{
		ID: ids.New[ids.CommandID](), Key: key, Sandbox: sandbox, Origin: origin, MainClone: clone,
		Argv: []string{"make", "test"}, Dir: "/work", Env: map[string]string{"MODE": "test"}, Credentials: []string{"deploy", "api"},
		KeepStdin: true, State: exec.CommandStarting, CreatedAt: epoch.Add(at), Timeout: time.Minute,
	})
	if err != nil || !created {
		t.Fatalf("InsertCommand(%q) = created %v, error %v", key, created, err)
	}
	if ctx == fx.first {
		fx.commands = append(fx.commands, c)
	}
}

func (fx *commandFixture) newest(keep func(store.Command) bool) []string {
	sorted := slices.Clone(fx.commands)
	slices.SortFunc(sorted, func(a, b store.Command) int {
		if c := b.CreatedAt.Compare(a.CreatedAt); c != 0 {
			return c
		}
		return strings.Compare(string(b.ID), string(a.ID))
	})
	var out []string
	for _, c := range sorted {
		if keep(c) {
			out = append(out, string(c.ID))
		}
	}
	return out
}

func (fx *commandFixture) list(t *testing.T, ctx context.Context, filter map[string]any, cursor string, limit int) querykind.Page {
	t.Helper()
	p, err := NewCommandKind(fx.db).List(ctx, nil, querykind.ListRequest{Filter: filter, Cursor: cursor, Limit: limit})
	if err != nil {
		t.Fatalf("List(%v): %v", filter, err)
	}
	return p
}

func TestCommandKindDescriptor(t *testing.T) {
	kind := NewCommandKind(nil)
	d := kind.Descriptor()
	if err := querykind.Validate(d); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if d.Name != "exec.command" || d.Module != exec.ModuleName || !slices.Equal(d.Tables, []string{"exec_commands"}) {
		t.Errorf("descriptor name %q, module %q, tables %v", d.Name, d.Module, d.Tables)
	}
	if err := querykind.Coverage([]string{"exec_commands"}, []querykind.Kind{kind}); err != nil {
		t.Errorf("Coverage: %v", err)
	}
	for _, f := range d.Fields {
		if f.Name == "seq" || f.Name == "output" {
			t.Errorf("descriptor declares %q", f.Name)
		}
	}

	fx := openCommandFixture(t)
	filters := map[string]any{
		"sandbox": string(fx.sandboxs[0]), "project": string(fx.project), "state": "running", "origin": "o1",
		"main_clone": "/a", "from": epoch.Format(time.RFC3339), "to": epoch.Add(time.Hour).Format(time.RFC3339),
	}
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
		if _, err := NewCommandKind(fx.db).List(fx.first, nil, querykind.ListRequest{Filter: filter, Limit: 1}); err != nil {
			t.Errorf("List(%v): %v", filter, err)
		}
	}
}

func TestCommandKindListGet(t *testing.T) {
	fx := openCommandFixture(t)
	all := fx.newest(func(store.Command) bool { return true })
	p := fx.list(t, fx.first, nil, "", 100)
	if got := summaryIDs(p); !slices.Equal(got, all) || p.Total != len(all) || p.Next != "" {
		t.Fatalf("all = %v total %d next %q; want %v", got, p.Total, p.Next, all)
	}
	byID := map[string]querykind.Summary{}
	for _, s := range p.Items {
		byID[s.ID] = s
	}
	if s := byID[string(fx.commands[0].ID)]; s.Title != "make" || s.Status != "running" || !s.Time.Equal(epoch) {
		t.Errorf("running summary %+v", s)
	}
	if s := byID[string(fx.commands[1].ID)]; s.Status != "exited" {
		t.Errorf("finished summary %+v, want the end reason", s)
	}
	if s := byID[string(fx.commands[3].ID)]; s.Status != "starting" {
		t.Errorf("starting summary %+v", s)
	}

	from, to := epoch.Add(time.Minute), epoch.Add(2*time.Minute)
	cases := []struct {
		name   string
		filter map[string]any
		keep   func(store.Command) bool
	}{
		{"sandbox", map[string]any{"sandbox": string(fx.sandboxs[1])}, func(c store.Command) bool { return c.Sandbox == fx.sandboxs[1] }},
		{"project", map[string]any{"project": string(fx.project)}, func(c store.Command) bool { return c.Project == fx.project }},
		{"state", map[string]any{"state": "starting"}, func(c store.Command) bool { return c.State == exec.CommandStarting }},
		{"origin", map[string]any{"origin": "o2"}, func(c store.Command) bool { return c.Origin == "o2" }},
		{"main clone", map[string]any{"main_clone": "/a"}, func(c store.Command) bool { return c.MainClone == "/a" }},
		{"from inclusive", map[string]any{"from": from.Format(time.RFC3339)}, func(c store.Command) bool { return !c.CreatedAt.Before(from) }},
		{"to exclusive", map[string]any{"to": to.Format(time.RFC3339)}, func(c store.Command) bool { return c.CreatedAt.Before(to) }},
		{"combined", map[string]any{"project": string(fx.project), "origin": "o1", "main_clone": "/b"}, func(c store.Command) bool {
			return c.Project == fx.project && c.Origin == "o1" && c.MainClone == "/b"
		}},
	}
	for _, c := range cases {
		want := fx.newest(c.keep)
		p := fx.list(t, fx.first, c.filter, "", 100)
		if got := summaryIDs(p); !slices.Equal(got, want) || p.Total != len(want) || len(want) == 0 {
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
		"bad state":    {Filter: map[string]any{"state": "gone"}, Limit: 1},
		"empty string": {Filter: map[string]any{"origin": ""}, Limit: 1},
		"bad time":     {Filter: map[string]any{"from": "yesterday"}, Limit: 1},
		"cursor text":  {Cursor: "%%%", Limit: 1},
		"cursor parts": {Cursor: "YQ", Limit: 1},
	} {
		if _, err := NewCommandKind(fx.db).List(fx.first, nil, req); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("%s: error %v, want ErrInvalidFilter", name, err)
		}
	}

	kind := NewCommandKind(fx.db)
	c := fx.commands[0]
	rec, err := kind.Get(fx.first, nil, string(c.ID))
	if err != nil {
		t.Fatal(err)
	}
	want := querykind.Record{
		"id":                 string(c.ID),
		"sandbox":            string(fx.sandboxs[0]),
		"project":            string(fx.project),
		"key":                "c1",
		"origin":             "o1",
		"argv":               []string{"make", "test"},
		"dir":                "/work",
		"env":                map[string]string{"MODE": "test"},
		"credentials":        []string{"deploy", "api"},
		"keep_stdin":         true,
		"timeout":            "1m0s",
		"main_clone":         "/a",
		"state":              "running",
		"created_at":         "2027-01-01T10:00:00Z",
		"started_at":         "2027-01-01T11:00:00Z",
		"finished_at":        "",
		"reason":             "",
		"confirmed_started":  true,
		"last_output_at":     "2027-01-01T12:00:00Z",
		"backend_sandbox_id": "backend-sandbox",
		"backend_command_id": "backend-command",
	}
	if !reflect.DeepEqual(rec, want) {
		t.Errorf("record = %v\nwant %v", rec, want)
	}
	done, err := kind.Get(fx.first, nil, string(fx.commands[1].ID))
	if err != nil {
		t.Fatal(err)
	}
	if done["reason"] != "exited" || done["exit_code"] != 3 || done["finished_at"] != "2027-01-01T11:00:00Z" {
		t.Errorf("finished record reason %v exit_code %v finished_at %v", done["reason"], done["exit_code"], done["finished_at"])
	}
	if _, ok := rec["exit_code"]; ok {
		t.Errorf("a command that has not exited has an exit code: %v", rec["exit_code"])
	}
	for _, id := range []string{"", "nothing", string(c.ID) + "x"} {
		if _, err := kind.Get(fx.first, nil, id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get(%q): error %v, want ErrNotFound", id, err)
		}
	}
	if _, err := kind.Get(fx.second, nil, string(c.ID)); !errors.Is(err, querykind.ErrNotFound) {
		t.Errorf("Get of the first tenant's command in the second: error %v, want ErrNotFound", err)
	}
	if p := fx.list(t, fx.second, nil, "", 100); p.Total != 1 || len(p.Items) != 1 {
		t.Errorf("second tenant sees %d items, total %d; want 1", len(p.Items), p.Total)
	}
}

func TestCommandKindCursorCarriesNoSeq(t *testing.T) {
	fx := openCommandFixture(t)
	p := fx.list(t, fx.first, nil, "", 1)
	if p.Next == "" {
		t.Fatal("no next cursor")
	}
	at, id, err := decodeCursor(commandKindName, p.Next)
	if err != nil {
		t.Fatal(err)
	}
	last := fx.commands[3]
	if id != string(last.ID) || !at.Equal(last.CreatedAt) {
		t.Errorf("cursor position (%v, %q), want (%v, %q)", at, id, last.CreatedAt, last.ID)
	}
	// The cursor is the time and the id and nothing else: rewriting a
	// record's sequence number cannot change where the next page starts.
	if err = fx.db.WithContext(fx.first).Exec("UPDATE exec_commands SET seq = seq + 100").Error; err != nil {
		t.Fatal(err)
	}
	next := fx.list(t, fx.first, nil, p.Next, 100)
	want := fx.newest(func(c store.Command) bool { return c.ID != last.ID })
	if got := summaryIDs(next); !slices.Equal(got, want) {
		t.Errorf("after rewriting seq: page = %v, want %v", got, want)
	}
	if _, err = NewCommandKind(fx.db).List(fx.first, nil, querykind.ListRequest{Cursor: encodeFetchCursor(store.FetchPosition{At: epoch, Command: last.ID, Seq: 1}), Limit: 1}); !errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("a cursor with a sequence number: error %v, want ErrInvalidFilter", err)
	}
}

func TestKindsRefuseEachOthersCursor(t *testing.T) {
	fx := openCommandFixture(t)
	sandboxs, commands := NewSandboxKind(fx.db), NewCommandKind(fx.db)
	list := func(kind querykind.Kind, cursor string) (querykind.Page, error) {
		return kind.List(fx.first, nil, querykind.ListRequest{Cursor: cursor, Limit: 1})
	}
	fromSandbox, err := list(sandboxs, "")
	if err != nil || fromSandbox.Next == "" {
		t.Fatalf("sandbox page: next %q, error %v", fromSandbox.Next, err)
	}
	fromCommand, err := list(commands, "")
	if err != nil || fromCommand.Next == "" {
		t.Fatalf("command page: next %q, error %v", fromCommand.Next, err)
	}
	fetch := encodeFetchCursor(store.FetchPosition{At: epoch, Command: fx.commands[0].ID, Seq: 1})
	for _, c := range []struct {
		name   string
		kind   querykind.Kind
		cursor string
	}{
		{"sandbox cursor given to command", commands, fromSandbox.Next},
		{"command cursor given to sandbox", sandboxs, fromCommand.Next},
		{"fetch cursor given to sandbox", sandboxs, fetch},
		{"fetch cursor given to command", commands, fetch},
	} {
		if _, err := list(c.kind, c.cursor); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("%s: error %v, want ErrInvalidFilter", c.name, err)
		}
	}
	for name, c := range map[string]struct {
		kind querykind.Kind
		next string
	}{"sandbox": {sandboxs, fromSandbox.Next}, "command": {commands, fromCommand.Next}} {
		if _, err := list(c.kind, c.next); err != nil {
			t.Errorf("%s cursor given to its own kind: %v", name, err)
		}
	}
}
