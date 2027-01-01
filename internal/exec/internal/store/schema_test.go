package store

import (
	"cmp"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

type indexSpec struct {
	Name    string
	Unique  bool
	Columns []string
	Where   string
}

type foreignSpec struct {
	Table string
	From  []string
	To    []string
}

func query(t *testing.T, handle *gorm.DB, dest any, sql string, args ...any) {
	t.Helper()
	if err := handle.Raw(sql, args...).Scan(dest).Error; err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func tableIndexes(t *testing.T, handle *gorm.DB, table string) []indexSpec {
	t.Helper()
	var list []struct {
		Name    string
		Unique  bool
		Origin  string
		Partial bool
	}
	query(t, handle, &list, `SELECT name, "unique", origin, partial FROM pragma_index_list(?)`, table)
	var out []indexSpec
	for _, l := range list {
		if l.Origin == "pk" {
			continue
		}
		spec := indexSpec{Name: l.Name, Unique: l.Unique}
		query(t, handle, &spec.Columns, "SELECT name FROM pragma_index_info(?) ORDER BY seqno", l.Name)
		if l.Partial {
			var sql string
			query(t, handle, &sql, "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?", l.Name)
			_, spec.Where, _ = strings.Cut(strings.Join(strings.Fields(sql), " "), " WHERE ")
		}
		out = append(out, spec)
	}
	slices.SortFunc(out, func(a, b indexSpec) int { return cmp.Compare(a.Name, b.Name) })
	return out
}

func tableForeignKeys(t *testing.T, handle *gorm.DB, table string) []foreignSpec {
	t.Helper()
	var list []struct {
		ID    int
		Table string
		From  string
		To    string
	}
	query(t, handle, &list, `SELECT id, "table", "from", "to" FROM pragma_foreign_key_list(?) ORDER BY id, seq`, table)
	var out []foreignSpec
	for i, l := range list {
		if i == 0 || l.ID != list[i-1].ID {
			out = append(out, foreignSpec{Table: l.Table})
		}
		last := &out[len(out)-1]
		last.From, last.To = append(last.From, l.From), append(last.To, l.To)
	}
	return out
}

// TestMigrationSchema checks that the migration applies on a fresh database and
// gives each table its columns, its primary key led by tenant_id, its unique,
// partial unique and plain indexes and its foreign keys, and that each row
// model maps onto exactly its table's columns and primary key.
func TestMigrationSchema(t *testing.T) {
	handle := openDB(t)

	var foreignKeys bool
	query(t, handle, &foreignKeys, "PRAGMA foreign_keys")
	if !foreignKeys {
		t.Fatal("foreign keys are off")
	}

	toSandboxes := []foreignSpec{{Table: "exec_sandboxes", From: []string{"tenant_id", "sandbox_id"}, To: []string{"tenant_id", "id"}}}
	cases := []struct {
		model   any
		table   string
		columns []string
		primary []string
		indexes []indexSpec
		foreign []foreignSpec
	}{
		{&sandboxRow{}, "exec_sandboxes", []string{
			"tenant_id", "id", "idempotency_key", "project_id", "kind", "labels", "declaration", "state",
			"created_at", "running_since", "suspended_at", "destroyed_at", "backend_id", "plan", "signer_command_id",
		}, []string{"tenant_id", "id"}, []indexSpec{
			{Name: "exec_sandboxes_dedicated", Unique: true, Columns: []string{"tenant_id", "project_id"}, Where: "kind = 'dedicated' AND state <> 'destroyed'"},
			{Name: "exec_sandboxes_idempotency_key", Unique: true, Columns: []string{"tenant_id", "idempotency_key"}},
		}, nil},
		{&backendRow{}, "exec_sandbox_backends", []string{
			"tenant_id", "sandbox_id", "seq", "backend_id", "created_at", "retired_at",
		}, []string{"tenant_id", "sandbox_id", "seq"}, []indexSpec{
			{Name: "exec_sandbox_backends_backend_id", Columns: []string{"tenant_id", "backend_id"}},
		}, toSandboxes},
		{&commandRow{}, "exec_commands", []string{
			"tenant_id", "id", "seq", "idempotency_key", "sandbox_id", "project_id", "origin_id", "argv", "dir", "env",
			"credential_names", "keep_stdin", "timeout", "main_clone", "queued", "state", "created_at", "started_at",
			"finished_at", "reason", "exit_code", "confirmed_started", "last_output_at", "backend_sandbox_id",
			"backend_command_id",
		}, []string{"tenant_id", "id"}, []indexSpec{
			{Name: "exec_commands_idempotency_key", Unique: true, Columns: []string{"tenant_id", "idempotency_key"}},
			{Name: "exec_commands_sandbox_seq", Columns: []string{"tenant_id", "sandbox_id", "seq"}},
			{Name: "exec_commands_seq", Unique: true, Columns: []string{"tenant_id", "seq"}},
			{Name: "exec_commands_unfinished", Columns: []string{"tenant_id", "sandbox_id", "seq"}, Where: "state <> 'finished'"},
		}, toSandboxes},
		{&fetchRow{}, "exec_credential_fetches", []string{
			"tenant_id", "command_id", "seq", "project_id", "origin_id", "at", "names", "ok", "missing",
		}, []string{"tenant_id", "command_id", "seq"}, nil, nil},
	}

	var tables []string
	query(t, handle, &tables, "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'exec%' ORDER BY name")
	var want []string
	for _, c := range cases {
		want = append(want, c.table)
	}
	slices.Sort(want)
	if !slices.Equal(tables, want) {
		t.Fatalf("exec tables = %q, want %q", tables, want)
	}

	for _, c := range cases {
		t.Run(c.table, func(t *testing.T) {
			var columns []struct {
				Name string
				Pk   int
			}
			query(t, handle, &columns, "SELECT name, pk FROM pragma_table_info(?)", c.table)
			var names []string
			primary := make([]string, len(c.primary))
			for _, col := range columns {
				names = append(names, col.Name)
				if col.Pk > 0 && col.Pk <= len(primary) {
					primary[col.Pk-1] = col.Name
				} else if col.Pk > 0 {
					t.Errorf("primary key has more columns than %q", c.primary)
				}
			}
			if !slices.Equal(primary, c.primary) {
				t.Errorf("primary key = %q, want %q", primary, c.primary)
			}
			slices.Sort(names)
			if want := slices.Sorted(slices.Values(c.columns)); !slices.Equal(names, want) {
				t.Errorf("table columns = %q, want %q", names, want)
			}

			stmt := &gorm.Statement{DB: handle}
			if err := stmt.Parse(c.model); err != nil {
				t.Fatalf("parse model: %v", err)
			}
			if stmt.Schema.Table != c.table {
				t.Errorf("model table = %q, want %q", stmt.Schema.Table, c.table)
			}
			modelColumns := slices.Sorted(slices.Values(stmt.Schema.DBNames))
			if !slices.Equal(modelColumns, names) {
				t.Errorf("model columns = %q, table columns = %q", modelColumns, names)
			}
			if !slices.Equal(stmt.Schema.PrimaryFieldDBNames, c.primary) {
				t.Errorf("model primary key = %q, want %q", stmt.Schema.PrimaryFieldDBNames, c.primary)
			}

			if got := tableIndexes(t, handle, c.table); !slices.EqualFunc(got, c.indexes, func(a, b indexSpec) bool {
				return a.Name == b.Name && a.Unique == b.Unique && slices.Equal(a.Columns, b.Columns) && a.Where == b.Where
			}) {
				t.Errorf("indexes = %+v, want %+v", got, c.indexes)
			}
			if got := tableForeignKeys(t, handle, c.table); !slices.EqualFunc(got, c.foreign, func(a, b foreignSpec) bool {
				return a.Table == b.Table && slices.Equal(a.From, b.From) && slices.Equal(a.To, b.To)
			}) {
				t.Errorf("foreign keys = %+v, want %+v", got, c.foreign)
			}
		})
	}
}

// TestDedicatedSandboxIndex checks that the database itself keeps at most one
// undestroyed dedicated sandbox per project and tenant, on insert and on
// update, and accepts the rows the index does not cover.
func TestDedicatedSandboxIndex(t *testing.T) {
	tn := openTenants(t)
	first, second := tn.db.WithContext(tn.first), tn.db.WithContext(tn.second)
	project, other := ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
	n := 0
	row := func(project ids.ProjectID, kind exec.SandboxKind, state SandboxState) sandboxRow {
		n++
		return newSandboxRow(Sandbox{
			ID: ids.New[ids.SandboxID](), Key: ids.IdempotencyKey(fmt.Sprintf("key-%d", n)),
			Project: project, Kind: kind, State: state, CreatedAt: sandboxEpoch,
		})
	}

	live := row(project, exec.KindDedicated, SandboxRunning)
	insertRow(t, first, live)
	for _, state := range []SandboxState{SandboxCreating, SandboxRunning, SandboxSuspending, SandboxSuspended} {
		if err := first.Create(ptr(row(project, exec.KindDedicated, state))).Error; !errors.Is(err, gorm.ErrDuplicatedKey) {
			t.Errorf("second dedicated sandbox, %s: error %v, want gorm.ErrDuplicatedKey", state, err)
		}
	}

	destroyed := row(project, exec.KindDedicated, SandboxDestroyed)
	for _, c := range []struct {
		name   string
		handle *gorm.DB
		row    sandboxRow
	}{
		{"a destroyed dedicated sandbox of the project", first, destroyed},
		{"a session sandbox of the project", first, row(project, exec.KindSession, SandboxRunning)},
		{"a dedicated sandbox of another project", first, row(other, exec.KindDedicated, SandboxRunning)},
		{"a dedicated sandbox of the project in another tenant", second, row(project, exec.KindDedicated, SandboxRunning)},
	} {
		if err := c.handle.Create(&c.row).Error; err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
	}

	err := first.Model(&sandboxRow{}).Where("id = ?", destroyed.ID).Update("state", SandboxRunning).Error
	if !errors.Is(err, gorm.ErrDuplicatedKey) {
		t.Errorf("reviving a destroyed dedicated sandbox beside a live one: error %v, want gorm.ErrDuplicatedKey", err)
	}
	if err := first.Model(&sandboxRow{}).Where("id = ?", live.ID).Update("state", SandboxDestroyed).Error; err != nil {
		t.Fatalf("destroy the live dedicated sandbox: %v", err)
	}
	insertRow(t, first, row(project, exec.KindDedicated, SandboxCreating))
}

// TestSandboxForeignKeys checks that the database refuses a command or a
// backend id whose sandbox does not exist in the row's own tenant and the
// deletion of a sandbox a command names, accepts rows whose sandbox exists,
// and accepts a fetch record whose command has no record.
func TestSandboxForeignKeys(t *testing.T) {
	tn := openTenants(t)
	first, second := tn.db.WithContext(tn.first), tn.db.WithContext(tn.second)
	sandbox := newSandboxRow(Sandbox{
		ID: ids.New[ids.SandboxID](), Key: "sandbox", Kind: exec.KindSession, State: SandboxRunning, CreatedAt: sandboxEpoch,
	})
	insertRow(t, first, sandbox)
	command := func(sandbox ids.SandboxID) commandRow {
		return newCommandRow(Command{
			ID: ids.New[ids.CommandID](), Seq: 1, Key: "command", Sandbox: sandbox,
			State: exec.CommandStarting, CreatedAt: sandboxEpoch,
		})
	}
	backend := func(sandbox ids.SandboxID) backendRow {
		return newBackendRow(sandbox, Backend{Seq: 1, BackendID: "backend", CreatedAt: sandboxEpoch})
	}

	for _, c := range []struct {
		name   string
		handle *gorm.DB
		row    any
	}{
		{"a command of a sandbox that does not exist", first, ptr(command(ids.New[ids.SandboxID]()))},
		{"a command of another tenant's sandbox", second, ptr(command(sandbox.ID))},
		{"a backend id of a sandbox that does not exist", first, ptr(backend(ids.New[ids.SandboxID]()))},
		{"a backend id of another tenant's sandbox", second, ptr(backend(sandbox.ID))},
	} {
		if err := c.handle.Create(c.row).Error; !errors.Is(err, gorm.ErrForeignKeyViolated) {
			t.Errorf("%s: error %v, want gorm.ErrForeignKeyViolated", c.name, err)
		}
	}

	insertRow(t, first, command(sandbox.ID))
	insertRow(t, first, backend(sandbox.ID))
	insertRow(t, first, newFetchRow(Fetch{Command: ids.New[ids.CommandID](), Seq: 1, At: sandboxEpoch, OK: true}))
	if err := first.Delete(&sandboxRow{}, "id = ?", sandbox.ID).Error; !errors.Is(err, gorm.ErrForeignKeyViolated) {
		t.Errorf("deleting a sandbox a command names: error %v, want gorm.ErrForeignKeyViolated", err)
	}
}

// equalRecords reports whether a and b, records of one struct type, are equal,
// comparing times with Equal.
func equalRecords[T any](a, b T) bool {
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	for i := range va.NumField() {
		fa, fb := va.Field(i).Interface(), vb.Field(i).Interface()
		switch x := fa.(type) {
		case time.Time:
			if !x.Equal(fb.(time.Time)) {
				return false
			}
		case *time.Time:
			y := fb.(*time.Time)
			if (x == nil) != (y == nil) || x != nil && !x.Equal(*y) {
				return false
			}
		default:
			if !reflect.DeepEqual(fa, fb) {
				return false
			}
		}
	}
	return true
}

// checkRoundTrip reads every row of R's table in the given order and compares
// their records with want.
func checkRoundTrip[R, Rec any](t *testing.T, handle *gorm.DB, order string, want []Rec, record func(R) Rec) {
	t.Helper()
	var rows []R
	if err := handle.Order(order).Find(&rows).Error; err != nil {
		t.Fatalf("read %T: %v", rows, err)
	}
	got := convertSlice(rows, record)
	if len(got) != len(want) {
		t.Fatalf("read %d records of %T, want %d", len(got), got, len(want))
	}
	for i := range want {
		if !equalRecords(got[i], want[i]) {
			t.Errorf("%T %d:\n got %+v\nwant %+v", got[i], i, got[i], want[i])
		}
	}
}

// TestRowsRoundTrip checks that each record type comes back from its table as
// it was written: nil, empty and filled maps and lists, nil and set pointers,
// zero and non-zero values, and times at the same instant.
func TestRowsRoundTrip(t *testing.T) {
	tn := openTenants(t)
	handle := tn.db.WithContext(tn.first)
	zone := time.FixedZone("UTC+8", 8*60*60)
	at := func(minute int) *time.Time {
		v := time.Date(2027, 1, 1, 8, minute, 0, 123456789, zone)
		return &v
	}
	project := ids.New[ids.ProjectID]()
	exitCode := 0

	sandboxes := []Sandbox{
		{
			ID: ids.New[ids.SandboxID](), Key: "sandbox-nil", Kind: exec.KindSession,
			State: SandboxCreating, CreatedAt: *at(0),
		},
		{
			ID: ids.New[ids.SandboxID](), Key: "sandbox-empty", Project: project, Kind: exec.KindSession,
			Labels:      map[string]string{},
			Declaration: exec.Declaration{Image: "image", Mounts: []exec.Mount{}, Env: map[string]string{}},
			State:       SandboxSuspending, CreatedAt: *at(1), RunningSince: at(2),
		},
		{
			ID: ids.New[ids.SandboxID](), Key: "sandbox-full", Project: project, Kind: exec.KindDedicated,
			Labels: map[string]string{"role": "build", "team": "core"},
			Declaration: exec.Declaration{
				Image:  "registry.example/build:1",
				Mounts: []exec.Mount{{HostPath: "/data/src", ReadOnly: true}, {HostPath: "/data/cache"}},
				Env:    map[string]string{"GOFLAGS": "-mod=mod"},
			},
			State: SandboxDestroyed, CreatedAt: *at(3), RunningSince: at(4), SuspendedAt: at(5), DestroyedAt: at(6),
			BackendID: "backend-2", Plan: []byte(`{"names":["github"]}`), SignerCommandID: "signer-1",
		},
	}
	backends := []Backend{
		{Seq: 1, BackendID: "backend-1", CreatedAt: *at(3), RetiredAt: at(5)},
		{Seq: 2, BackendID: "backend-2", CreatedAt: *at(5)},
	}
	commands := []Command{
		{
			ID: ids.New[ids.CommandID](), Seq: 1, Key: "command-nil", Sandbox: sandboxes[2].ID,
			State: exec.CommandStarting, CreatedAt: *at(3),
		},
		{
			ID: ids.New[ids.CommandID](), Seq: 2, Key: "command-empty", Sandbox: sandboxes[2].ID, Project: project,
			Argv: []string{}, Env: map[string]string{}, Credentials: []string{},
			Queued: true, State: exec.CommandQueued, CreatedAt: *at(4),
		},
		{
			ID: ids.New[ids.CommandID](), Seq: 3, Key: "command-full", Sandbox: sandboxes[2].ID, Project: project,
			Origin: "run-1", Argv: []string{"go", "test", "./..."}, Dir: "/data/src",
			Env: map[string]string{"CGO_ENABLED": "0"}, Credentials: []string{"github", "npm"},
			KeepStdin: true, Timeout: 90 * time.Second, MainClone: "deepflow", Queued: true,
			State: exec.CommandFinished, CreatedAt: *at(4), StartedAt: at(5), FinishedAt: at(6),
			Reason: exec.EndExited, ExitCode: &exitCode, ConfirmedStarted: true, LastOutputAt: at(6),
			BackendSandboxID: "backend-1", BackendCommandID: "backend-command-1",
		},
	}
	fetched := commands[2].ID
	fetches := []Fetch{
		{Command: fetched, Seq: 1, At: *at(4), OK: true},
		{Command: fetched, Seq: 2, Project: project, At: *at(5), Names: []string{}, OK: true, Missing: []exec.MissingCredential{}},
		{
			Command: fetched, Seq: 3, Project: project, Origin: "run-1", At: *at(6), Names: []string{"github", "npm"},
			Missing: []exec.MissingCredential{{Name: "npm", Reason: exec.MissingAbsent}},
		},
	}

	for _, s := range sandboxes {
		insertRow(t, handle, newSandboxRow(s))
	}
	for _, b := range backends {
		insertRow(t, handle, newBackendRow(sandboxes[2].ID, b))
	}
	for _, c := range commands {
		insertRow(t, handle, newCommandRow(c))
	}
	for _, f := range fetches {
		insertRow(t, handle, newFetchRow(f))
	}

	checkRoundTrip(t, handle, "created_at", sandboxes, sandboxRow.record)
	checkRoundTrip(t, handle, "seq", backends, backendRow.record)
	checkRoundTrip(t, handle, "seq", commands, commandRow.record)
	checkRoundTrip(t, handle, "seq", fetches, fetchRow.record)
}
