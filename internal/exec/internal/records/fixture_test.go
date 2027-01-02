package records

import (
	"context"
	"errors"
	"net/url"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/command"
	"github.com/wangzw/deepflow/internal/exec/internal/cred"
	"github.com/wangzw/deepflow/internal/exec/internal/lifecycle"
	"github.com/wangzw/deepflow/internal/exec/migrations"
)

var t0 = time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)

// fixture is the four adapters on one fresh database with exec's tables and
// speed's tenant catalog, and contexts of two tenants.
type fixture struct {
	first, second context.Context
	commands      *Commands
	sandboxes     *Sandboxes
	delivery      *Delivery
	startup       *Startup
}

// newFixture opens the database; its log records, among them those of the
// statements SQLite refuses on purpose, go to t's log.
func newFixture(t *testing.T) fixture {
	t.Helper()
	tables := core.Module{Name: "exec-tables", Resources: []any{db.Migrations{FS: migrations.FS}}}
	h := dbtest.OpenWith(t, sqlitetest.Options{
		Query:            url.Values{"_pragma": {"foreign_keys(1)"}},
		DeclarationsOnly: true,
		Log:              t,
	}, catalog.Module(), tables).DB()
	return fixture{
		first:     tenanttest.Enter(t, t.Context(), "tenant-one"),
		second:    tenanttest.Enter(t, t.Context(), "tenant-two"),
		commands:  NewCommands(h),
		sandboxes: NewSandboxes(h),
		delivery:  NewDelivery(h),
		startup:   NewStartup(h),
	}
}

func newSandboxRecord(project ids.ProjectID, kind exec.SandboxKind) lifecycle.SandboxRecord {
	return lifecycle.SandboxRecord{
		ID:      ids.New[ids.SandboxID](),
		Key:     ids.IdempotencyKey("sandbox-" + ids.New[ids.SandboxID]()),
		Project: project,
		Kind:    kind,
		Labels:  map[string]string{"purpose": "test"},
		Declaration: exec.Declaration{
			Image:  "image:1",
			Mounts: []exec.Mount{{HostPath: "/srv/project", ReadOnly: true}},
			Env:    map[string]string{"LANG": "C"},
		},
		CreatedAt: t0,
	}
}

// createSandbox records s as creating through the sandbox adapter.
func (f fixture) createSandbox(t *testing.T, ctx context.Context, s lifecycle.SandboxRecord) lifecycle.SandboxRecord {
	t.Helper()
	var got lifecycle.SandboxRecord
	err := f.sandboxes.Update(ctx, func(_ context.Context, tx lifecycle.RecordTx) error {
		var err error
		got, _, err = tx.CreateSandbox(s)
		return err
	})
	if err != nil {
		t.Fatalf("create sandbox: %v", err)
	}
	return got
}

// runningSandbox records a running dedicated sandbox of a new project with
// the given backend id through the sandbox adapter.
func (f fixture) runningSandbox(t *testing.T, ctx context.Context, backend string) lifecycle.SandboxRecord {
	t.Helper()
	s := f.createSandbox(t, ctx, newSandboxRecord(ids.New[ids.ProjectID](), exec.KindDedicated))
	err := f.sandboxes.Update(ctx, func(_ context.Context, tx lifecycle.RecordTx) error {
		if err := tx.SetBackend(s.ID, backend, t0); err != nil {
			return err
		}
		return tx.TransitionSandbox(s.ID, []lifecycle.RecordState{lifecycle.StateCreating}, lifecycle.StateRunning, t0)
	})
	if err != nil {
		t.Fatalf("start sandbox: %v", err)
	}
	return f.viewSandbox(t, ctx, s.ID)
}

func (f fixture) viewSandbox(t *testing.T, ctx context.Context, id ids.SandboxID) lifecycle.SandboxRecord {
	t.Helper()
	var got lifecycle.SandboxRecord
	err := f.sandboxes.View(ctx, func(_ context.Context, tx lifecycle.RecordTx) error {
		var err error
		got, err = tx.GetSandbox(id)
		return err
	})
	if err != nil {
		t.Fatalf("read sandbox %s: %v", id, err)
	}
	return got
}

// viewErr reads the sandbox in one View and returns the error.
func (f fixture) viewErr(ctx context.Context, id ids.SandboxID) error {
	return f.sandboxes.View(ctx, func(_ context.Context, tx lifecycle.RecordTx) error {
		_, err := tx.GetSandbox(id)
		return err
	})
}

func newCommandRecord(id ids.CommandID, sandbox ids.SandboxID, state exec.CommandState) command.Record {
	return command.Record{
		ID:               id,
		Key:              ids.IdempotencyKey("command-" + id),
		Sandbox:          sandbox,
		Origin:           "origin-1",
		Argv:             []string{"git", "status"},
		Dir:              "/srv/project",
		Env:              map[string]string{"GIT_PAGER": "cat"},
		Credentials:      []string{"NAMED_TOKEN"},
		KeepStdin:        true,
		Timeout:          time.Minute,
		MainClone:        "/srv/project",
		State:            state,
		CreatedAt:        t0,
		BackendSandboxID: "backend-sandbox",
	}
}

// insert records a new command in the sandbox through the command adapter.
func (f fixture) insert(t *testing.T, ctx context.Context, sandbox ids.SandboxID, state exec.CommandState) command.Record {
	t.Helper()
	return f.insertID(t, ctx, ids.New[ids.CommandID](), sandbox, state)
}

func (f fixture) insertID(t *testing.T, ctx context.Context, id ids.CommandID, sandbox ids.SandboxID, state exec.CommandState) command.Record {
	t.Helper()
	got, created, err := f.commands.InsertCommand(ctx, newCommandRecord(id, sandbox, state))
	if err != nil || !created {
		t.Fatalf("insert command: created %v, error %v", created, err)
	}
	return got
}

// move changes a command's state through the command adapter.
func (f fixture) move(t *testing.T, ctx context.Context, id ids.CommandID, from, to exec.CommandState, u command.Update) command.Record {
	t.Helper()
	u.State = &to
	if to == exec.CommandFinished && u.Reason == nil {
		reason := exec.EndExited
		u.Reason = &reason
	}
	got, err := f.commands.UpdateCommand(ctx, id, []exec.CommandState{from}, u)
	if err != nil {
		t.Fatalf("move command %s to %s: %v", id, to, err)
	}
	return got
}

func (f fixture) command(t *testing.T, ctx context.Context, id ids.CommandID) command.Record {
	t.Helper()
	got, err := f.commands.Command(ctx, id)
	if err != nil {
		t.Fatalf("read command %s: %v", id, err)
	}
	return got
}

func wantIs(t *testing.T, what string, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Errorf("%s: error %v, want %v", what, err, want)
	}
}

func ptr[T any](v T) *T { return &v }

// TestRecordsTenantIsolation checks that each adapter reads and writes only
// the tenant in ctx and refuses a context without one.
func TestRecordsTenantIsolation(t *testing.T) {
	f := newFixture(t)
	sb := f.runningSandbox(t, f.first, "backend-1")
	queued := f.insert(t, f.first, sb.ID, exec.CommandQueued)
	if err := f.delivery.SetPlan(f.first, sb.ID, []byte(`{}`)); err != nil {
		t.Fatalf("SetPlan: %v", err)
	}
	own := f.runningSandbox(t, f.second, "backend-2")
	ownQueued := f.insert(t, f.second, own.ID, exec.CommandQueued)

	t.Run("other tenant", func(t *testing.T) {
		ctx := f.second
		_, err := f.commands.Sandbox(ctx, sb.ID)
		wantIs(t, "Commands.Sandbox", err, exec.ErrNoSuchSandbox)
		_, err = f.commands.Command(ctx, queued.ID)
		wantIs(t, "Commands.Command", err, exec.ErrNoSuchCommand)
		_, err = f.delivery.Plan(ctx, sb.ID)
		wantIs(t, "Delivery.Plan", err, exec.ErrNoSuchSandbox)
		wantIs(t, "Sandboxes.View", f.viewErr(ctx, sb.ID), exec.ErrNoSuchSandbox)
		wantIs(t, "Startup.EndQueued", f.startup.EndQueued(ctx, queued.ID, t0), exec.ErrNoSuchCommand)
		got, err := f.startup.Unfinished(ctx)
		if err != nil || len(got) != 1 || got[0].ID != ownQueued.ID {
			t.Errorf("Startup.Unfinished = %+v, %v; want only %s", got, err, ownQueued.ID)
		}
		if r := f.command(t, f.first, queued.ID); r.State != exec.CommandQueued {
			t.Errorf("first tenant's record = %+v, want still queued", r)
		}
	})

	t.Run("no tenant", func(t *testing.T) {
		ctx := t.Context()
		_, err := f.commands.Command(ctx, queued.ID)
		wantIs(t, "Commands.Command", err, tenant.ErrNoTenantInContext)
		wantIs(t, "Commands.TouchOutput", f.commands.TouchOutput(ctx, queued.ID, t0), tenant.ErrNoTenantInContext)
		wantIs(t, "Sandboxes.View", f.viewErr(ctx, sb.ID), tenant.ErrNoTenantInContext)
		err = f.sandboxes.Update(ctx, func(_ context.Context, tx lifecycle.RecordTx) error {
			_, _, createErr := tx.CreateSandbox(newSandboxRecord("", exec.KindSession))
			return createErr
		})
		wantIs(t, "Sandboxes.Update", err, tenant.ErrNoTenantInContext)
		_, err = f.delivery.Plan(ctx, sb.ID)
		wantIs(t, "Delivery.Plan", err, tenant.ErrNoTenantInContext)
		err = f.delivery.InsertFetch(ctx, cred.Fetch{Command: queued.ID, At: t0, Names: []string{"NAMED_TOKEN"}, OK: true})
		wantIs(t, "Delivery.InsertFetch", err, tenant.ErrNoTenantInContext)
		_, err = f.startup.Unfinished(ctx)
		wantIs(t, "Startup.Unfinished", err, tenant.ErrNoTenantInContext)
		wantIs(t, "Startup.EndQueued", f.startup.EndQueued(ctx, queued.ID, t0), tenant.ErrNoTenantInContext)
	})
}
