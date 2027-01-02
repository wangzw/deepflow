package assembly_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/audit/journal"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/credential/delivery"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/assembly"
	"github.com/wangzw/deepflow/internal/exec/internal/command"
	"github.com/wangzw/deepflow/internal/exec/internal/credfake"
	"github.com/wangzw/deepflow/internal/exec/internal/deliveryfake"
	"github.com/wangzw/deepflow/internal/exec/internal/lifecycle"
	"github.com/wangzw/deepflow/internal/exec/internal/records"
	"github.com/wangzw/deepflow/internal/exec/internal/sandboxfake"
	"github.com/wangzw/deepflow/internal/exec/migrations"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
)

const (
	tenantOne  tenant.ID = "tenant-one"
	tenantGone tenant.ID = "tenant-gone"
	runToken             = "DEEPFLOW_RUN_TOKEN_0a1b"
	leakyText            = "gh auth token: open /home/alice/.config/gh/hosts.yml: permission denied"
)

var (
	t0 = time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)

	// forges has two platforms sharing one CLI and its variable.
	forges = []external.Forge{
		{URL: "https://github.com", CLI: external.ForgeCLI{Name: "gh", TokenEnv: "GH_TOKEN"}},
		{URL: "https://github.example.com", CLI: external.ForgeCLI{Name: "gh", TokenEnv: "GH_TOKEN"}},
		{URL: "https://gitlab.example.com", CLI: external.ForgeCLI{Name: "glab", TokenEnv: "GITLAB_TOKEN"}},
	}

	execTables = []string{"exec_commands", "exec_credential_fetches", "exec_sandbox_backends", "exec_sandboxes"}
)

// roster answers List and EnterRegistered and records the tenants entered;
// any other method panics on the nil Catalog.
type roster struct {
	tenant.Catalog
	t       *testing.T
	tenants []tenant.Tenant
	listErr error
	entered []tenant.ID
}

func (r *roster) List(context.Context) ([]tenant.Tenant, error) {
	return slices.Clone(r.tenants), r.listErr
}

func (r *roster) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	r.entered = append(r.entered, id)
	return tenanttest.Enter(r.t, ctx, id), nil
}

// journalStub stands for the audit journal, which nothing here reads.
type journalStub struct{ journal.Reader }

// logSink is speed's logging capability writing every record as text to one
// buffer.
type logSink struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *logSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *logSink) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func (s *logSink) Named(name string) *slog.Logger {
	return slog.New(slog.NewTextHandler(s, nil)).With(log.ModuleAttrKey, name)
}

func (*logSink) Redaction() log.Redaction { return noRules{} }

type noRules struct{}

func (noRules) AddKeys(...string)              {}
func (noRules) AddPattern(string, log.Matcher) {}

// harness is a database with exec's tables, doubles of every capability
// exec requires and the options exec is built from.
type harness struct {
	o        exec.Options
	db       db.Database
	roster   *roster
	sandbox  *sandboxfake.Fake
	creds    *credfake.Fake
	external *externaltest.Fake
	logs     *logSink
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	dir := t.TempDir()
	o := exec.Options{
		DataDir:          filepath.Join(dir, "data"),
		ProgramDir:       filepath.Join(dir, "programs"),
		ServiceDir:       filepath.Join(dir, "data", "service"),
		ClaudeConfigDir:  filepath.Join(dir, "claude"),
		MemoryDir:        filepath.Join(dir, "memory"),
		SessionRecordDir: filepath.Join(dir, "claude", "projects"),
		CredentialDir:    filepath.Join(dir, "credentials"),
		RunTokenPrefix:   "DEEPFLOW_RUN_TOKEN_",
		MountSources: []exec.MountSource{
			{Name: "projects", Root: filepath.Join(dir, "projects"), Projects: true},
			{Name: "programs", Root: filepath.Join(dir, "programs")},
		},
	}
	ext := externaltest.New()
	ext.SetForges(forges)
	modules := append([]core.Module{catalog.Module()}, assembly.Modules(o)...)
	return &harness{
		o:        o,
		db:       dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true, Log: t}, modules...),
		roster:   &roster{t: t, tenants: []tenant.Tenant{{ID: tenantGone, Status: tenant.StatusDeleted}, {ID: tenantOne, Status: tenant.StatusActive}}},
		sandbox:  sandboxfake.New(),
		creds:    credfake.New(),
		external: ext,
		logs:     &logSink{},
	}
}

// drive registers exec's descriptors and the extra modules beside modules
// that supply h's doubles, and drives them all to depth, running action there.
func (h *harness) drive(t *testing.T, depth core.Stage, action func(context.Context, *core.Registry) error, extra ...core.Module) error {
	t.Helper()
	reg := core.New()
	var names []string
	supply := func(name string, instance any, tokens ...core.Token) {
		var provides []core.Provision
		for _, token := range tokens {
			provides = append(provides, core.Provision{Token: token})
		}
		reg.Register(core.Module{Name: name, Provides: provides})
		reg.Supply(instance, name)
		names = append(names, name)
	}
	supply("test.db", h.db, (*db.Database)(nil))
	supply("test.roster", h.roster, (*tenant.Catalog)(nil))
	supply("test.sandbox", h.sandbox, (*sandbox.Sandboxes)(nil), (*sandbox.Pinger)(nil))
	supply("test.credentials", h.creds.Credentials(), (*credential.Credentials)(nil))
	supply("test.uses", h.creds.Uses(), (*credential.Uses)(nil))
	supply("test.delivery", deliveryfake.New(h.creds.Credentials(), h.creds.Uses()).Deliveries(), (*delivery.Deliveries)(nil))
	supply("test.journal", journalStub{}, (*journal.Reader)(nil))
	supply("test.external", h.external, (*external.Projects)(nil), (*external.Materials)(nil))
	supply("test.log", h.logs, (*log.Logger)(nil))
	for _, m := range slices.Concat(assembly.Modules(h.o), extra) {
		reg.Register(m)
		names = append(names, m.Name)
	}
	return reg.Drive(t.Context(), core.Drive{Depth: depth, Participants: names, Action: action})
}

func enter(t *testing.T, id tenant.ID) context.Context {
	t.Helper()
	return tenanttest.Enter(t, t.Context(), id)
}

// runningSandbox records a running dedicated sandbox whose backend id is
// backend.
func (h *harness) runningSandbox(t *testing.T, backend string) ids.SandboxID {
	t.Helper()
	sb := lifecycle.SandboxRecord{
		ID:          ids.New[ids.SandboxID](),
		Key:         ids.IdempotencyKey("sandbox-" + ids.New[ids.SandboxID]()),
		Project:     ids.New[ids.ProjectID](),
		Kind:        exec.KindDedicated,
		Labels:      map[string]string{"purpose": "test"},
		Declaration: exec.Declaration{Image: "image:1"},
		CreatedAt:   t0,
	}
	err := records.NewSandboxes(h.db.DB()).Update(enter(t, tenantOne), func(_ context.Context, tx lifecycle.RecordTx) error {
		if _, _, err := tx.CreateSandbox(sb); err != nil {
			return err
		}
		if err := tx.SetBackend(sb.ID, backend, t0); err != nil {
			return err
		}
		return tx.TransitionSandbox(sb.ID, []lifecycle.RecordState{lifecycle.StateCreating}, lifecycle.StateRunning, t0)
	})
	if err != nil {
		t.Fatalf("record a running sandbox: %v", err)
	}
	return sb.ID
}

// insertCommand records a command of the sandbox in the given state, queued or
// starting.
func (h *harness) insertCommand(t *testing.T, sandbox ids.SandboxID, backend string, state exec.CommandState) ids.CommandID {
	t.Helper()
	id := ids.New[ids.CommandID]()
	_, _, err := records.NewCommands(h.db.DB()).InsertCommand(enter(t, tenantOne), command.Record{
		ID:               id,
		Key:              ids.IdempotencyKey("command-" + id),
		Sandbox:          sandbox,
		Origin:           "origin-1",
		Argv:             []string{"git", "fetch"},
		MainClone:        "/srv/projects/app",
		Queued:           state == exec.CommandQueued,
		State:            state,
		CreatedAt:        t0,
		BackendSandboxID: backend,
	})
	if err != nil {
		t.Fatalf("record a %s command: %v", state, err)
	}
	return id
}

// resolve checks that the capability T resolves to one instance.
func resolve[T any](reg *core.Registry) error {
	if _, err := core.Resolve[T](reg); err != nil {
		return err
	}
	return nil
}

func kindNames(kinds []querykind.Kind) []string {
	var names []string
	for _, k := range kinds {
		names = append(names, k.Descriptor().Name)
	}
	return names
}

// TestModuleWiresAndReconcilesFirst checks the three descriptors, that New
// refuses invalid options, that a module requiring exec.Commands finds a
// command left queued already ended lost in its own Start, that every
// capability resolves, and that a failure before the check fails Start.
func TestModuleWiresAndReconcilesFirst(t *testing.T) {
	t.Run("descriptors", func(t *testing.T) {
		tokens := map[string][]core.Token{
			exec.ModuleName:        {(*exec.Commands)(nil), (*exec.Files)(nil), (*exec.Credentials)(nil), (*querykind.Source)(nil)},
			"exec.sandboxes":       {(*exec.Sandboxes)(nil)},
			"exec.credential-uses": {(*exec.CredentialUses)(nil)},
		}
		ms := assembly.Modules(newHarness(t).o)
		if got := []string{ms[0].Name, ms[1].Name, ms[2].Name}; len(ms) != 3 || !slices.Equal(got, []string{exec.ModuleName, "exec.sandboxes", "exec.credential-uses"}) {
			t.Fatalf("descriptors %v", got)
		}
		for _, m := range ms {
			var provided []core.Token
			for _, p := range m.Provides {
				if p.Exclusive {
					t.Errorf("%s provides %T exclusively", m.Name, p.Token)
				}
				provided = append(provided, p.Token)
			}
			for _, want := range tokens[m.Name] {
				if !slices.Contains(provided, want) {
					t.Errorf("%s does not provide %T", m.Name, want)
				}
			}
		}
		if len(ms[0].Resources) != 1 || !reflect.DeepEqual(ms[0].Resources[0], db.Migrations{FS: migrations.FS}) {
			t.Errorf("exec's resources %#v, want its migrations alone", ms[0].Resources)
		}
		if len(ms[1].Resources)+len(ms[2].Resources) != 0 {
			t.Errorf("the other descriptors declare resources")
		}
	})

	t.Run("invalid options", func(t *testing.T) {
		var o exec.Options
		instance, err := assembly.Modules(o)[0].New(t.Context(), core.New())
		if want := o.Validate(); err == nil || err.Error() != want.Error() {
			t.Errorf("New = %v, %v; want the validation error %v", instance, err, want)
		}
	})

	t.Run("reconciles before dependents start", func(t *testing.T) {
		h := newHarness(t)
		queued := h.insertCommand(t, h.runningSandbox(t, "backend-1"), "backend-1", exec.CommandQueued)
		var seen exec.CommandInfo
		var seenErr error
		probe := core.Module{
			Name:     "test.probe",
			Requires: []core.Requirement{{Token: (*exec.Commands)(nil)}},
			Start: func(_ context.Context, reg *core.Registry, _ any) error {
				commands, err := core.Resolve[exec.Commands](reg)
				if err != nil {
					return err
				}
				seen, seenErr = commands.Get(enter(t, tenantOne), queued)
				return nil
			},
		}
		err := h.drive(t, core.StageStart, func(_ context.Context, reg *core.Registry) error {
			if n := len(core.ResolveAll[querykind.Source](reg)); n != 1 {
				return fmt.Errorf("%d query kind sources, want 1", n)
			}
			return errors.Join(resolve[exec.Commands](reg), resolve[exec.Files](reg), resolve[exec.Credentials](reg),
				resolve[exec.Sandboxes](reg), resolve[exec.CredentialUses](reg))
		}, probe)
		if err != nil {
			t.Fatalf("drive: %v", err)
		}
		if seenErr != nil || seen.State != exec.CommandFinished || seen.Reason != exec.EndLost || seen.ConfirmedStarted {
			t.Errorf("the probe saw %s %s (confirmed %v), %v; want finished lost, never started", seen.State, seen.Reason, seen.ConfirmedStarted, seenErr)
		}
		if logs := h.logs.String(); !strings.Contains(logs, "lost=1") {
			t.Errorf("no startup record with one lost command in the log:\n%s", logs)
		}
		var tables []string
		if err := h.db.DB().Raw(`SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'exec\_%' ESCAPE '\' ORDER BY name`).Scan(&tables).Error; err != nil {
			t.Fatalf("list tables: %v", err)
		}
		if !slices.Equal(tables, execTables) {
			t.Errorf("tables %v, want %v", tables, execTables)
		}
	})

	t.Run("start failures", startFailures)
}

// startFailures checks that Start fails, and no dependent module
// starts, when the roster cannot be listed, the platforms cannot be read or a
// platform's CLI cannot be linked, and that external's text stays out.
func startFailures(t *testing.T) {
	cases := []struct {
		name, want string
		spoil      func(h *harness)
	}{
		{"roster", "roster unavailable", func(h *harness) { h.roster.listErr = errors.New("roster unavailable") }},
		{"platforms", "read the platforms", func(h *harness) { h.external.FailAlways(externaltest.MethodForges, errors.New(leakyText)) }},
		{"CLI name", "is a bundled program", func(h *harness) {
			h.external.SetForges([]external.Forge{{URL: "https://github.com", CLI: external.ForgeCLI{Name: "git", TokenEnv: "GH_TOKEN"}}})
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			c.spoil(h)
			started := false
			probe := core.Module{
				Name:     "test.probe",
				Requires: []core.Requirement{{Token: (*exec.Commands)(nil)}},
				Start: func(context.Context, *core.Registry, any) error {
					started = true
					return nil
				},
			}
			err := h.drive(t, core.StageStart, nil, probe)
			if err == nil || !strings.Contains(err.Error(), c.want) || started {
				t.Fatalf("drive: %v, dependent started %v; want Start failing with %q before it", err, started, c.want)
			}
			if strings.Contains(err.Error(), "/home/alice") {
				t.Errorf("error %q carries external's text", err)
			}
		})
	}
}

// TestModuleDeclaresVariables checks that after Start the names exec sets
// count as exec's, each platform's token variable as external's, that the
// platforms are read in a tenant that is not deleted although two share a
// CLI, and that a run-token name is found in the credential module without a
// credential directory.
func TestModuleDeclaresVariables(t *testing.T) {
	h := newHarness(t)
	_, err := h.creds.Credentials().Create(enter(t, tenantOne), credential.Spec{
		Name: "named:" + runToken, Kind: "static", Fields: map[string][]byte{"value": []byte("v")},
	})
	if err != nil {
		t.Fatalf("register the run token: %v", err)
	}
	err = h.drive(t, core.StageStart, func(_ context.Context, reg *core.Registry) error {
		creds, resolveErr := core.Resolve[exec.Credentials](reg)
		if resolveErr != nil {
			return resolveErr
		}
		ctx := enter(t, tenantOne)
		reserved := map[string]string{
			"PATH": exec.ModuleName, "SSL_CERT_FILE": exec.ModuleName, "GIT_SSL_CAINFO": exec.ModuleName,
			"SSH_AUTH_SOCK": exec.ModuleName, "GIT_SSH_COMMAND": exec.ModuleName, "GIT_CONFIG_COUNT": exec.ModuleName,
			"GH_TOKEN": external.ModuleName, "GITLAB_TOKEN": external.ModuleName,
		}
		for name, module := range reserved {
			var bad *exec.BadNameError
			if got := creds.CheckName(ctx, name); !errors.As(got, &bad) || bad.Reason != exec.NameReserved || bad.Module != module {
				t.Errorf("CheckName(%s) = %v, want reserved by %s", name, got, module)
			}
		}
		if got := creds.CheckName(ctx, "BUILD_TOKEN"); got != nil {
			t.Errorf("CheckName(BUILD_TOKEN) = %v, want nil", got)
		}
		missing, checkErr := creds.Check(ctx, []string{runToken})
		if checkErr != nil || len(missing) != 0 {
			t.Errorf("Check(%s) = %v, %v; want found without a credential directory", runToken, missing, checkErr)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("drive: %v", err)
	}
	if want := []tenant.ID{tenantOne}; !slices.Equal(h.roster.entered, want) {
		t.Errorf("entered %v, want %v", h.roster.entered, want)
	}
}

// TestModuleStopClosesCommands checks that Stop ends exec's command service
// and leaves a command it took over at Start running in the sandbox module.
func TestModuleStopClosesCommands(t *testing.T) {
	h := newHarness(t)
	ctx := enter(t, tenantOne)
	sb, err := h.sandbox.Create(ctx, sandbox.Declaration{Image: "image:1"})
	if err != nil {
		t.Fatalf("create a backend sandbox: %v", err)
	}
	backend, err := h.sandbox.Run(ctx, sb.ID, sandbox.CommandSpec{Argv: []string{"sleep", "infinity"}, NoTimeout: true})
	if err != nil {
		t.Fatalf("run a backend command: %v", err)
	}
	id := h.insertCommand(t, h.runningSandbox(t, sb.ID), sb.ID, exec.CommandStarting)
	running := exec.CommandRunning
	if _, err = records.NewCommands(h.db.DB()).UpdateCommand(ctx, id, []exec.CommandState{exec.CommandStarting},
		command.Update{State: &running, StartedAt: &t0, BackendCommandID: &backend.ID}); err != nil {
		t.Fatalf("record the command running: %v", err)
	}

	var commands exec.Commands
	err = h.drive(t, core.StageStart, func(_ context.Context, reg *core.Registry) error {
		commands, err = core.Resolve[exec.Commands](reg)
		return err
	})
	if err != nil {
		t.Fatalf("drive: %v", err)
	}
	if _, err := commands.Cancel(ctx, id); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Errorf("Cancel after Stop: %v, want the service closed", err)
	}
	if n := h.sandbox.Calls(sandboxfake.MethodCancel); n != 0 {
		t.Errorf("%d cancels in the sandbox module, want none", n)
	}
	if got, err := h.sandbox.Command(ctx, backend.ID); err != nil || got.State != sandbox.CommandRunning {
		t.Errorf("backend command after Stop: %s, %v; want running", got.State, err)
	}
}

// TestModuleKinds checks that exec's instance is the source of exec's query
// kinds.
func TestModuleKinds(t *testing.T) {
	h := newHarness(t)
	err := h.drive(t, core.StageNew, func(_ context.Context, reg *core.Registry) error {
		sources := core.ResolveAll[querykind.Source](reg)
		if len(sources) != 1 {
			return fmt.Errorf("%d query kind sources, want 1", len(sources))
		}
		if got, want := kindNames(sources[0].Kinds()), []string{"exec.command", "exec.credential_fetch", "exec.sandbox"}; !slices.Equal(got, want) {
			return fmt.Errorf("kinds %v, want %v", got, want)
		}
		for _, k := range sources[0].Kinds() {
			if k.Descriptor().Module != exec.ModuleName {
				return fmt.Errorf("kind %s registered for module %s", k.Descriptor().Name, k.Descriptor().Module)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("drive: %v", err)
	}
}

// noHandle is a database module whose handle is missing, which fails exec's
// construction after the output store is open.
type noHandle struct{ db.Database }

func (noHandle) DB() *gorm.DB { return nil }

// openDirectories returns the directories the process holds open, as the
// target of each descriptor link.
func openDirectories(t *testing.T) []string {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Skipf("the open descriptors are not listed: %v", err)
	}
	var dirs []string
	for _, e := range entries {
		if target, err := os.Readlink(filepath.Join("/proc/self/fd", e.Name())); err == nil {
			dirs = append(dirs, target)
		}
	}
	return dirs
}

// TestModuleFailedConstructionClosesOutput checks that a construction step
// after the output store was opened releases the store's root directory.
func TestModuleFailedConstructionClosesOutput(t *testing.T) {
	h := newHarness(t)
	h.db = noHandle{}
	err := h.drive(t, core.StageNew, nil)
	if err == nil || !strings.Contains(err.Error(), "Config.DB is nil") {
		t.Fatalf("drive: %v, want construction failing on the missing database handle", err)
	}
	output, err := filepath.EvalSymlinks(filepath.Join(h.o.DataDir, "output"))
	if err != nil {
		t.Fatalf("the output directory: %v", err)
	}
	if slices.Contains(openDirectories(t), output) {
		t.Errorf("the output directory %s is still open after construction failed", output)
	}
}
