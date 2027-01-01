package assembly

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/audit/journal"
	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/credential/delivery"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/credentialuses"
	"github.com/wangzw/deepflow/internal/exec/internal/command"
	"github.com/wangzw/deepflow/internal/exec/internal/cred"
	"github.com/wangzw/deepflow/internal/exec/internal/files"
	"github.com/wangzw/deepflow/internal/exec/internal/lifecycle"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
	"github.com/wangzw/deepflow/internal/exec/internal/records"
	"github.com/wangzw/deepflow/internal/exec/internal/startup"
	"github.com/wangzw/deepflow/internal/exec/internal/tools"
	"github.com/wangzw/deepflow/internal/exec/kinds"
	"github.com/wangzw/deepflow/internal/exec/output"
	"github.com/wangzw/deepflow/internal/external"
)

// module is the instance exec's New builds. The services it embeds provide
// exec.Commands, exec.Files and exec.Credentials.
type module struct {
	exec.Commands
	exec.Files
	exec.Credentials

	commands  *command.Service
	output    io.Closer
	lifecycle *lifecycle.Service
	uses      *credentialuses.Uses
	creds     *cred.Service
	delivery  *cred.Delivery
	tools     *toolsHolder
	startup   *records.Startup
	kinds     []querykind.Kind
	roster    tenant.Catalog
	materials external.Materials
	now       func() time.Time
	logger    *slog.Logger
}

func newModule(o exec.Options, reg *core.Registry) (*module, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	var errs []error
	database := need[db.Database](reg, "the database", &errs)
	roster := need[tenant.Catalog](reg, "the tenant roster", &errs)
	boxes := need[sandbox.Sandboxes](reg, "the sandbox module", &errs)
	pinger := need[sandbox.Pinger](reg, "the sandbox module's probe", &errs)
	creds := need[credential.Credentials](reg, "the credential module", &errs)
	uses := need[credential.Uses](reg, "the credential uses", &errs)
	deliveries := need[delivery.Deliveries](reg, "the credential delivery", &errs)
	audit := need[journal.Reader](reg, "the audit journal", &errs)
	projects := need[external.Projects](reg, "external's projects", &errs)
	materials := need[external.Materials](reg, "external's materials", &errs)
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	logger, err := log.NamedFor(reg, exec.ModuleName)
	switch {
	case errors.Is(err, core.ErrMissingProvider):
		logger = slog.New(slog.DiscardHandler)
	case err != nil:
		return nil, fmt.Errorf("exec: resolving the logger: %w", err)
	}
	uid, gid, err := processUser()
	if err != nil {
		return nil, err
	}
	out, err := output.NewStore(filepath.Join(o.DataDir, "output"))
	if err != nil {
		return nil, fmt.Errorf("exec: opening the output directory: %w", err)
	}
	built := false
	defer func() {
		if !built {
			_ = out.Close()
		}
	}()

	clk := clock.Of(reg)
	h := database.DB()
	ext := externalPort{projects: projects, materials: materials}
	m := &module{
		output:    out,
		creds:     cred.New(o, creds, uses, cred.WithSkipPrefix(o.RunTokenPrefix)),
		tools:     &toolsHolder{},
		startup:   records.NewStartup(h),
		kinds:     kinds.Kinds(h),
		roster:    roster,
		materials: materials,
		now:       clk.Now,
		logger:    logger,
	}
	paths := files.New(o, ext)
	if m.delivery, err = cred.NewDelivery(cred.DeliveryConfig{
		Credentials: m.creds, Deliveries: deliveries, External: ext, Records: records.NewDelivery(h), Clock: clk, Logger: logger,
	}); err != nil {
		return nil, fmt.Errorf("exec: %w", err)
	}
	if m.lifecycle, err = lifecycle.New(lifecycle.Config{
		Sandboxes: boxes, Pinger: pinger, Records: records.NewSandboxes(h), Paths: paths, Delivery: m.delivery,
		Tools: m.tools, External: ext, Clock: clk, UID: uid, GID: gid, ProgramDir: o.ProgramDir, MountSources: o.MountSources,
	}); err != nil {
		return nil, fmt.Errorf("exec: %w", err)
	}
	if m.commands, err = command.New(command.Options{
		Sandboxes: boxes, Pinger: pinger, Records: records.NewCommands(h), Output: out, Delivery: m.delivery,
		Tools: m.tools, Signer: m.lifecycle, Now: clk.Now, Logger: logger,
	}); err != nil {
		return nil, fmt.Errorf("exec: %w", err)
	}
	if m.uses, err = credentialuses.New(credentialuses.Config{DB: h, Audit: audit, KnownHosts: o.KnownHosts}); err != nil {
		return nil, fmt.Errorf("exec: %w", err)
	}
	m.Commands, m.Files, m.Credentials = m.commands, paths, m.creds
	built = true
	return m, nil
}

// need resolves the capability T, adding a failure to errs.
func need[T any](reg *core.Registry, what string, errs *[]error) T {
	v, err := core.Resolve[T](reg)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("exec: resolving %s: %w", what, err))
	}
	return v
}

// processUser returns the user and group of the service process, which
// commands run as.
func processUser() (uid, gid uint32, err error) {
	u, g := os.Getuid(), os.Getgid()
	if u < 0 || g < 0 || uint64(u) > math.MaxUint32 || uint64(g) > math.MaxUint32 {
		return 0, 0, fmt.Errorf("exec: the service's user %d or group %d is not a valid id", u, g)
	}
	return uint32(u), uint32(g), nil
}

// Kinds returns exec's query kinds.
func (m *module) Kinds() []querykind.Kind { return m.kinds }

func (m *module) sandboxes() exec.Sandboxes { return m.lifecycle }

func (m *module) credentialUses() exec.CredentialUses { return m.uses }

// entered is a tenant of the roster and a context inside it.
type entered struct {
	id  tenant.ID
	ctx context.Context
}

// start reads the platforms once in the first tenant that is not deleted,
// sets up the bundled programs with their CLIs, declares the variables exec
// sets, then settles the unfinished commands of every tenant that is not
// deleted, in roster order.
func (m *module) start(ctx context.Context) error {
	tenants, err := m.enterTenants(ctx)
	if err != nil {
		return err
	}
	var forges []external.Forge
	if len(tenants) > 0 {
		if forges, err = m.materials.Forges(tenants[0].ctx); err != nil {
			return externalFailure("read the platforms at startup", err)
		}
	}
	t, err := tools.New(distinct(forges, func(f external.Forge) string { return f.CLI.Name }))
	if err != nil {
		return fmt.Errorf("exec: %w", err)
	}
	m.tools.set(t)
	names, prefixes := m.delivery.Variables()
	own := slices.Concat([]string{"PATH"}, t.Variables(), names)
	if err = m.creds.DeclareVariables(ctx, exec.ModuleName, own, prefixes); err != nil {
		return fmt.Errorf("exec: declaring exec's variables: %w", err)
	}
	tokens := distinct(forges, func(f external.Forge) string { return f.CLI.TokenEnv })
	if err = m.creds.DeclareVariables(ctx, external.ModuleName, tokens, nil); err != nil {
		return fmt.Errorf("exec: declaring external's variables: %w", err)
	}
	for _, e := range tenants {
		c := startup.Config{Records: m.startup, Commands: m.commands, Now: m.now, Logger: m.logger}
		if err = startup.Run(e.ctx, c); err != nil {
			return fmt.Errorf("exec: settling the unfinished commands of tenant %q: %w", e.id, err)
		}
	}
	return nil
}

// enterTenants enters every tenant of the roster that is not deleted, in
// roster order.
func (m *module) enterTenants(ctx context.Context) ([]entered, error) {
	tenants, err := m.roster.List(ctx)
	if err != nil {
		return nil, fmt.Errorf("exec: listing the tenants at startup: %w", err)
	}
	var out []entered
	for _, t := range tenants {
		if t.Status == tenant.StatusDeleted {
			continue
		}
		tctx, err := m.roster.EnterRegistered(ctx, t.ID)
		if err != nil {
			return nil, fmt.Errorf("exec: entering tenant %q at startup: %w", t.ID, err)
		}
		out = append(out, entered{id: t.ID, ctx: tctx})
	}
	return out, nil
}

// stop ends the reading of output, then releases the output store; the
// commands keep running.
func (m *module) stop(_ context.Context) error {
	if err := m.commands.Close(); err != nil {
		return fmt.Errorf("exec: closing the command service: %w", err)
	}
	if err := m.output.Close(); err != nil {
		return fmt.Errorf("exec: closing the output directory: %w", err)
	}
	return nil
}

// distinct returns key of each forge in order, each value once.
func distinct(forges []external.Forge, key func(external.Forge) string) []string {
	var out []string
	for _, f := range forges {
		if k := key(f); !slices.Contains(out, k) {
			out = append(out, k)
		}
	}
	return out
}

// errToolsNotSet is the failure of preparing a sandbox before exec started.
var errToolsNotSet = errors.New("exec: the bundled programs are not set up before the module starts")

// toolsHolder is the port.Tools of lifecycle and command. The platform CLIs
// come from external, which needs a tenant, so Start sets the tools; until
// then Declare and Prepare fail and Env and Variables are empty.
type toolsHolder struct {
	mu sync.RWMutex
	t  port.Tools
}

var _ port.Tools = (*toolsHolder)(nil)

func (h *toolsHolder) set(t port.Tools) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.t = t
}

func (h *toolsHolder) get() port.Tools {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.t
}

func (h *toolsHolder) Declare(d *sandbox.Declaration) error {
	t := h.get()
	if t == nil {
		return errToolsNotSet
	}
	return t.Declare(d)
}

func (h *toolsHolder) Prepare(ctx context.Context, backendID string) error {
	t := h.get()
	if t == nil {
		return errToolsNotSet
	}
	return t.Prepare(ctx, backendID)
}

func (h *toolsHolder) Env() map[string]string {
	if t := h.get(); t != nil {
		return t.Env()
	}
	return nil
}

func (h *toolsHolder) Variables() []string {
	if t := h.get(); t != nil {
		return t.Variables()
	}
	return nil
}
