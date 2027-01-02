package host

import (
	"context"
	"fmt"
	"io"
	"slices"

	"github.com/vislake/speed/pkg/config"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/sandbox/docker"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/train"
)

// wiringEntry brings one business module into the inner registry.
type wiringEntry struct {
	// module is the business module's ModuleName.
	module string
	// build returns the descriptors to register: the module's own, with its
	// Options filled from in, and the host glue modules its wiring needs, named
	// host.<module>-<purpose>. It reads no file and no environment variable.
	build func(in wireInput) ([]core.Module, error)
}

// wireInput is what host hands every wiring entry.
type wireInput struct {
	cfg Config
	// listenersOpen is closed once both listeners are bound. It is never closed
	// when the start fails or is stopped before that.
	listenersOpen <-chan struct{}
}

// wiring lists the business modules in the architecture's module order, from
// top to bottom.
var wiring = []wiringEntry{
	{module: dashboard.ModuleName, build: wireDashboard},
	{module: intake.ModuleName, build: wireIntake},
	{module: stats.ModuleName, build: wireStats},
	{module: reconcile.ModuleName, build: wireReconcile},
	{module: telemetry.ModuleName, build: wireTelemetry},
	{module: agent.ModuleName, build: wireAgent},
	{module: ledger.ModuleName, build: wireLedger},
	{module: train.ModuleName, build: wireTrain},
	{module: exec.ModuleName, build: wireExec},
	{module: external.ModuleName, build: wireExternal},
}

// wire returns the modules the entries build for in, each made to require the
// bootstrap's capability. A module name used twice, or one in reserved, is an
// error naming both holders.
func wire(in wireInput, entries []wiringEntry, reserved []string) ([]core.Module, error) {
	holder := make(map[string]string, len(reserved))
	for _, name := range reserved {
		holder[name] = ""
	}
	seen := make(map[string]bool, len(entries))
	var out []core.Module
	for _, e := range entries {
		if seen[e.module] {
			return nil, fmt.Errorf("host: two wiring entries are for module %q", e.module)
		}
		seen[e.module] = true
		modules, err := e.build(in)
		if err != nil {
			return nil, fmt.Errorf("host: wiring %s: %w", e.module, err)
		}
		for _, m := range modules {
			by, taken := holder[m.Name]
			switch {
			case m.Name == "":
				return nil, fmt.Errorf("host: wiring entry %q returns a module without a name", e.module)
			case taken && by == "":
				return nil, fmt.Errorf("host: wiring entry %q returns module %q, the name of the assembly's own module %q", e.module, m.Name, m.Name)
			case taken:
				return nil, fmt.Errorf("host: wiring entries %q and %q both return module %q", by, e.module, m.Name)
			}
			holder[m.Name] = e.module
			m.Requires = append(slices.Clip(m.Requires), core.Requirement{Token: (*bootstrapped)(nil)})
			out = append(out, m)
		}
	}
	return out, nil
}

// assembly is the inner registry of one service run, loaded and not yet
// driven.
type assembly struct {
	reg *core.Registry
	// participants names every registered module.
	participants []string
	setup        *DatabaseSetup
	boot         *bootstrap
	// listenersOpen is wireInput.listenersOpen; the drive's action closes it.
	listenersOpen chan struct{}
	// stderr takes the phase records the service log cannot.
	stderr io.Writer
}

// newAssembly builds the inner registry for cfg from speed's modules with
// backend as the sandbox backend, the bootstrap and the modules of entries. It
// checks the entries' module names before it touches the data directory, then
// prepares the service log and the database and loads the registry from the
// generated document; what the load reports about sensitive items goes to
// diag.
func newAssembly(ctx context.Context, cfg Config, backend core.Module, entries []wiringEntry, diag io.Writer) (*assembly, error) {
	a := &assembly{boot: &bootstrap{cfg: cfg}, listenersOpen: make(chan struct{}), stderr: io.Discard}
	reserved := []string{ModuleName}
	for _, m := range speedModules(nil, backend) {
		reserved = append(reserved, m.Name)
	}
	wired, err := wire(wireInput{cfg: cfg, listenersOpen: a.listenersOpen}, entries, reserved)
	if err != nil {
		return nil, err
	}

	logFile, err := PrepareServiceLog(cfg.Paths.DataDir)
	if err != nil {
		return nil, err
	}
	if a.setup, err = PrepareDatabase(cfg.Paths.DataDir, cfg.Paths.EncryptionKeyFile); err != nil {
		return nil, err
	}
	a.setup.SetSlowStatementThreshold(cfg.Database.SlowStatementThreshold)
	document, err := speedDocument(cfg, a.setup, logFile, backend.Name == docker.ModuleName)
	if err != nil {
		return nil, err
	}

	a.reg = core.New()
	modules := append(speedModules(document, backend), a.boot.module(a.reg, a.setup))
	for _, m := range append(modules, wired...) {
		a.reg.Register(m)
		a.participants = append(a.participants, m.Name)
	}
	reader, err := loadSpeedDocument(ctx, a.reg, diag)
	if err != nil {
		return nil, fmt.Errorf("host: loading the configuration of the assembly: %w", err)
	}
	a.reg.Supply(reader, config.ModuleName)
	return a, nil
}

// drive drives every module of the assembly to depth and runs action there,
// logging each module callback that ends; the records the service log could
// not take go to a.stderr once the drive returns, when one of them records a
// failure.
func (a *assembly) drive(ctx context.Context, depth core.Stage, action func(context.Context, *core.Registry) error) error {
	phases := &phaseLog{reg: a.reg}
	a.reg.ObservePhases(phases.observe)
	err := a.reg.Drive(ctx, core.Drive{Depth: depth, Participants: a.participants, Action: action})
	phases.flush(a.stderr)
	return err
}

// markStopping sets the stop marker, so the bootstrap records a normal stop.
func (a *assembly) markStopping() { a.boot.stopping.Store(true) }
