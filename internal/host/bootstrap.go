package host

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"slices"
	"sync/atomic"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/settings"
	"github.com/vislake/speed/pkg/tenant"
)

// singleTenantName is the name of the service's only tenant.
const singleTenantName = "deepflow"

// The settings of speed's modules the bootstrap writes on the global layer.
const (
	settingDefaultPIDs  = "sandbox.manager.default-pids"
	settingMaxSandboxes = "sandbox.manager.max-sandboxes"
	settingHelperRetry  = "credential.delivery.helper-retry"
)

// The bootstrap's records in the service log and the stop reasons it writes.
const (
	msgStarting       = "deepflow is starting"
	msgStopping       = "deepflow is stopping"
	stopReasonNormal  = "normal stop: a stop signal arrived while serving"
	stopReasonStartup = "stop during startup: a stop signal arrived before the listeners opened"
)

// bootstrapped is the capability of host's bootstrap module. Every wired
// module is made to require it, so speed runs its Init after the bootstrap's
// Init and its Start after the bootstrap's Start.
type bootstrapped interface{ bootstrapped() }

// bootstrap is host's module in the inner registry.
type bootstrap struct {
	cfg Config
	// stopping is the stop marker: set once the service has served and the
	// stop signal has arrived.
	stopping atomic.Bool
	// signalled is closed once the service is told to stop: by a stop signal,
	// or by the end of the service's context. A nil channel is never closed.
	signalled <-chan struct{}
}

func (*bootstrap) bootstrapped() {}

// module returns the descriptor of the bootstrap for reg, declaring the
// migrations and the step of setup.
func (b *bootstrap) module(reg *core.Registry, setup *DatabaseSetup) core.Module {
	return core.Module{
		Name: ModuleName,
		Requires: []core.Requirement{
			{Token: (*log.Logger)(nil)},
			{Token: (*db.Database)(nil)},
			{Token: (*tenant.Catalog)(nil)},
			{Token: (*settings.Store)(nil)},
			{Token: (*tenant.Resolution)(nil)},
			{Token: (*speedhttp.Router)(nil)},
		},
		Provides:  []core.Provision{{Token: (*bootstrapped)(nil)}},
		Resources: setup.Resources(reg),
		New:       func(context.Context, *core.Registry) (any, error) { return b, nil },
		Init:      b.init,
		Start:     b.start,
		Close:     b.close,
	}
}

// init logs the version and the settings, so a refused start shows them too,
// and refuses unknown migration records before it writes anything to the
// database; then it registers the single tenant, creates the service
// directories, registers the tenant extractor and records the start.
func (b *bootstrap) init(ctx context.Context, reg *core.Registry, _ any) error {
	logger, err := log.NamedFor(reg, ModuleName)
	if err != nil {
		return fmt.Errorf("host: resolving the logger: %w", err)
	}
	logger.LogAttrs(ctx, slog.LevelInfo, msgStarting, settingAttrs(b.cfg)...)
	if err = CheckMigrationRecords(ctx, reg); err != nil {
		return fmt.Errorf("host: checking the migration records: %w", err)
	}
	database, err := core.Resolve[db.Database](reg)
	if err != nil {
		return fmt.Errorf("host: resolving the database: %w", err)
	}
	roster, err := core.Resolve[tenant.Catalog](reg)
	if err != nil {
		return fmt.Errorf("host: resolving the tenant roster: %w", err)
	}
	resolution, err := core.Resolve[tenant.Resolution](reg)
	if err != nil {
		return fmt.Errorf("host: resolving the tenant resolution: %w", err)
	}

	single := tenant.Tenant{ID: singleTenantID, Name: singleTenantName, Status: tenant.StatusActive}
	if err := roster.Create(ctx, single); err != nil && !errors.Is(err, tenant.ErrTenantExists) {
		return fmt.Errorf("host: registering the tenant %q: %w", singleTenantID, err)
	}
	for _, dir := range []string{b.cfg.Paths.ServiceDir, b.cfg.Paths.MemoryRoot} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("host: creating the service directory %s: %w", dir, err)
		}
	}
	resolution.Register(singleTenantExtractor, fixedTenant{})
	if err := RecordLifecycle(ctx, database.DB(), roster, LifecycleStart, clock.Of(reg).Now(), Version()); err != nil {
		return fmt.Errorf("host: recording the start: %w", err)
	}
	return nil
}

// start writes the runtime settings of speed's sandbox and credential modules
// on the global layer. It runs in Start because a write publishes a change on
// speed's event bus, which starts before this module.
func (b *bootstrap) start(ctx context.Context, reg *core.Registry, _ any) error {
	store, err := core.Resolve[settings.Store](reg)
	if err != nil {
		return fmt.Errorf("host: resolving the settings store: %w", err)
	}
	s := b.cfg.Sandbox
	values := []struct {
		key   string
		value any
	}{
		{settingDefaultPIDs, int64(0)},
		{settingMaxSandboxes, int64(s.MaxSandboxes)},
		{settingHelperRetry, s.HelperRetry},
	}
	for _, v := range values {
		w := settings.Write{Layer: settings.Global(), Key: v.key, Value: v.value, Actor: ModuleName}
		if err := store.Set(ctx, w); err != nil {
			return fmt.Errorf("host: writing the setting %s: %w", v.key, err)
		}
	}
	return nil
}

// close writes the stop reason and records a normal stop when the stop marker
// is set; without the marker, a stop signal that has arrived is a stop during
// startup, logged and not recorded.
func (b *bootstrap) close(ctx context.Context, reg *core.Registry, _ any) error {
	marked := b.stopping.Load()
	if !marked && !b.wasSignalled() {
		return nil
	}
	logger, err := log.NamedFor(reg, ModuleName)
	if err != nil {
		return fmt.Errorf("host: resolving the logger to write the stop reason: %w", err)
	}
	if !marked {
		logger.LogAttrs(ctx, slog.LevelInfo, msgStopping, slog.String("reason", stopReasonStartup))
		return nil
	}
	logger.LogAttrs(ctx, slog.LevelInfo, msgStopping, slog.String("reason", stopReasonNormal))
	database, err := core.Resolve[db.Database](reg)
	if err != nil {
		return fmt.Errorf("host: resolving the database to record the stop: %w", err)
	}
	roster, err := core.Resolve[tenant.Catalog](reg)
	if err != nil {
		return fmt.Errorf("host: resolving the tenant roster to record the stop: %w", err)
	}
	if err := RecordLifecycle(ctx, database.DB(), roster, LifecycleStop, clock.Of(reg).Now(), Version()); err != nil {
		return fmt.Errorf("host: recording the stop: %w", err)
	}
	return nil
}

// wasSignalled reports whether the service has been told to stop.
func (b *bootstrap) wasSignalled() bool {
	select {
	case <-b.signalled:
		return true
	default:
		return false
	}
}

// settingAttrs returns the version and every setting of cfg as attributes of
// a log record, keyed by the setting's key: paths as paths, durations and
// addresses in the configuration file's text form. The encryption key appears
// only as the path of its file.
func settingAttrs(cfg Config) []slog.Attr {
	p, n, s := cfg.Paths, cfg.Network, cfg.Sandbox
	attrs := []slog.Attr{
		slog.String("version", Version()),
		slog.String("config-file", cfg.File),
		slog.String(keyDataDir, p.DataDir),
		slog.String(keyProgramDir, p.ProgramDir),
	}
	attrs = appendMapAttrs(attrs, keyProjectRoots, p.ProjectRoots)
	attrs = append(attrs,
		slog.String(keyServiceDir, p.ServiceDir),
		slog.String(keyMemoryRoot, p.MemoryRoot),
		slog.String(keyClaudeConfigDir, p.ClaudeConfigDir),
		slog.String(keyCredentialsDir, p.CredentialsDir),
		slog.String(keyKnownHosts, p.KnownHosts),
	)
	if p.SSHAgent != nil {
		attrs = append(attrs, slog.String(keySSHAgentName, p.SSHAgent.Name), slog.String(keySSHAgentSocket, p.SSHAgent.Socket))
	}
	attrs = append(attrs,
		slog.String(keyEncryptionKeyFile, p.EncryptionKeyFile),
		slog.String(keyListenAddress, n.ListenAddress.String()),
		slog.String(keyBrowserListenAddress, n.BrowserListenAddress.String()),
		slog.String(keySandboxAddress, n.SandboxAddress.String()),
		slog.String(keySandboxNetwork, n.SandboxNetwork),
		slog.String(keyDrainTimeout, n.DrainTimeout.String()),
		slog.String(keyWriteTimeout, n.WriteTimeout.String()),
		slog.String(keyDefaultImage, s.DefaultImage),
		slog.Any(keyAllowedImages, s.AllowedImages),
		slog.String(keyDeployment, s.Deployment),
	)
	attrs = appendMapAttrs(attrs, keySupervisors, s.Supervisors)
	attrs = appendMapAttrs(attrs, keyHelpers, s.Helpers)
	return append(attrs,
		slog.String(keyHelperRetry, s.HelperRetry.String()),
		slog.String(keyDockerHost, s.DockerHost),
		slog.String(keyReconcileInterval, s.ReconcileInterval.String()),
		slog.Int(keyMaxSandboxes, s.MaxSandboxes),
		slog.String(keyCheckInterval, cfg.Sessions.CheckInterval.String()),
		slog.String(keyLeftoverSandboxGrace, cfg.Sessions.LeftoverSandboxGrace.String()),
		slog.String(keyAssistantSilentFor, cfg.Sessions.AssistantSilentFor.String()),
		slog.String(keyAssistantStopGrace, cfg.Sessions.AssistantStopGrace.String()),
		slog.Int(keyAssistantInvalidResultLimit, cfg.Sessions.AssistantInvalidResultLimit),
		slog.Int(keyTranscriptRetentionDays, cfg.Sessions.TranscriptRetentionDays),
		slog.String(keyRawEventRetention, cfg.Telemetry.RawEventRetention.String()),
		slog.Int(keyCommandTextLimit, cfg.Telemetry.CommandTextLimit),
		slog.Int(keyQueueLimit, cfg.Telemetry.QueueLimit),
		slog.Int64(keyRequestSizeLimit, cfg.Telemetry.RequestSizeLimit),
		slog.String(keySlowStatementThreshold, cfg.Database.SlowStatementThreshold.String()),
		slog.String(keyLogLevel, cfg.Log.Level),
		slog.Int(keyLogMaxSizeMB, cfg.Log.MaxSizeMB),
		slog.Int(keyLogMaxFiles, cfg.Log.MaxFiles),
	)
}

// appendMapAttrs appends one attribute <key>.<name> for each entry of values,
// in name order.
func appendMapAttrs(attrs []slog.Attr, key string, values map[string]string) []slog.Attr {
	for _, name := range slices.Sorted(maps.Keys(values)) {
		attrs = append(attrs, slog.String(key+"."+name, values[name]))
	}
	return attrs
}

// fixedTenant is host's tenant extractor: it reads nothing from the request
// and names the single tenant.
type fixedTenant struct{}

func (fixedTenant) Extract(*http.Request) (string, bool) { return singleTenantName, true }
