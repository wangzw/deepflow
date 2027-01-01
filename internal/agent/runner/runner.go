package runner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/claudecode"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/agent/results"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Variables agent sets in a run's environment besides Claude Code's.
const (
	envRunID      = "DEEPFLOW_RUN_ID"
	envXDGCache   = "XDG_CACHE_HOME"
	envGoModCache = "GOMODCACHE"
	envNPMCache   = "npm_config_cache"
)

const defaultRetryInterval = 5 * time.Second

// Settings are the service-level settings the runner reads.
type Settings struct {
	// MCPURL and TelemetryURL are the addresses of the service's MCP endpoint
	// and telemetry receiver as sandboxes reach them.
	MCPURL, TelemetryURL string
	// ClaudeConfigDir is Claude Code's configuration directory on the host.
	ClaudeConfigDir string
	// ServiceDir and ServiceMemoryDir are the service-level fixed directory
	// and the service memory directory on the host.
	ServiceDir, ServiceMemoryDir string
	// DefaultImage is the sandbox image of a session whose request names none.
	DefaultImage string
	// CleanupPeriodDays is how long Claude Code keeps session transcripts.
	CleanupPeriodDays int
	// RetryInterval is the wait before a refused or failed step is tried
	// again; zero means 5 s.
	RetryInterval time.Duration
}

// Validate returns every problem of s, each wrapping agent.ErrInvalidRequest.
func (s Settings) Validate() error {
	var errs []error
	bad := func(field, problem string) {
		errs = append(errs, fmt.Errorf("%w: runner settings: %s %s", agent.ErrInvalidRequest, field, problem))
	}
	for _, u := range []struct{ field, value string }{{"MCPURL", s.MCPURL}, {"TelemetryURL", s.TelemetryURL}} {
		if p, err := url.Parse(u.value); err != nil || (p.Scheme != "http" && p.Scheme != "https") || p.Host == "" {
			bad(u.field, "is not an http or https URL with a host")
		}
	}
	for _, d := range []struct{ field, value string }{
		{"ClaudeConfigDir", s.ClaudeConfigDir}, {"ServiceDir", s.ServiceDir}, {"ServiceMemoryDir", s.ServiceMemoryDir},
	} {
		if !filepath.IsAbs(d.value) || filepath.Clean(d.value) != d.value {
			bad(d.field, "is not an absolute clean path")
		}
	}
	if strings.TrimSpace(s.DefaultImage) == "" {
		bad("DefaultImage", "is empty")
	}
	if s.CleanupPeriodDays <= 0 {
		bad("CleanupPeriodDays", "is not positive")
	}
	if s.RetryInterval < 0 {
		bad("RetryInterval", "is negative")
	}
	return errors.Join(errs...)
}

// Config is what New needs. Every field but Logger is required.
type Config struct {
	Store       Store
	Exec        port.Exec
	External    port.External
	Briefs      port.Briefs
	Results     port.ResultCheck
	Records     port.SessionRecords
	Credentials credential.Credentials
	Tokens      Tokens
	Clock       clock.Clock
	// Logger nil discards the runner's log.
	Logger   *slog.Logger
	Settings Settings
}

// Runner runs agent's sessions. It is safe for concurrent use.
type Runner struct {
	cfg Config
	log *slog.Logger

	mu       sync.Mutex
	closed   bool
	lines    map[runKey]*lineSlot
	launches map[runKey]*launchSlot
	wg       sync.WaitGroup
	turns    sessionTurns
	live     liveCache
}

type runKey struct {
	tenant tenant.ID
	run    ids.RunID
}

// lineWorker is the body of a processing line; work returns when the line
// is done or ctx ends.
type lineWorker interface {
	work(ctx context.Context)
}

type lineSlot struct {
	worker lineWorker
	cancel context.CancelFunc
}

type launchSlot struct {
	done    chan struct{}
	started agent.Started
	err     error
}

// New returns a Runner. The error names every missing dependency and every
// problem of c.Settings, each wrapping agent.ErrInvalidRequest.
func New(c Config) (*Runner, error) {
	var errs []error
	for _, d := range []struct {
		name    string
		missing bool
	}{
		{"Store", c.Store == nil},
		{"Exec", c.Exec == nil},
		{"External", c.External == nil},
		{"Briefs", c.Briefs == nil},
		{"Results", c.Results == nil},
		{"Records", c.Records == nil},
		{"Credentials", c.Credentials == nil},
		{"Tokens", c.Tokens == nil},
		{"Clock", c.Clock == nil},
	} {
		if d.missing {
			errs = append(errs, fmt.Errorf("%w: runner: %s is nil", agent.ErrInvalidRequest, d.name))
		}
	}
	errs = append(errs, c.Settings.Validate())
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
	if c.Settings.RetryInterval == 0 {
		c.Settings.RetryInterval = defaultRetryInterval
	}
	return &Runner{
		cfg:      c,
		log:      c.Logger,
		lines:    map[runKey]*lineSlot{},
		launches: map[runKey]*launchSlot{},
	}, nil
}

// Declare declares to exec the environment variables agent's commands carry.
// ctx needs no tenant.
func (r *Runner) Declare(ctx context.Context) error {
	names := append(claudecode.Variables(), envRunID, results.RunDirEnv, envXDGCache, envGoModCache, envNPMCache)
	slices.Sort(names)
	if err := r.cfg.Exec.DeclareEnv(ctx, slices.Compact(names), []string{agent.RunTokenVariablePrefix}); err != nil {
		return fmt.Errorf("runner: declare variables: %w", err)
	}
	return nil
}

// Close stops every processing line and waits for them. It records nothing
// and is idempotent; a closed Runner starts no line.
func (r *Runner) Close() error {
	r.mu.Lock()
	r.closed = true
	for _, s := range r.lines {
		s.cancel()
	}
	r.mu.Unlock()
	r.wg.Wait()
	return nil
}

func keyOf(ctx context.Context, run ids.RunID) runKey {
	t, _ := tenant.FromContext(ctx)
	return runKey{t, run}
}

// startLine runs w as the processing line of run in the tenant of ctx. It
// reports false when the run already has a line or the runner is closed.
func (r *Runner) startLine(ctx context.Context, run ids.RunID, w lineWorker) bool {
	key := keyOf(ctx, run)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.lines[key] != nil {
		return false
	}
	lctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	slot := &lineSlot{worker: w, cancel: cancel}
	r.lines[key] = slot
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer cancel()
		w.work(lctx)
		r.mu.Lock()
		delete(r.lines, key)
		r.mu.Unlock()
	}()
	return true
}

// lineOf returns the live processing line of run in the tenant of ctx.
func (r *Runner) lineOf(ctx context.Context, run ids.RunID) (lineWorker, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.lines[keyOf(ctx, run)]
	if !ok {
		return nil, false
	}
	return s.worker, true
}

// launchOnce runs launch unless a launch of the same run is in progress in
// this process; then it waits for that launch and returns its answer, or
// ctx's error when ctx ends first.
func (r *Runner) launchOnce(ctx context.Context, run ids.RunID, launch func() (agent.Started, error)) (agent.Started, error) {
	key := keyOf(ctx, run)
	r.mu.Lock()
	if s, ok := r.launches[key]; ok {
		r.mu.Unlock()
		select {
		case <-s.done:
			return s.started, s.err
		case <-ctx.Done():
			return agent.Started{}, ctx.Err()
		}
	}
	s := &launchSlot{done: make(chan struct{})}
	r.launches[key] = s
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.launches, key)
		r.mu.Unlock()
		close(s.done)
	}()
	s.started, s.err = launch()
	return s.started, s.err
}
