// Package assembly builds external's speed module: its descriptor and the one
// instance that provides every capability of external.
package assembly

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/loop"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/internal/observe"
	"github.com/wangzw/deepflow/internal/external/internal/observe/observesql"
	"github.com/wangzw/deepflow/internal/external/internal/store"
	"github.com/wangzw/deepflow/internal/external/internal/writes"
	"github.com/wangzw/deepflow/internal/external/internal/writes/writesql"
	"github.com/wangzw/deepflow/internal/external/migrations"
	"github.com/wangzw/deepflow/internal/external/registry"
	"github.com/wangzw/deepflow/internal/external/token"
)

const (
	// recordLoopName names the token-state record loop in its log records.
	recordLoopName = "external token-state record"
	// recordInterval is how often the token states are recorded besides
	// after each change, so that tenants that join the roster get them.
	recordInterval   = time.Minute
	recordMinBackoff = time.Second
	recordMaxBackoff = time.Minute
)

// Module returns external's module descriptor for the options o.
//
// It requires the database, the tenant roster and the credential module's
// Credentials and Uses, and takes the clock and the logging capability when
// they are provided. One instance provides the six interfaces of external and
// querykind.Source, none exclusively; the descriptor declares external's
// migrations.
//
// New fails with o.Validate's error, and names every required capability it
// cannot take up; with the logging capability it registers each supported
// forge's token shapes with its redaction. Start deletes the pending
// registrations left in every tenant of the roster that is not deleted, loads
// the stored token states, starts the token-state record loop and the
// observation, and writes one log record; a failed cleanup or load fails
// Start and starts nothing after it. Stop stops the observation, then the
// record loop, attempting both and joining their errors. Start and Stop hand
// their parts a context carrying the logger the logging capability names
// after the module.
//
// SetObservation re-arms the project's next round with the new interval once
// the interval is stored; a failure to re-arm is logged by class and the call
// still returns nil.
func Module(o external.Options) core.Module { return module(o, seams{}) }

// seams are what tests replace: the root of the GitHub API, whether it may be
// a loopback address, the roots that verify its certificate, and a hook
// called with the context and the result of every token-state record run.
// Production uses the zero value.
type seams struct {
	gitHubAPI     string
	allowLoopback bool
	rootCAs       *x509.CertPool
	afterRecord   func(context.Context, error)
}

func module(o external.Options, s seams) core.Module {
	return core.Module{
		Name: external.ModuleName,
		Requires: []core.Requirement{
			{Token: (*db.Database)(nil)},
			{Token: (*tenant.Catalog)(nil)},
			{Token: (*credential.Credentials)(nil)},
			{Token: (*credential.Uses)(nil)},
			{Token: (*clock.Clock)(nil), Optional: true},
			{Token: (*log.Logger)(nil), Optional: true},
		},
		Provides: []core.Provision{
			{Token: (*external.Projects)(nil)},
			{Token: (*external.Observations)(nil)},
			{Token: (*external.Issues)(nil)},
			{Token: (*external.Checks)(nil)},
			{Token: (*external.Branches)(nil)},
			{Token: (*external.Materials)(nil)},
			{Token: (*querykind.Source)(nil)},
		},
		Resources: []any{migrations.Migrations()},
		New: func(_ context.Context, reg *core.Registry) (any, error) {
			if err := o.Validate(); err != nil {
				return nil, err
			}
			d, err := resolve(reg)
			if err != nil {
				return nil, err
			}
			inst, err := build(o, d, s)
			if err != nil {
				return nil, err
			}
			return inst, nil
		},
		Start: func(ctx context.Context, reg *core.Registry, v any) error {
			inst, err := instanceOf(v)
			if err != nil {
				return err
			}
			return inst.start(logContext(ctx, reg))
		},
		Stop: func(ctx context.Context, reg *core.Registry, v any) error {
			inst, err := instanceOf(v)
			if err != nil {
				return nil
			}
			return inst.stop(logContext(ctx, reg))
		},
	}
}

// logContext returns ctx carrying the module's logger from reg, or ctx as it
// is when reg provides no logging capability.
func logContext(ctx context.Context, reg *core.Registry) context.Context {
	if named, err := log.ContextFor(ctx, reg, external.ModuleName); err == nil {
		return named
	}
	return ctx
}

func instanceOf(v any) (*instance, error) {
	inst, ok := v.(*instance)
	if !ok || inst == nil {
		return nil, fmt.Errorf("external: the instance is %T, not the one New builds", v)
	}
	return inst, nil
}

// deps are the capabilities the module is built on. logger discards when no
// logging capability is provided, and redaction is then nil.
type deps struct {
	db        db.Database
	roster    tenant.Catalog
	creds     credential.Credentials
	uses      credential.Uses
	clock     clock.Clock
	logger    *slog.Logger
	redaction log.Redaction
}

func resolve(reg *core.Registry) (deps, error) {
	var errs []error
	d := deps{
		db:     take[db.Database](reg, "the database", &errs),
		roster: take[tenant.Catalog](reg, "the tenant roster", &errs),
		creds:  take[credential.Credentials](reg, "the credentials", &errs),
		uses:   take[credential.Uses](reg, "the credential uses", &errs),
		clock:  clock.Of(reg),
		logger: slog.New(slog.DiscardHandler),
	}
	if err := errors.Join(errs...); err != nil {
		return deps{}, err
	}
	if l, err := core.Resolve[log.Logger](reg); err == nil {
		d.logger, d.redaction = l.Named(external.ModuleName), l.Redaction()
	}
	return d, nil
}

// take resolves the capability T, adding an error naming it as what to errs
// when it cannot.
func take[T any](reg *core.Registry, what string, errs *[]error) T {
	v, err := core.Resolve[T](reg)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("external: resolving %s: %w", what, err))
	}
	return v
}

// build constructs the module's parts on d in dependency order.
func build(o external.Options, d deps, s seams) (*instance, error) {
	st := store.New(d.db)
	inst := &instance{roster: d.roster, store: st, logger: d.logger, afterRecord: s.afterRecord}
	inst.recorder = loop.New(inst.record, loop.Options{
		Name: recordLoopName, Interval: recordInterval, RunAtStart: true,
		MinBackoff: recordMinBackoff, MaxBackoff: recordMaxBackoff, Clock: d.clock,
	})
	inst.keeper = token.New(token.Options{
		Clock: d.clock, Credentials: d.creds, Uses: d.uses, Store: st, Roster: d.roster,
		Wake: inst.recorder.Wake, Logger: d.logger,
	})
	fd := forgeDeps{tokens: inst.keeper.Source(), gate: inst.keeper.Gate(), clock: d.clock, seams: s}
	forges := make([]forge.Forge, 0, len(supportedForges))
	for _, sf := range supportedForges {
		f, err := sf.build(fd)
		if err != nil {
			return nil, fmt.Errorf("external: building the forge %s: %w", sf.identity.URL(), err)
		}
		inst.keeper.AddForge(f)
		forges = append(forges, f)
		inst.forgeURLs = append(inst.forgeURLs, f.URL())
	}
	var err error
	inst.Registry, err = registry.New(registry.Options{
		Store: st, Forges: forges, Tokens: inst.keeper.Source(), Credentials: inst.keeper, Clock: d.clock,
		ProjectRoots: o.ProjectRoots, MemoryRoot: o.MemoryRoot,
	})
	if err != nil {
		return nil, fmt.Errorf("external: %w", err)
	}
	inst.Observer, err = observe.New(observe.Options{
		Store: observesql.New(d.db.DB(), d.clock), Projects: inst.Registry, Tenants: d.roster, Forges: forges,
		Tokens: inst.keeper, Gate: inst.keeper.Gate(), Changes: st.ChangesAppended(), Clock: d.clock,
	})
	if err != nil {
		return nil, fmt.Errorf("external: %w", err)
	}
	inst.Service, err = writes.New(writes.Options{
		Store: writesql.New(d.db.DB(), d.clock), Projects: inst.Registry, Forges: forges,
		Gate: inst.keeper.Gate(), Clock: d.clock,
	})
	if err != nil {
		return nil, fmt.Errorf("external: %w", err)
	}
	if d.redaction != nil {
		for _, f := range forges {
			d.redaction.AddPattern("external forge token "+f.URL(), tokenMatcher(f.TokenPatterns()))
		}
	}
	return inst, nil
}

// tokenMatcher reports the spans of a value that any of patterns matches.
func tokenMatcher(patterns []*regexp.Regexp) log.Matcher {
	return func(value string) []log.Span {
		var spans []log.Span
		for _, p := range patterns {
			for _, m := range p.FindAllStringIndex(value, -1) {
				spans = append(spans, log.Span{Start: m[0], End: m[1]})
			}
		}
		return spans
	}
}
