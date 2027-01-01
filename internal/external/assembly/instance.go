package assembly

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/loop"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/internal/observe"
	"github.com/wangzw/deepflow/internal/external/internal/observe/observesql"
	"github.com/wangzw/deepflow/internal/external/internal/store"
	"github.com/wangzw/deepflow/internal/external/internal/writes"
	"github.com/wangzw/deepflow/internal/external/internal/writes/writesql"
	"github.com/wangzw/deepflow/internal/external/registry"
	"github.com/wangzw/deepflow/internal/external/token"
)

var (
	_ external.Projects     = (*instance)(nil)
	_ external.Observations = (*instance)(nil)
	_ external.Issues       = (*instance)(nil)
	_ external.Checks       = (*instance)(nil)
	_ external.Branches     = (*instance)(nil)
	_ external.Materials    = (*instance)(nil)
	_ querykind.Source      = (*instance)(nil)

	_ token.Store          = (*store.Store)(nil)
	_ registry.Store       = (*store.Store)(nil)
	_ observe.Store        = (*observesql.Store)(nil)
	_ writes.Store         = (*writesql.Store)(nil)
	_ observe.Projects     = (*registry.Registry)(nil)
	_ writes.Projects      = (*registry.Registry)(nil)
	_ observe.Tokens       = (*token.Keeper)(nil)
	_ registry.Credentials = (*token.Keeper)(nil)
	_ registry.Tokens      = forge.TokenSource(nil)
	_ token.Roster         = tenant.Catalog(nil)
	_ observe.Tenants      = tenant.Catalog(nil)
)

// instance is the module's instance. The registry answers external.Projects
// and external.Materials but ForgeTokenCredential, the observer
// external.Observations, and the write service external.Issues,
// external.Checks and external.Branches.
type instance struct {
	*registry.Registry
	*observe.Observer
	*writes.Service

	roster    tenant.Catalog
	store     *store.Store
	keeper    *token.Keeper
	recorder  *loop.Loop
	logger    *slog.Logger
	forgeURLs []string
	// afterRecord, when not nil, is called with the context and the result of
	// every record run.
	afterRecord func(context.Context, error)
}

// SetObservation sets the project's interval and then re-arms its next
// round with it. A failure to re-arm is logged by class and the call still
// returns nil: the interval is stored, and the project's loop rereads it when
// it arms after its next round.
func (i *instance) SetObservation(ctx context.Context, project ids.ProjectID, interval time.Duration) error {
	if err := i.Registry.SetObservation(ctx, project, interval); err != nil {
		return err
	}
	if err := i.Reschedule(ctx, project); err != nil {
		i.logger.Warn("external could not re-arm the observation of a project", "project", project, "class", errclass.Of(err))
	}
	return nil
}

// ForgeTokenCredential implements external.Materials through the keeper.
func (i *instance) ForgeTokenCredential(ctx context.Context, forgeURL string) (string, error) {
	return i.keeper.ForgeTokenCredential(ctx, forgeURL)
}

// Kinds returns external's query kinds.
func (*instance) Kinds() []querykind.Kind { return store.Kinds() }

// start deletes the pending registrations left in every live tenant and loads
// the stored token states, then starts the record loop and the observation.
func (i *instance) start(ctx context.Context) error {
	cleaned, err := i.deletePending(ctx)
	if err != nil {
		return err
	}
	// A record before the load would write the gate's initial valid state
	// over a stored invalid one.
	if err = i.keeper.Load(ctx); err != nil {
		return fmt.Errorf("external: loading the stored token states: %w", err)
	}
	i.recorder.Start(ctx)
	if err = i.Start(ctx); err != nil {
		return err
	}
	log.FromContext(ctx).Info("external started", "forges", i.forgeURLs, "tenants_cleaned", cleaned)
	return nil
}

// stop stops the observation, then the record loop, attempting both.
func (i *instance) stop(ctx context.Context) error {
	return errors.Join(i.Stop(ctx), i.recorder.Stop(ctx))
}

// record writes the token states into every live tenant. A failure reaches
// the loop, which logs it, as a fixed text with its class.
func (i *instance) record(ctx context.Context) error {
	err := i.keeper.Record(ctx)
	if i.afterRecord != nil {
		i.afterRecord(ctx, err)
	}
	if err != nil {
		return fmt.Errorf("external token-state record failed (%s)", errclass.Of(err))
	}
	return nil
}

// deletePending deletes the pending registrations of every tenant of the
// roster that is not deleted, in roster order, stopping at the first failure,
// and returns how many tenants it cleaned.
func (i *instance) deletePending(ctx context.Context) (int, error) {
	tenants, err := i.roster.List(ctx)
	if err != nil {
		return 0, fmt.Errorf("external: listing the tenants for the startup cleanup: %w", err)
	}
	cleaned := 0
	for _, t := range tenants {
		if t.Status == tenant.StatusDeleted {
			continue
		}
		entered, err := i.roster.EnterRegistered(ctx, t.ID)
		if err != nil {
			return 0, fmt.Errorf("external: entering tenant %q for the startup cleanup: %w", t.ID, err)
		}
		if err := i.store.DeleteAllPending(entered); err != nil {
			return 0, fmt.Errorf("external: deleting the pending registrations of tenant %q: %w", t.ID, err)
		}
		cleaned++
	}
	return cleaned, nil
}
