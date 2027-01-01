// Package assembly builds external's speed module descriptor.
package assembly

import (
	"context"
	"fmt"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/internal/store"
	"github.com/wangzw/deepflow/internal/external/migrations"
)

// Module returns external's module descriptor for the options o. It requires
// the database and the tenant roster, declares external's migrations and
// provides querykind.Source, not exclusively. New fails when o is invalid.
// Start deletes the pending registrations left in every tenant of the roster
// that is not deleted, and fails when listing the roster, entering a tenant or
// a deletion fails; deletions done for earlier tenants stay.
func Module(o external.Options) core.Module {
	return core.Module{
		Name: external.ModuleName,
		Requires: []core.Requirement{
			{Token: (*db.Database)(nil)},
			{Token: (*tenant.Catalog)(nil)},
		},
		Provides:  []core.Provision{{Token: (*querykind.Source)(nil)}},
		Resources: []any{migrations.Migrations()},
		New: func(_ context.Context, reg *core.Registry) (any, error) {
			m, err := newModule(o, reg)
			if err != nil {
				return nil, err
			}
			return m, nil
		},
		Start: func(ctx context.Context, _ *core.Registry, instance any) error {
			m, ok := instance.(*module)
			if !ok {
				return fmt.Errorf("external: starting an instance of type %T, not the one New builds", instance)
			}
			return m.deletePending(ctx)
		},
	}
}

// module is the instance New builds.
type module struct {
	store  *store.Store
	roster tenant.Catalog
}

func newModule(o external.Options, reg *core.Registry) (*module, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	database, err := core.Resolve[db.Database](reg)
	if err != nil {
		return nil, fmt.Errorf("external: resolving the database: %w", err)
	}
	roster, err := core.Resolve[tenant.Catalog](reg)
	if err != nil {
		return nil, fmt.Errorf("external: resolving the tenant roster: %w", err)
	}
	return &module{store: store.New(database), roster: roster}, nil
}

// Kinds returns external's query kinds.
func (*module) Kinds() []querykind.Kind { return store.Kinds() }

// deletePending deletes the pending registrations of every tenant of the
// roster that is not deleted, in roster order, stopping at the first failure.
func (m *module) deletePending(ctx context.Context) error {
	tenants, err := m.roster.List(ctx)
	if err != nil {
		return fmt.Errorf("external: listing the tenants for the startup cleanup: %w", err)
	}
	for _, t := range tenants {
		if t.Status == tenant.StatusDeleted {
			continue
		}
		entered, err := m.roster.EnterRegistered(ctx, t.ID)
		if err != nil {
			return fmt.Errorf("external: entering tenant %q for the startup cleanup: %w", t.ID, err)
		}
		if err := m.store.DeleteAllPending(entered); err != nil {
			return fmt.Errorf("external: deleting the pending registrations of tenant %q: %w", t.ID, err)
		}
	}
	return nil
}
