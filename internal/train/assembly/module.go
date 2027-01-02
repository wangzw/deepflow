package assembly

import (
	"context"
	"errors"
	"fmt"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/migrations"
)

// Module returns the descriptor of the train module. It declares train's migrations and provides
// train.Operations, train.Reader and querykind.Source, none exclusively. New resolves the database, the tenant
// roster, external's projects, materials, checks and branches, and exec's sandboxes, commands and credentials,
// naming each one it cannot resolve, takes the clock when one is provided, and builds the instance with Assemble.
// Start and Stop run the instance's Start and Stop with the context carrying train's logger when a logger is
// provided.
func Module(train.Options) core.Module {
	return core.Module{
		Name: train.ModuleName,
		Requires: []core.Requirement{
			{Token: (*db.Database)(nil)},
			{Token: (*tenant.Catalog)(nil)},
			{Token: (*clock.Clock)(nil), Optional: true},
			{Token: (*log.Logger)(nil), Optional: true},
			{Token: (*external.Projects)(nil)},
			{Token: (*external.Materials)(nil)},
			{Token: (*external.Checks)(nil)},
			{Token: (*external.Branches)(nil)},
			{Token: (*exec.Sandboxes)(nil)},
			{Token: (*exec.Commands)(nil)},
			{Token: (*exec.Credentials)(nil)},
		},
		Provides: []core.Provision{
			{Token: (*train.Operations)(nil)},
			{Token: (*train.Reader)(nil)},
			{Token: (*querykind.Source)(nil)},
		},
		Resources: []any{db.Migrations{FS: migrations.FS}},
		New:       newInstance,
		Start: func(ctx context.Context, reg *core.Registry, instance any) error {
			i, err := asInstance(instance)
			if err != nil {
				return err
			}
			ctx, _ = log.ContextFor(ctx, reg, train.ModuleName)
			return i.Start(ctx)
		},
		Stop: func(ctx context.Context, reg *core.Registry, instance any) error {
			i, err := asInstance(instance)
			if err != nil {
				return err
			}
			ctx, _ = log.ContextFor(ctx, reg, train.ModuleName)
			return i.Stop(ctx)
		},
	}
}

func newInstance(_ context.Context, reg *core.Registry) (any, error) {
	var errs []error
	database := need[db.Database](reg, "the database", &errs)
	c := Config{
		Roster:      need[tenant.Catalog](reg, "the tenant roster", &errs),
		Clock:       clock.Of(reg),
		Projects:    need[external.Projects](reg, "external's projects", &errs),
		Materials:   need[external.Materials](reg, "external's materials", &errs),
		Checks:      need[external.Checks](reg, "external's checks", &errs),
		Branches:    need[external.Branches](reg, "external's branches", &errs),
		Sandboxes:   need[exec.Sandboxes](reg, "exec's sandboxes", &errs),
		Commands:    need[exec.Commands](reg, "exec's commands", &errs),
		Credentials: need[exec.Credentials](reg, "exec's credentials", &errs),
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	c.DB = database.DB()
	i, err := Assemble(c)
	if err != nil {
		return nil, err
	}
	return i, nil
}

func asInstance(instance any) (*Instance, error) {
	i, ok := instance.(*Instance)
	if !ok {
		return nil, fmt.Errorf("train: an instance of type %T, not the one New builds", instance)
	}
	return i, nil
}

// need resolves the capability T, adding a failure that names what to errs.
func need[T any](reg *core.Registry, what string, errs *[]error) T {
	v, err := core.Resolve[T](reg)
	if err != nil {
		*errs = append(*errs, fmt.Errorf("train: resolving %s: %w", what, err))
	}
	return v
}
