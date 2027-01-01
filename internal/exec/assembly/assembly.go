// Package assembly builds exec's speed module descriptors from exec's
// implementation packages.
package assembly

import (
	"context"
	"fmt"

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
	"github.com/wangzw/deepflow/internal/exec/migrations"
	"github.com/wangzw/deepflow/internal/external"
)

const (
	sandboxesModule = exec.ModuleName + ".sandboxes"
	usesModule      = exec.ModuleName + ".credential-uses"
)

// parts is the capability module exec provides to exec's other descriptors
// alone: the implementations of the capabilities they provide.
type parts interface {
	sandboxes() exec.Sandboxes
	credentialUses() exec.CredentialUses
}

// Modules returns exec's module descriptors for the options o. One instance
// cannot implement exec.Sandboxes, exec.Commands and exec.CredentialUses
// together, whose List methods differ, so there are three descriptors, each
// providing its capabilities not exclusively:
//
//   - exec provides exec.Commands, exec.Files, exec.Credentials and
//     querykind.Source, declares exec's migrations and requires the
//     capabilities exec uses. New fails when o is invalid. Start reads the
//     platforms, declares the variables exec sets on behalf of itself and of
//     external, then settles the unfinished commands of every tenant of the
//     roster that is not deleted; a command it cannot settle is logged and
//     left for the next start, and any other failure fails Start. Stop ends
//     the reading of output, then releases the output directory, and leaves
//     the commands running.
//   - exec.sandboxes provides exec.Sandboxes.
//   - exec.credential-uses provides exec.CredentialUses.
//
// The last two take their implementations from the first.
func Modules(o exec.Options) []core.Module {
	return []core.Module{
		{
			Name: exec.ModuleName,
			Requires: []core.Requirement{
				{Token: (*db.Database)(nil)},
				{Token: (*tenant.Catalog)(nil)},
				{Token: (*sandbox.Sandboxes)(nil)},
				{Token: (*sandbox.Pinger)(nil)},
				{Token: (*credential.Credentials)(nil)},
				{Token: (*credential.Uses)(nil)},
				{Token: (*delivery.Deliveries)(nil)},
				{Token: (*journal.Reader)(nil)},
				{Token: (*external.Projects)(nil)},
				{Token: (*external.Materials)(nil)},
				{Token: (*log.Logger)(nil), Optional: true},
				{Token: (*clock.Clock)(nil), Optional: true},
			},
			Provides: []core.Provision{
				{Token: (*exec.Commands)(nil)},
				{Token: (*exec.Files)(nil)},
				{Token: (*exec.Credentials)(nil)},
				{Token: (*querykind.Source)(nil)},
				{Token: (*parts)(nil)},
			},
			Resources: []any{db.Migrations{FS: migrations.FS}},
			New: func(_ context.Context, reg *core.Registry) (any, error) {
				m, err := newModule(o, reg)
				if err != nil {
					return nil, err
				}
				return m, nil
			},
			Start: func(ctx context.Context, reg *core.Registry, instance any) error {
				m, err := asModule(instance)
				if err != nil {
					return err
				}
				ctx, _ = log.ContextFor(ctx, reg, exec.ModuleName)
				return m.start(ctx)
			},
			Stop: func(ctx context.Context, reg *core.Registry, instance any) error {
				m, err := asModule(instance)
				if err != nil {
					return err
				}
				ctx, _ = log.ContextFor(ctx, reg, exec.ModuleName)
				return m.stop(ctx)
			},
		},
		{
			Name:     sandboxesModule,
			Requires: []core.Requirement{{Token: (*parts)(nil)}},
			Provides: []core.Provision{{Token: (*exec.Sandboxes)(nil)}},
			New: func(_ context.Context, reg *core.Registry) (any, error) {
				p, err := core.Resolve[parts](reg)
				if err != nil {
					return nil, fmt.Errorf("%s: resolving exec's implementations: %w", sandboxesModule, err)
				}
				return p.sandboxes(), nil
			},
		},
		{
			Name:     usesModule,
			Requires: []core.Requirement{{Token: (*parts)(nil)}},
			Provides: []core.Provision{{Token: (*exec.CredentialUses)(nil)}},
			New: func(_ context.Context, reg *core.Registry) (any, error) {
				p, err := core.Resolve[parts](reg)
				if err != nil {
					return nil, fmt.Errorf("%s: resolving exec's implementations: %w", usesModule, err)
				}
				return p.credentialUses(), nil
			},
		},
	}
}

func asModule(instance any) (*module, error) {
	m, ok := instance.(*module)
	if !ok {
		return nil, fmt.Errorf("exec: an instance of type %T, not the one New builds", instance)
	}
	return m, nil
}
