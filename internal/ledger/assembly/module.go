package assembly

import (
	"context"
	"fmt"

	"github.com/vislake/speed/pkg/changelog"
	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/internal/pipeline"
	"github.com/wangzw/deepflow/internal/ledger/migrations"
)

// Module returns the descriptor of the ledger module. It declares the ledger's
// tables and change stream, and provides ledger.Ledger, ledger.Writer,
// ledger.Reader, ledger.SessionWriter and querykind.Source, none exclusively.
// The module has no setting, no background work and no log record.
func Module() core.Module {
	requires := []core.Requirement{
		{Token: (*db.Database)(nil)},
		{Token: (*external.Projects)(nil)},
		{Token: (*clock.Clock)(nil), Optional: true},
	}
	return core.Module{
		Name:     ledger.ModuleName,
		Requires: append(requires, pipeline.Requires()...),
		Provides: []core.Provision{
			{Token: (*ledger.Ledger)(nil)},
			{Token: (*ledger.Writer)(nil)},
			{Token: (*ledger.Reader)(nil)},
			{Token: (*ledger.SessionWriter)(nil)},
			{Token: (*querykind.Source)(nil)},
		},
		Resources: []any{db.Migrations{FS: migrations.FS}, pipeline.Stream()},
		New:       newInstance,
	}
}

func newInstance(_ context.Context, reg *core.Registry) (any, error) {
	database, err := core.Resolve[db.Database](reg)
	if err != nil {
		return nil, fmt.Errorf("ledger: %w", err)
	}
	projects, err := core.Resolve[external.Projects](reg)
	if err != nil {
		return nil, fmt.Errorf("ledger: %w", err)
	}
	log, err := core.Resolve[changelog.Log](reg)
	if err != nil {
		return nil, fmt.Errorf("ledger: %w", err)
	}
	keys, err := core.Resolve[changelog.KeyReader](reg)
	if err != nil {
		return nil, fmt.Errorf("ledger: %w", err)
	}
	return Assemble(Config{
		DB: database.DB(), Projects: NewProjects(projects), Clock: clock.Of(reg), Log: log, Keys: keys,
	})
}
