package assembly_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/changelog"
	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/assembly"
	"github.com/wangzw/deepflow/internal/ledger/internal/ledgerdbtest"
	"github.com/wangzw/deepflow/internal/ledger/internal/pipeline"
)

func tokenNames[T any](items []T, token func(T) core.Token) []string {
	names := make([]string, len(items))
	for i, it := range items {
		names[i] = fmt.Sprintf("%T", token(it))
	}
	return names
}

func TestModuleDescriptor(t *testing.T) {
	m := assembly.Module()
	if m.Name != ledger.ModuleName {
		t.Errorf("Name = %q, want %q", m.Name, ledger.ModuleName)
	}
	required := map[string]bool{}
	for _, r := range m.Requires {
		required[fmt.Sprintf("%T", r.Token)] = r.Optional
	}
	wantRequired := map[string]bool{
		fmt.Sprintf("%T", (*db.Database)(nil)):         false,
		fmt.Sprintf("%T", (*external.Projects)(nil)):   false,
		fmt.Sprintf("%T", (*changelog.Log)(nil)):       false,
		fmt.Sprintf("%T", (*changelog.KeyReader)(nil)): false,
		fmt.Sprintf("%T", (*clock.Clock)(nil)):         true,
	}
	if len(m.Requires) != len(wantRequired) {
		t.Errorf("Requires has %d entries, want %d", len(m.Requires), len(wantRequired))
	}
	for name, optional := range wantRequired {
		got, ok := required[name]
		if !ok || got != optional {
			t.Errorf("Requires %s: present %v, optional %v; want optional %v", name, ok, got, optional)
		}
	}
	provided := tokenNames(m.Provides, func(p core.Provision) core.Token { return p.Token })
	wantProvided := []string{
		fmt.Sprintf("%T", (*ledger.Ledger)(nil)), fmt.Sprintf("%T", (*ledger.Writer)(nil)),
		fmt.Sprintf("%T", (*ledger.Reader)(nil)), fmt.Sprintf("%T", (*ledger.SessionWriter)(nil)),
		fmt.Sprintf("%T", (*querykind.Source)(nil)),
	}
	slices.Sort(provided)
	slices.Sort(wantProvided)
	if !slices.Equal(provided, wantProvided) {
		t.Errorf("Provides = %v, want %v", provided, wantProvided)
	}
	for _, p := range m.Provides {
		if p.Exclusive {
			t.Errorf("%T is provided exclusively", p.Token)
		}
	}
	var migrations, streams int
	for _, r := range m.Resources {
		switch v := r.(type) {
		case db.Migrations:
			migrations++
		case changelog.Stream:
			streams++
			if v != pipeline.Stream() {
				t.Errorf("stream = %+v, want %+v", v, pipeline.Stream())
			}
		default:
			t.Errorf("unexpected resource %T", r)
		}
	}
	if migrations != 1 || streams != 1 {
		t.Errorf("resources: %d migrations, %d streams; want one each", migrations, streams)
	}
}

// resolved holds what the probe module resolved from the registry.
type resolved struct {
	ledger  ledger.Ledger
	writer  ledger.Writer
	reader  ledger.Reader
	session ledger.SessionWriter
	source  querykind.Source
}

func TestModuleBuildsFromRegistry(t *testing.T) {
	fake := externaltest.New()
	fake.AddProject(external.Project{ID: projectP, Name: "deepflow", DefaultBranch: "main"}, "origin")
	projects := core.Module{
		Name:     "test.projects",
		Provides: []core.Provision{{Token: (*external.Projects)(nil)}},
		New:      func(context.Context, *core.Registry) (any, error) { return fake, nil },
	}
	var got resolved
	probe := core.Module{
		Name: "test.probe",
		Requires: []core.Requirement{
			{Token: (*ledger.Ledger)(nil)},
			{Token: (*ledger.Writer)(nil)},
			{Token: (*ledger.Reader)(nil)},
			{Token: (*ledger.SessionWriter)(nil)},
			{Token: (*querykind.Source)(nil)},
		},
		New: func(context.Context, *core.Registry) (any, error) { return struct{}{}, nil },
		Init: func(_ context.Context, reg *core.Registry, _ any) error {
			var err error
			if got.ledger, err = core.Resolve[ledger.Ledger](reg); err != nil {
				return err
			}
			if got.writer, err = core.Resolve[ledger.Writer](reg); err != nil {
				return err
			}
			if got.reader, err = core.Resolve[ledger.Reader](reg); err != nil {
				return err
			}
			if got.session, err = core.Resolve[ledger.SessionWriter](reg); err != nil {
				return err
			}
			got.source, err = core.Resolve[querykind.Source](reg)
			return err
		},
	}
	f := ledgerdbtest.Open(t, nil, catalog.Module(), projects, assembly.Module(), probe)

	ctx := enter(t, tenantA)
	res, err := createTaskAndUnit(ctx, f, got.ledger, projectP)
	if err != nil {
		t.Fatalf("CreateItems through the resolved ledger: %v", err)
	}
	var items []ledger.Item
	err = db.Transact(ctx, f.DB, func(ctx context.Context, tx *gorm.DB) error {
		var readErr error
		items, readErr = got.reader.Items(ctx, tx, []ids.ItemID{res.Items["t"], res.Items["u"]})
		return readErr
	})
	if err != nil || len(items) != 2 {
		t.Fatalf("Items through the resolved reader = %v, %v; want two", items, err)
	}
	if _, err := createTaskAndUnit(ctx, f, got.ledger, "project-unknown"); err == nil {
		t.Error("CreateItems for a project the registry does not know succeeded")
	}
	if got.writer == nil || got.session == nil || len(got.source.Kinds()) == 0 {
		t.Errorf("the module left a provision empty: %+v", got)
	}
}

func TestModuleNewNamesMissingCapability(t *testing.T) {
	_, err := assembly.Module().New(context.Background(), core.New())
	if err == nil || !strings.Contains(err.Error(), "ledger:") {
		t.Errorf("New on an empty registry = %v, want an error naming the ledger", err)
	}
}
