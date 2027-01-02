package host

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/train"
	trainassembly "github.com/wangzw/deepflow/internal/train/assembly"
	trainmigrations "github.com/wangzw/deepflow/internal/train/migrations"
)

// trainStartupRecord is the message of the record train's instance writes when
// its processing lines and action records have started.
const trainStartupRecord = "startup: processing lines and action records started"

// trainKinds are the query kinds train provides.
var trainKinds = []string{
	"train.action", "train.base_check", "train.entry", "train.event", "train.period",
	"train.project", "train.report", "train.segment", "train.view",
}

// TestTrainWiringEntry checks train's wiring entry: its place between the
// ledger's and exec's in the list, and that it builds exactly train's module
// descriptor.
func TestTrainWiringEntry(t *testing.T) {
	index := func(module string) int {
		return slices.IndexFunc(wiring, func(e wiringEntry) bool { return e.module == module })
	}
	at := index(train.ModuleName)
	if at < 0 {
		t.Fatalf("no wiring entry is for module %s", train.ModuleName)
	}
	if l, x := index(ledger.ModuleName), index(exec.ModuleName); at != l+1 || at != x-1 {
		t.Errorf("train's entry is at %d, the ledger's at %d, exec's at %d; want it right after the ledger's and right before exec's", at, l, x)
	}
	modules, err := wiring[at].build(wireInput{cfg: asmConfig(t)})
	if err != nil || len(modules) != 1 {
		t.Fatalf("build: modules %v, error %v; want the module %s only", asmModuleNames(modules), err, train.ModuleName)
	}
	got, want := modules[0], trainassembly.Module(train.Options{})
	if got.Name != want.Name || !reflect.DeepEqual(got.Requires, want.Requires) ||
		!reflect.DeepEqual(got.Provides, want.Provides) || len(got.Resources) != len(want.Resources) {
		t.Errorf("build gives %+v, want train's descriptor %+v", got, want)
	}
	files := migrationFiles(t, got.Resources)
	if wantFiles := migrationFiles(t, []any{db.Migrations{FS: trainmigrations.FS}}); len(wantFiles) == 0 || !maps.Equal(files, wantFiles) {
		t.Errorf("build declares the migrations %v, want train's %v", slices.Sorted(maps.Keys(files)), slices.Sorted(maps.Keys(wantFiles)))
	}
}

// migrationFiles returns the content of every file of the db.Migrations among
// resources, by path.
func migrationFiles(t *testing.T, resources []any) map[string]string {
	t.Helper()
	files := map[string]string{}
	for _, res := range resources {
		m, ok := res.(db.Migrations)
		if !ok {
			continue
		}
		err := fs.WalkDir(m.FS, ".", func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			data, err := fs.ReadFile(m.FS, path)
			files[path] = string(data)
			return err
		})
		if err != nil {
			t.Fatalf("read the migrations: %v", err)
		}
	}
	return files
}

// TestTrainWired checks that an assembly of the production wiring list
// resolves train's capabilities from the module train, holds no stand-in for
// it, gives intake train's nine query kinds, and that train's startup record
// is in the service log.
func TestTrainWired(t *testing.T) {
	cfg := asmConfig(t)
	var participants, kinds []string
	var problems []string
	var sources int
	err := asmStart(t, cfg, func(_ context.Context, a *assembly) error {
		defer a.markStopping()
		participants = a.participants
		check := func(name string, instance any, err error) {
			if err != nil {
				problems = append(problems, fmt.Sprintf("%s: %v", name, err))
			} else if _, ok := instance.(*trainassembly.Instance); !ok {
				problems = append(problems, fmt.Sprintf("%s resolves to %T, want train's instance", name, instance))
			}
		}
		o, err := core.Resolve[train.Operations](a.reg)
		check("train.Operations", o, err)
		r, err := core.Resolve[train.Reader](a.reg)
		check("train.Reader", r, err)
		for _, s := range core.ResolveAll[querykind.Source](a.reg) {
			if _, ok := s.(*trainassembly.Instance); ok {
				sources++
			}
		}
		catalog, err := core.Resolve[intake.KindCatalog](a.reg)
		if err != nil {
			return err
		}
		for _, k := range catalog.Kinds() {
			if name := k.Descriptor().Name; strings.HasPrefix(name, train.ModuleName+".") {
				kinds = append(kinds, name)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range problems {
		t.Error(p)
	}
	if n := len(slices.DeleteFunc(slices.Clone(participants), func(name string) bool { return name != train.ModuleName })); n != 1 {
		t.Errorf("%d modules are named %s, want 1", n, train.ModuleName)
	}
	if slices.Contains(participants, asmStubPrefix+train.ModuleName) {
		t.Errorf("participants %v hold a stand-in for train", participants)
	}
	if sources != 1 {
		t.Errorf("%d querykind.Source values are train's instance, want 1", sources)
	}
	slices.Sort(kinds)
	if !slices.Equal(kinds, trainKinds) {
		t.Errorf("train's kinds in intake's catalog %v, want %v", kinds, trainKinds)
	}
	var records int
	for line := range strings.Lines(string(dbReadFile(t, ServiceLogFile(cfg.Paths.DataDir)))) {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("a service log line is not JSON: %v: %q", err, line)
		}
		if record["module"] == train.ModuleName && record["msg"] == trainStartupRecord {
			records++
		}
	}
	if records != 1 {
		t.Errorf("the service log holds %d startup records of train, want 1", records)
	}
	asmHealthy(t, cfg)
}

// TestTrainStartOrder checks that train starts after exec and external, and
// before reconcile and the listeners.
func TestTrainStartOrder(t *testing.T) {
	cfg := asmConfig(t)
	_, tr := orderStart(t, cfg, serveEntries(newAsmVerifier()), io.Discard)
	asmHealthy(t, cfg)
	for _, pair := range [][2]string{
		{exec.ModuleName, train.ModuleName},
		{external.ModuleName, train.ModuleName},
		{train.ModuleName, reconcile.ModuleName},
		{train.ModuleName, orderListeners},
	} {
		ok, seen := tr.before(pair[0], pair[1])
		if !seen || !ok {
			t.Errorf("%s does not start before %s (compared %v)\ntrace:\n%s", pair[0], pair[1], seen, strings.Join(tr.events, "\n"))
		}
	}
}
