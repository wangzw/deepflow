package host

import (
	"context"
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/core"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/external"
)

// externalEntry returns the production wiring entry of external and its
// position in the list.
func externalEntry(t *testing.T) (wiringEntry, int) {
	t.Helper()
	at := slices.IndexFunc(wiring, func(e wiringEntry) bool { return e.module == external.ModuleName })
	if at < 0 {
		t.Fatalf("no wiring entry is for module %s", external.ModuleName)
	}
	return wiring[at], at
}

// TestExternalWiringEntry checks external's wiring entry: its place in the
// list, the options it fills from the configuration with the project roots
// ordered by name, and an invalid value refused by name before the data
// directory is touched.
func TestExternalWiringEntry(t *testing.T) {
	entry, at := externalEntry(t)
	if at != len(wiring)-1 {
		t.Errorf("the entry is at %d of %d, want it last in the architecture's module order", at, len(wiring))
	}

	cfg := asmConfig(t)
	cfg.Paths.ProjectRoots = map[string]string{"zeta": "/srv/zeta", "alpha": "/srv/alpha", "mid": "/srv/mid"}
	cfg.Paths.MemoryRoot = "/srv/memory"
	want := external.Options{ProjectRoots: []string{"/srv/alpha", "/srv/mid", "/srv/zeta"}, MemoryRoot: "/srv/memory"}
	o := externalOptions(cfg.Paths)
	if !slices.Equal(o.ProjectRoots, want.ProjectRoots) || o.MemoryRoot != want.MemoryRoot {
		t.Errorf("options %+v, want %+v", o, want)
	}
	modules, err := entry.build(wireInput{cfg: cfg})
	if err != nil || len(modules) != 1 || modules[0].Name != external.ModuleName {
		t.Fatalf("build: modules %v, error %v; want the module %s only", asmModuleNames(modules), err, external.ModuleName)
	}

	relative := asmConfig(t)
	relative.Paths.MemoryRoot = "memory"
	if _, err := entry.build(wireInput{cfg: relative}); err == nil || !strings.Contains(err.Error(), "MemoryRoot") {
		t.Errorf("build with a relative memory root: %v, want an error naming MemoryRoot", err)
	}
	if _, err := asmAssemble(t, relative); err == nil || !strings.Contains(err.Error(), "MemoryRoot") {
		t.Errorf("assembly with a relative memory root: %v, want an error naming MemoryRoot", err)
	}
	if _, err := os.Stat(relative.Paths.DataDir); !os.IsNotExist(err) {
		t.Errorf("the data directory was touched: %v", err)
	}
}

// TestExternalWired checks that the production wiring list delivers every
// capability of external and its query kinds under module external, and that
// the module's start record is in the service log. PATH holds no program, so
// a round that ran the platform CLI would fail the health check.
func TestExternalWired(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	cfg := asmConfig(t)
	var participants []string
	var resolved []error
	var sources int
	err := asmStart(t, cfg, func(_ context.Context, a *assembly) error {
		participants = a.participants
		resolved = append(resolved,
			resolveErr[external.Projects](a.reg), resolveErr[external.Observations](a.reg),
			resolveErr[external.Issues](a.reg), resolveErr[external.Checks](a.reg),
			resolveErr[external.Branches](a.reg), resolveErr[external.Materials](a.reg))
		for _, s := range core.ResolveAll[querykind.Source](a.reg) {
			for _, k := range s.Kinds() {
				if strings.HasPrefix(k.Descriptor().Name, "external.") {
					sources++
				}
			}
		}
		a.markStopping()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, e := range resolved {
		if e != nil {
			t.Errorf("capability %d: %v", i, e)
		}
	}
	if sources == 0 {
		t.Error("no query kind of external is provided")
	}
	if !slices.Contains(participants, external.ModuleName) {
		t.Errorf("participants %v, want module %s", participants, external.ModuleName)
	}
	if slices.Contains(participants, asmStubPrefix+external.ModuleName) {
		t.Errorf("participants %v hold a stand-in for external", participants)
	}
	var started bool
	for line := range strings.Lines(string(dbReadFile(t, ServiceLogFile(cfg.Paths.DataDir)))) {
		var record struct {
			Module string `json:"module"`
			Msg    string `json:"msg"`
		}
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("a service log line is not JSON: %v", err)
		}
		started = started || record.Module == external.ModuleName && record.Msg == "external started"
	}
	if !started {
		t.Error("the service log holds no start record of module external")
	}
	asmHealthy(t, cfg)
}

// resolveErr returns the error of resolving the capability T.
func resolveErr[T any](reg *core.Registry) error {
	_, err := core.Resolve[T](reg)
	return err
}
