package host

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/flowtest"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/train"
)

// reconcileEntry returns the production wiring entry of reconcile and its
// position in the list.
func reconcileEntry(t *testing.T) (wiringEntry, int) {
	t.Helper()
	at := slices.IndexFunc(wiring, func(e wiringEntry) bool { return e.module == reconcile.ModuleName })
	if at < 0 {
		t.Fatalf("no wiring entry is for module %s", reconcile.ModuleName)
	}
	return wiring[at], at
}

// TestReconcileWiringEntry checks reconcile's wiring entry: its place in the
// list, the options it fills from the sessions settings, and a value that is
// not positive refused by name before the data directory is touched.
func TestReconcileWiringEntry(t *testing.T) {
	entry, at := reconcileEntry(t)
	index := func(module string) int {
		return slices.IndexFunc(wiring, func(e wiringEntry) bool { return e.module == module })
	}
	if s, tel := index(stats.ModuleName), index(telemetry.ModuleName); at <= s || at >= tel {
		t.Errorf("reconcile's entry is at %d, stats' at %d, telemetry's at %d; want it after stats and before telemetry", at, s, tel)
	}

	cfg := asmConfig(t)
	cfg.Sessions.CheckInterval = 2 * time.Minute
	cfg.Sessions.LeftoverSandboxGrace = 3 * time.Minute
	cfg.Sessions.AssistantSilentFor = 4 * time.Minute
	cfg.Sessions.AssistantStopGrace = 5 * time.Minute
	want := reconcile.Options{
		CheckInterval:        2 * time.Minute,
		LeftoverSandboxGrace: 3 * time.Minute,
		AssistantSilentFor:   4 * time.Minute,
		AssistantStopGrace:   5 * time.Minute,
	}
	if got := reconcileOptions(cfg); got != want {
		t.Errorf("options %+v, want %+v", got, want)
	}
	modules, err := entry.build(wireInput{cfg: cfg})
	if err != nil || len(modules) != 1 || modules[0].Name != reconcile.ModuleName {
		t.Fatalf("build: modules %v, error %v; want the module %s only", asmModuleNames(modules), err, reconcile.ModuleName)
	}

	bad := asmConfig(t)
	bad.Sessions.LeftoverSandboxGrace = 0
	if _, err := entry.build(wireInput{cfg: bad}); err == nil || !strings.Contains(err.Error(), "LeftoverSandboxGrace") {
		t.Errorf("build with no grace: %v, want an error naming LeftoverSandboxGrace", err)
	}
	if _, err := asmAssemble(t, bad); err == nil {
		t.Error("assembly with no grace succeeded, want an error")
	}
	if _, err := os.Stat(bad.Paths.DataDir); !os.IsNotExist(err) {
		t.Errorf("the data directory was touched: %v", err)
	}
}

// TestReconcileWired checks that an assembly of the production wiring list,
// with the stand-ins of the test kit for the capabilities no wired module
// provides, resolves reconcile's service and lists its four query kinds, with
// one module named reconcile.
func TestReconcileWired(t *testing.T) {
	a, err := asmAssemble(t, asmConfig(t))
	if err != nil {
		t.Fatalf("building the assembly: %v", err)
	}
	if n := len(slices.DeleteFunc(slices.Clone(a.participants), func(name string) bool { return name != reconcile.ModuleName })); n != 1 {
		t.Errorf("%d modules are named %s, want 1", n, reconcile.ModuleName)
	}
	var kinds []string
	err = a.drive(t.Context(), core.StageStart, func(context.Context, *core.Registry) error {
		if _, resolveErr := core.Resolve[reconcile.Service](a.reg); resolveErr != nil {
			return resolveErr
		}
		for _, s := range core.ResolveAll[querykind.Source](a.reg) {
			for _, k := range s.Kinds() {
				if name := k.Descriptor().Name; strings.HasPrefix(name, reconcile.ModuleName+".") {
					kinds = append(kinds, name)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(kinds)
	want := []string{"reconcile.anomaly", "reconcile.check", "reconcile.period", "reconcile.waiting_unit"}
	if !slices.Equal(kinds, want) {
		t.Errorf("reconcile's query kinds %v, want %v", kinds, want)
	}
}

// TestReconcileStartOrder checks that reconcile starts after every module it
// reads, and before the listeners open.
func TestReconcileStartOrder(t *testing.T) {
	cfg := asmConfig(t)
	_, tr := orderStart(t, cfg, serveEntries(newAsmVerifier()), io.Discard)
	asmHealthy(t, cfg)
	lower := []string{
		"exec", "external",
		asmStubPrefix + "flow", ledger.ModuleName, asmStubPrefix + "agent", train.ModuleName,
	}
	for _, module := range lower {
		ok, seen := tr.before(module, reconcile.ModuleName)
		if !seen || !ok {
			t.Errorf("%s does not start before %s (compared %v)\ntrace:\n%s", module, reconcile.ModuleName, seen, strings.Join(tr.events, "\n"))
		}
	}
	if ok, seen := tr.before(reconcile.ModuleName, orderListeners); !seen || !ok {
		t.Errorf("%s does not start before the listeners open (compared %v)", reconcile.ModuleName, seen)
	}
}

// reconcileFlow is flow's double that signals its first read of the items.
type reconcileFlow struct {
	*flowtest.Fake
	once sync.Once
	read chan struct{}
}

func (f *reconcileFlow) Items(ctx context.Context, tx *gorm.DB, q flow.ItemQuery) ([]flow.ItemView, error) {
	f.once.Do(func() { close(f.read) })
	return f.Fake.Items(ctx, tx, q)
}

// TestReconcileLogsToServiceLog checks that what reconcile's runner logs is in
// the service log with module reconcile, and that the record holds the class
// of the failure and not its text: a check that cannot read flow's items.
func TestReconcileLogsToServiceLog(t *testing.T) {
	const secret = "flow: database is locked"
	cfg := asmConfig(t)
	cfg.Sessions.CheckInterval = time.Millisecond
	f := &reconcileFlow{Fake: &flowtest.Fake{}, read: make(chan struct{})}
	f.FailMethod("Items", errors.New(secret))
	provider := asmEntry("reconciletest-flow", core.Module{
		Name:     "reconciletest.flow",
		Provides: []core.Provision{{Token: (*flow.Service)(nil)}},
		New:      func(context.Context, *core.Registry) (any, error) { return f, nil },
	})
	var logged []string
	err := asmStart(t, cfg, func(_ context.Context, a *assembly) error {
		defer a.markStopping()
		select {
		case <-f.read:
		case <-time.After(serveWait):
			return errors.New("reconcile's check did not read flow")
		}
		deadline := time.Now().Add(serveWait)
		for time.Now().Before(deadline) {
			logged = slices.DeleteFunc(asmLogProblems(t, cfg), func(line string) bool {
				var record map[string]any
				return json.Unmarshal([]byte(line), &record) != nil || record["module"] != reconcile.ModuleName
			})
			if len(logged) > 0 {
				return nil
			}
			runtime.Gosched()
		}
		return errors.New("reconcile logged no problem in time")
	}, provider)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range logged {
		if strings.Contains(line, secret) || strings.Contains(line, "locked") {
			t.Errorf("reconcile's record holds the text of the error: %s", line)
		}
	}
}
