package host

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/core"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/external"
)

// execStartupRecord is the message of the record exec's startup check writes
// once per tenant.
const execStartupRecord = "startup: unfinished commands handled"

// execRecords returns the records exec wrote to cfg's service log with
// message msg, in the order they were written.
func execRecords(t *testing.T, cfg Config, msg string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.Lines(string(dbReadFile(t, ServiceLogFile(cfg.Paths.DataDir)))) {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("a service log line is not JSON: %v: %q", err, line)
		}
		if record["module"] == exec.ModuleName && record["msg"] == msg {
			out = append(out, record)
		}
	}
	return out
}

// orderRank returns module's position in the architecture's module order, or
// -1 for a module that is not a business module.
func orderRank(module string) int {
	for i, b := range orderGraph {
		if b.module == module {
			return i
		}
	}
	return -1
}

// TestExecWiringEntry checks exec's wiring entry: its place in the module
// order, each option taken from its configuration setting, the three modules
// it returns, and an option that is not valid refused, naming it, before the
// data directory is touched.
func TestExecWiringEntry(t *testing.T) {
	at := slices.IndexFunc(wiring, func(e wiringEntry) bool { return e.module == exec.ModuleName })
	if at < 0 {
		t.Fatalf("no wiring entry is for module %s", exec.ModuleName)
	}
	entry := wiring[at]
	for i, e := range wiring {
		if before := orderRank(e.module) < orderRank(exec.ModuleName); i != at && before != (i < at) {
			t.Errorf("wiring entry %q at %d, exec's at %d; want the architecture's module order", e.module, i, at)
		}
	}

	cfg := asmDocConfig(t)
	p := cfg.Paths
	want := exec.Options{
		DataDir:          p.DataDir,
		ProgramDir:       p.ProgramDir,
		ServiceDir:       p.ServiceDir,
		ClaudeConfigDir:  p.ClaudeConfigDir,
		MemoryDir:        p.MemoryRoot,
		SessionRecordDir: agent.SessionRecordDir(p.ClaudeConfigDir),
		CredentialDir:    p.CredentialsDir,
		KnownHosts:       p.KnownHosts,
		SSHAgent:         p.SSHAgent.Name,
		RunTokenPrefix:   agent.RunTokenVariablePrefix,
		MountSources: []exec.MountSource{
			{Name: mountSourceClaudeConfig, Root: p.ClaudeConfigDir},
			{Name: mountSourceMemory, Root: p.MemoryRoot},
			{Name: mountSourcePrograms, Root: p.ProgramDir},
			{Name: mountSourceService, Root: p.ServiceDir},
			{Name: "web", Root: p.ProjectRoots["web"], Projects: true},
		},
	}
	if got := execOptions(cfg); !reflect.DeepEqual(got, want) {
		t.Errorf("options %+v, want %+v", got, want)
	}
	cfg.Paths.SSHAgent = nil
	if got := execOptions(cfg).SSHAgent; got != "" {
		t.Errorf("SSHAgent %q without an SSH agent, want empty", got)
	}
	modules, err := entry.build(wireInput{cfg: cfg})
	if names := asmModuleNames(modules); err != nil || !slices.Equal(names, []string{"exec", "exec.credential-uses", "exec.sandboxes"}) {
		t.Fatalf("build: modules %v, error %v; want exec's three modules", names, err)
	}

	bad := asmDocConfig(t)
	bad.Paths.CredentialsDir = "credentials"
	if _, err := entry.build(wireInput{cfg: bad}); err == nil || !strings.Contains(err.Error(), "CredentialDir") {
		t.Errorf("build with a relative credential directory: %v, want an error naming CredentialDir", err)
	}
	badAsm := asmConfig(t)
	badAsm.Paths.CredentialsDir = "credentials"
	if _, err := asmAssemble(t, badAsm); err == nil || !strings.Contains(err.Error(), "CredentialDir") {
		t.Errorf("assembly with a relative credential directory: %v, want an error naming CredentialDir", err)
	}
	if _, err := os.Stat(badAsm.Paths.DataDir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the data directory was touched: %v", err)
	}
}

// TestExecWired checks that an assembly of the production wiring list with
// the stand-in for external delivers exec's capabilities and its query kind,
// and that exec's startup check ran in the single tenant and wrote its record
// to the service log.
func TestExecWired(t *testing.T) {
	cfg := asmConfig(t)
	var kinds, participants []string
	err := asmStart(t, cfg, func(_ context.Context, a *assembly) error {
		participants = a.participants
		var errs []error
		resolve := func(err error) { errs = append(errs, err) }
		_, err := core.Resolve[exec.Commands](a.reg)
		resolve(err)
		_, err = core.Resolve[exec.Files](a.reg)
		resolve(err)
		_, err = core.Resolve[exec.Credentials](a.reg)
		resolve(err)
		_, err = core.Resolve[exec.Sandboxes](a.reg)
		resolve(err)
		_, err = core.Resolve[exec.CredentialUses](a.reg)
		resolve(err)
		for _, s := range core.ResolveAll[querykind.Source](a.reg) {
			for _, k := range s.Kinds() {
				kinds = append(kinds, k.Descriptor().Name)
			}
		}
		a.markStopping()
		return errors.Join(errs...)
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(kinds, "exec.credential_fetch") {
		t.Errorf("query kinds %v, want exec.credential_fetch among them", kinds)
	}
	for _, name := range []string{exec.ModuleName, exec.ModuleName + ".sandboxes", exec.ModuleName + ".credential-uses", asmStubPrefix + external.ModuleName} {
		if !slices.Contains(participants, name) {
			t.Errorf("participants %v, want %s among them", participants, name)
		}
	}
	records := execRecords(t, cfg, execStartupRecord)
	if len(records) != 1 || records[0]["tenant"] != singleTenantID {
		t.Errorf("exec's startup records %v, want one for tenant %s", records, singleTenantID)
	}
	asmHealthy(t, cfg)
}
