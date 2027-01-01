package runner

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/credential"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// TestRunTokenCredentialName checks that a run and its credential name
// round-trip and that other names belong to no run.
func TestRunTokenCredentialName(t *testing.T) {
	run := ids.New[ids.RunID]()
	hex := strings.ReplaceAll(string(run), "-", "")
	if got, want := tokenVariable(run), "DEEPFLOW_RUN_TOKEN_"+hex; got != want {
		t.Errorf("tokenVariable = %q; want %q", got, want)
	}
	name := tokenCredentialName(run)
	if name != "named:DEEPFLOW_RUN_TOKEN_"+hex {
		t.Errorf("tokenCredentialName = %q", name)
	}
	if got, ok := tokenRun(name); !ok || got != run {
		t.Errorf("tokenRun(%q) = %q, %v; want %q", name, got, ok, run)
	}
	for _, other := range []string{
		"",
		"named:GITHUB_TOKEN",
		"DEEPFLOW_RUN_TOKEN_" + hex,
		"named:DEEPFLOW_RUN_TOKEN_",
		"named:DEEPFLOW_RUN_TOKEN_" + hex[:31],
		"named:DEEPFLOW_RUN_TOKEN_" + hex + "0",
		"named:DEEPFLOW_RUN_TOKEN_" + strings.ToUpper(hex),
		"named:DEEPFLOW_RUN_TOKEN_" + string(run),
		"named:DEEPFLOW_RUN_TOKEN_" + strings.Repeat("g", 32),
	} {
		if got, ok := tokenRun(other); ok {
			t.Errorf("tokenRun(%q) = %q; want no run", other, got)
		}
	}
}

// TestRunTokenRegister checks the credential a run's token is stored in and
// that the value reaches no error or log line.
func TestRunTokenRegister(t *testing.T) {
	g := newRig(t)
	run := ids.New[ids.RunID]()
	value := "fake-run-token-value-" + string(ids.New[ids.EventID]())
	if err := g.r.registerToken(g.ctx, run, value); err != nil {
		t.Fatalf("registerToken: %v", err)
	}
	creates := g.creds.callsOf("Create")
	if len(creates) != 1 || creates[0].Tenant != testTenant {
		t.Fatalf("Create calls = %+v; want one in the tenant", creates)
	}
	spec, _ := creates[0].Args[0].(credential.Spec)
	if spec.Name != tokenCredentialName(run) || spec.Kind != "static" || spec.ID != "" || spec.Owner != (credential.Owner{}) {
		t.Errorf("spec = name %q kind %q id %q owner %+v; want the run's name, static, no ID, the tenant", spec.Name, spec.Kind, spec.ID, spec.Owner)
	}
	if !maps.EqualFunc(spec.Fields, map[string][]byte{"value": []byte(value)}, func(a, b []byte) bool { return string(a) == string(b) }) {
		t.Errorf("spec fields are not the single field value holding the token")
	}

	leaky := errors.New("credential: refused " + value)
	g.creds.fail("Create", leaky)
	err := g.r.registerToken(g.ctx, ids.New[ids.RunID](), value)
	if !errors.Is(err, leaky) {
		t.Fatalf("registerToken = %v; want the credential module's error in the chain", err)
	}
	if strings.Contains(err.Error(), value) || strings.Contains(g.logs.String(), value) {
		t.Errorf("the token value appears in the error %q or the log", err)
	}
	if err := g.r.registerToken(g.ctx, run, value); !errors.Is(err, credential.ErrNameTaken) {
		t.Errorf("second registration = %v; want credential.ErrNameTaken", err)
	}
}

// TestRunTokenFindAndDelete checks that a run's token credential is found by
// name among others and force-deleted, and that an absent one is no error.
func TestRunTokenFindAndDelete(t *testing.T) {
	g := newRig(t)
	run, other := ids.New[ids.RunID](), ids.New[ids.RunID]()
	g.creds.seed(testTenant, credential.Credential{Name: "named:GITHUB_TOKEN", Kind: "static"}, false)
	g.creds.seed(testTenant, credential.Credential{Name: tokenCredentialName(other), Kind: "static"}, false)
	g.creds.seed(testTenant, credential.Credential{Name: tokenCredentialName(run), Kind: "static", Owner: credential.Owner{User: "u1"}}, false)
	if _, ok, err := g.r.findToken(g.ctx, run); ok || err != nil {
		t.Fatalf("findToken before registering = %v, %v; want none", ok, err)
	}
	if err := g.r.registerToken(g.ctx, run, "fake-run-token-value"); err != nil {
		t.Fatalf("registerToken: %v", err)
	}
	c, ok, err := g.r.findToken(g.ctx, run)
	if err != nil || !ok || c.Name != tokenCredentialName(run) || c.Owner != (credential.Owner{}) {
		t.Fatalf("findToken = %+v, %v, %v; want the tenant's credential of the run", c, ok, err)
	}
	g.creds.mu.Lock()
	g.creds.inUse[c.ID] = true
	g.creds.mu.Unlock()

	if err := g.r.deleteToken(g.ctx, run); err != nil {
		t.Fatalf("deleteToken: %v", err)
	}
	deletes := g.creds.callsOf("Delete")
	if len(deletes) != 1 || deletes[0].Args[0] != c.ID || deletes[0].Args[1] != (credential.DeleteOptions{Force: true}) {
		t.Errorf("Delete calls = %+v; want one forced delete of %s", deletes, c.ID)
	}
	want := []string{"named:GITHUB_TOKEN", tokenCredentialName(other), tokenCredentialName(run)}
	slices.Sort(want)
	if got := g.creds.names(testTenant); !slices.Equal(got, want) {
		t.Errorf("credentials left = %v; want %v", got, want)
	}
	if err := g.r.deleteToken(g.ctx, run); err != nil {
		t.Errorf("deleteToken of an absent credential = %v", err)
	}

	if err := g.r.registerToken(g.ctx, run, "fake-run-token-value"); err != nil {
		t.Fatalf("registerToken again: %v", err)
	}
	g.creds.fail("Delete", credential.ErrNotFound)
	if err := g.r.deleteToken(g.ctx, run); err != nil {
		t.Errorf("deleteToken when the credential vanished = %v", err)
	}
	g.creds.fail("List", errBoom)
	if err := g.r.deleteToken(g.ctx, run); !errors.Is(err, errBoom) {
		t.Errorf("deleteToken when listing fails = %v", err)
	}
}

// TestSweepTokens checks that the credentials of runs with an outcome and of
// unknown runs are deleted, every other credential is kept, and an error is
// returned and repaired by a repeat.
func TestSweepTokens(t *testing.T) {
	g := newRig(t)
	running, ended, notStarted := g.beginRun(t), g.beginRun(t), g.beginRun(t)
	if err := g.store.RecordOutcome(g.ctx, port.OutcomeInput{
		Run: ended.Run, Outcome: agent.Outcome{Kind: agent.OutcomeNoResult}, EndedAt: g.clock.Now(), SessionAfter: agent.SessionIdle,
	}); err != nil {
		t.Fatalf("RecordOutcome: %v", err)
	}
	if err := g.store.RecordNotStarted(g.ctx, notStarted.Run, agent.NotStartedNoCapacity, nil, ""); err != nil {
		t.Fatalf("RecordNotStarted: %v", err)
	}
	unknown := ids.New[ids.RunID]()
	for _, run := range []ids.RunID{running.Run, ended.Run, notStarted.Run, unknown} {
		if err := g.r.registerToken(g.ctx, run, "fake-run-token-value"); err != nil {
			t.Fatalf("registerToken: %v", err)
		}
	}
	g.creds.seed(testTenant, credential.Credential{Name: "named:GITHUB_TOKEN", Kind: "static"}, true)
	g.creds.seed(testTenant, credential.Credential{Name: tokenCredentialName(unknown) + "x", Kind: "static"}, false)
	g.creds.seed(testTenant, credential.Credential{Name: tokenCredentialName(ended.Run), Kind: "static", Owner: credential.Owner{User: "u1"}}, false)
	g.creds.seed(testTenant, credential.Credential{Name: "github", Kind: "github-app"}, false)
	want := []string{"github", "named:GITHUB_TOKEN", tokenCredentialName(ended.Run), tokenCredentialName(running.Run), tokenCredentialName(unknown) + "x"}
	slices.Sort(want)

	g.creds.fail("Delete", errBoom)
	err := g.r.SweepTokens(g.ctx)
	if !errors.Is(err, errBoom) {
		t.Fatalf("SweepTokens = %v; want the credential module's error", err)
	}
	if strings.Contains(err.Error(), errBoom.Error()) {
		t.Errorf("SweepTokens error %q carries the credential module's text", err)
	}
	if got := g.creds.names(testTenant); len(got) != len(want)+1 {
		t.Errorf("credentials after a failed sweep = %v; want one run token left over", got)
	}
	if err := g.r.SweepTokens(g.ctx); err != nil {
		t.Fatalf("repeated SweepTokens: %v", err)
	}
	if got := g.creds.names(testTenant); !slices.Equal(got, want) {
		t.Errorf("credentials after the sweep = %v; want %v", got, want)
	}
	for _, d := range g.creds.callsOf("Delete") {
		if d.Args[1] != (credential.DeleteOptions{Force: true}) || d.Tenant != testTenant {
			t.Errorf("Delete call %+v; want forced, in the tenant", d)
		}
	}

	g.creds.fail("List", errBoom)
	if err := g.r.SweepTokens(g.ctx); !errors.Is(err, errBoom) {
		t.Errorf("SweepTokens when listing fails = %v", err)
	}
	g.store.fail("Run", errBoom)
	if err := g.r.registerToken(g.ctx, ended.Run, "fake-run-token-value"); err != nil {
		t.Fatalf("registerToken: %v", err)
	}
	if err := g.r.SweepTokens(g.ctx); !errors.Is(err, errBoom) {
		t.Errorf("SweepTokens when the store fails = %v", err)
	}
}
