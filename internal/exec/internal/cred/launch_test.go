package cred

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/credential/delivery"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/credfake"
	"github.com/wangzw/deepflow/internal/exec/internal/deliveryfake"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

const (
	mEnv = deliveryfake.MethodEnv

	commandA       ids.CommandID = "cmd-a"
	originA        exec.OriginID = "origin-a"
	runTokenPrefix               = "DEEPFLOW_RUN_TOKEN_"
)

// envEdit changes what Env answers.
type envEdit struct {
	delivery.Deliveries
	edit func(*delivery.EnvResult)
}

func (e envEdit) Env(ctx context.Context, env delivery.Environment) (delivery.EnvResult, error) {
	r, err := e.Deliveries.Env(ctx, env)
	if err == nil {
		e.edit(&r)
	}
	return r, err
}

// gatedRecords holds InsertFetch until release is closed, sending on entered
// how many delivery calls were made before it.
type gatedRecords struct {
	*recordsFake
	fake    *deliveryfake.Fake
	entered chan int
	release chan struct{}
}

func (g *gatedRecords) InsertFetch(ctx context.Context, f Fetch) error {
	g.entered <- len(g.fake.Calls())
	<-g.release
	return g.recordsFake.InsertFetch(ctx, f)
}

// newLaunchFixture has sandbox A delivered to backend A with an SSH agent,
// and command A for the launches.
func newLaunchFixture(t *testing.T) *deliveryFixture {
	t.Helper()
	x := newDeliveryFixture(t, "host")
	x.records.addCommand(tenantA, commandA)
	if _, err := x.deliver(sandboxA, backendA, port.DeliverCreated); err != nil {
		t.Fatal(err)
	}
	x.clock.Advance(time.Hour)
	t.Cleanup(func() {
		if strings.Contains(jsonOf(t, x.records.storedFetches(tenantA, commandA)), sentinelValue) {
			t.Error("a fetch record holds a credential value")
		}
	})
	return x
}

// writeNamed puts a file holding the sentinel value into the credential
// directory for each name.
func (x *deliveryFixture) writeNamed(names ...string) {
	x.t.Helper()
	for _, n := range names {
		if err := os.WriteFile(filepath.Join(x.dir, n), []byte(sentinelValue), 0o600); err != nil {
			x.t.Fatal(err)
		}
	}
}

func (x *deliveryFixture) namedID(name string) string {
	x.t.Helper()
	for _, s := range x.creds.Stored() {
		if s.Credential.Name == namedPrefix+name {
			return s.Credential.ID
		}
	}
	x.t.Fatalf("no credential is named %s", name)
	return ""
}

func (x *deliveryFixture) disable(name string) {
	x.t.Helper()
	if err := x.creds.Credentials().Disable(x.ctx, x.namedID(name)); err != nil {
		x.t.Fatal(err)
	}
}

type launchResult struct {
	vars map[string]string
	err  error
}

func (x *deliveryFixture) startLaunch(ctx context.Context, sb ids.SandboxID, backend string, names ...string) <-chan launchResult {
	done := make(chan launchResult, 1)
	go func() {
		vars, err := x.d.LaunchEnv(ctx, port.Launch{
			Sandbox: sb, BackendID: backend, Command: commandA, Origin: originA, Names: names,
		})
		done <- launchResult{vars, err}
	}()
	return done
}

func (x *deliveryFixture) waitLaunch(done <-chan launchResult) launchResult {
	x.t.Helper()
	select {
	case r := <-done:
		if r.err != nil && strings.Contains(r.err.Error(), sentinelValue) {
			x.t.Error("LaunchEnv's error holds a credential value")
		}
		return r
	case <-time.After(10 * time.Second):
		x.t.Fatal("LaunchEnv did not return")
		return launchResult{}
	}
}

func (x *deliveryFixture) launch(names ...string) (map[string]string, error) {
	x.t.Helper()
	r := x.waitLaunch(x.startLaunch(x.ctx, sandboxA, backendA, names...))
	return r.vars, r.err
}

func (x *deliveryFixture) fetch(ok bool, names []string, missing ...exec.MissingCredential) Fetch {
	return Fetch{Command: commandA, Origin: originA, At: x.clock.Now(), Names: names, OK: ok, Missing: missing}
}

func (x *deliveryFixture) wantFetches(want ...Fetch) {
	x.t.Helper()
	got := x.records.storedFetches(tenantA, commandA)
	if !slices.EqualFunc(got, want, func(a, b Fetch) bool {
		return a.Command == b.Command && a.Origin == b.Origin && a.At.Equal(b.At) && slices.Equal(a.Names, b.Names) &&
			a.OK == b.OK && slices.Equal(a.Missing, b.Missing)
	}) {
		x.t.Errorf("fetch records %s, want %s", jsonOf(x.t, got), jsonOf(x.t, want))
	}
}

// launchVars are the variables without credentials with an SSH agent, plus
// the named credentials given.
func launchVars(named ...string) map[string]string {
	vars := map[string]string{
		"GIT_CONFIG_COUNT": "2", "GIT_CONFIG_KEY_0": "credential.helper", "GIT_CONFIG_VALUE_0": "",
		"GIT_CONFIG_KEY_1": "credential.helper", "GIT_CONFIG_VALUE_1": scratch + "git-credential",
		"GIT_SSH_COMMAND": exec.ProgramBinDir + "/ssh -o UserKnownHostsFile=" + scratch +
			"known_hosts -o StrictHostKeyChecking=yes -o BatchMode=yes",
		"SSH_AUTH_SOCK": scratch + "ssh.sock",
	}
	for _, n := range named {
		vars[n] = sentinelValue
	}
	return vars
}

// wantVars compares variables without printing a value.
func wantVars(t *testing.T, got, want map[string]string) {
	t.Helper()
	var differ []string
	for k, v := range got {
		if w, ok := want[k]; !ok || w != v {
			differ = append(differ, k)
		}
	}
	for k := range want {
		if _, ok := got[k]; !ok {
			differ = append(differ, k)
		}
	}
	if len(differ) > 0 {
		slices.Sort(differ)
		t.Errorf("variables %v are wrong or missing or extra", differ)
	}
}

func wantNotStarted(t *testing.T, r launchResult, missing ...exec.MissingCredential) {
	t.Helper()
	var ns *exec.NotStartedError
	if !errors.As(r.err, &ns) || ns.Reason != exec.NotStartedCredentials || !slices.Equal(ns.Missing, missing) {
		t.Errorf("LaunchEnv = %v, want not started for %v", r.err, missing)
	}
	if r.vars != nil {
		t.Error("variables were returned")
	}
}

// namedIn returns the names of the named credentials in p, sorted.
func namedIn(p delivery.Plan) []string {
	var names []string
	for _, it := range p.Items {
		if it.Env != "" && !ownVariable(it.Env) {
			names = append(names, it.Env)
		}
	}
	slices.Sort(names)
	return names
}

func TestLaunchEnvWithoutNames(t *testing.T) {
	t.Run("base variables", func(t *testing.T) {
		x := newLaunchFixture(t)
		credCalls, from := len(x.creds.Calls()), x.mark()
		vars, err := x.launch()
		if err != nil {
			t.Fatal(err)
		}
		wantVars(t, vars, launchVars())
		x.wantMethods(from, mEnv)
		if calls := x.creds.Calls()[credCalls:]; len(calls) != 0 {
			t.Errorf("credential calls %+v, want none", calls)
		}
		x.wantFetches()
	})
	t.Run("a recorded plan with named credentials is applied without them", func(t *testing.T) {
		x := newLaunchFixture(t)
		x.writeNamed("API_KEY")
		if _, err := x.launch("API_KEY"); err != nil {
			t.Fatal(err)
		}
		from := x.mark()
		vars, err := x.launch()
		if err != nil {
			t.Fatal(err)
		}
		wantVars(t, vars, launchVars())
		x.wantMethods(from, mApply, mEnv)
		if r := x.wantRecorded(sandboxA, backendA); len(r.Named) != 0 {
			t.Errorf("the record names %v", r.Named)
		}
		if names := namedIn(x.applied(backendA)); len(names) != 0 {
			t.Errorf("the applied plan names %v", names)
		}
		x.wantFetches(x.fetch(true, []string{"API_KEY"}))
	})
}

func TestLaunchEnvNamed(t *testing.T) {
	x := newLaunchFixture(t)
	x.writeNamed("API_KEY", "DB_PASSWORD")
	from := x.mark()
	vars, err := x.launch("DB_PASSWORD", "API_KEY")
	if err != nil {
		t.Fatal(err)
	}
	wantVars(t, vars, launchVars("API_KEY", "DB_PASSWORD"))
	x.wantMethods(from, mApply, mEnv)
	x.wantFetches(x.fetch(true, []string{"DB_PASSWORD", "API_KEY"}))
	want := map[string]string{"API_KEY": x.namedID("API_KEY"), "DB_PASSWORD": x.namedID("DB_PASSWORD")}
	if r := x.wantRecorded(sandboxA, backendA); !maps.Equal(r.Named, want) {
		t.Errorf("the record names %v, want %v", r.Named, want)
	}
}

func TestLaunchEnvAppliesWhenNamesDiffer(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second []string
		change        func(*deliveryFixture)
		apply         bool
	}{
		{"the same names", []string{"API_KEY"}, []string{"API_KEY"}, nil, false},
		{"the same names in another order", []string{"API_KEY", "DB_PASSWORD"}, []string{"DB_PASSWORD", "API_KEY"}, nil, false},
		{"other names", []string{"API_KEY"}, []string{"DB_PASSWORD"}, nil, true},
		{"fewer names", []string{"API_KEY", "DB_PASSWORD"}, []string{"API_KEY"}, nil, true},
		{"the same name with another credential", []string{"API_KEY"}, []string{"API_KEY"}, func(x *deliveryFixture) {
			if err := x.creds.Credentials().Delete(x.ctx, x.namedID("API_KEY"), credential.DeleteOptions{Force: true}); err != nil {
				x.t.Fatal(err)
			}
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := newLaunchFixture(t)
			x.writeNamed("API_KEY", "DB_PASSWORD")
			if _, err := x.launch(tc.first...); err != nil {
				t.Fatal(err)
			}
			if tc.change != nil {
				tc.change(x)
			}
			from := x.mark()
			vars, err := x.launch(tc.second...)
			if err != nil {
				t.Fatal(err)
			}
			wantVars(t, vars, launchVars(tc.second...))
			if tc.apply {
				x.wantMethods(from, mApply, mEnv)
			} else {
				x.wantMethods(from, mEnv)
			}
			p := x.applied(backendA)
			if got, want := namedIn(p), slices.Sorted(slices.Values(tc.second)); !slices.Equal(got, want) {
				t.Errorf("the applied plan names %v, want %v", got, want)
			}
			for _, n := range tc.second {
				if got, want := p.Use[aliasNamedPrefix+n].Credential, x.namedID(n); got != want {
					t.Errorf("%s uses credential %s, want %s", n, got, want)
				}
			}
			x.wantRecorded(sandboxA, backendA)
		})
	}
}

func TestLaunchEnvMissingFromSync(t *testing.T) {
	x := newLaunchFixture(t)
	x.writeNamed("MIKE")
	if err := os.Mkdir(filepath.Join(x.dir, "ALPHA"), 0o700); err != nil {
		t.Fatal(err)
	}
	names := []string{"ZULU", "MIKE", "ALPHA"}
	missing := []exec.MissingCredential{
		{Name: "ZULU", Reason: exec.MissingAbsent}, {Name: "ALPHA", Reason: exec.MissingUnreadable},
	}
	from := x.mark()
	wantNotStarted(t, x.waitLaunch(x.startLaunch(x.ctx, sandboxA, backendA, names...)), missing...)
	x.wantMethods(from)
	x.wantFetches(x.fetch(false, names, missing...))
}

func TestLaunchEnvMissingFromEnv(t *testing.T) {
	unavailable := func(name string) exec.MissingCredential {
		return exec.MissingCredential{Name: name, Reason: exec.MissingUnavailable}
	}
	t.Run("a named credential disabled after the check", func(t *testing.T) {
		x := newLaunchFixture(t)
		x.writeNamed("API_KEY", "DB_PASSWORD")
		release := make(chan struct{})
		entered := x.fake.BlockNext(mEnv, release)
		done := x.startLaunch(x.ctx, sandboxA, backendA, "API_KEY", "DB_PASSWORD")
		<-entered
		x.disable("DB_PASSWORD")
		close(release)
		wantNotStarted(t, x.waitLaunch(done), unavailable("DB_PASSWORD"))
		x.wantFetches(x.fetch(false, []string{"API_KEY", "DB_PASSWORD"}, unavailable("DB_PASSWORD")))
	})
	t.Run("a named credential Env leaves out", func(t *testing.T) {
		x := newLaunchFixture(t)
		x.writeNamed("API_KEY")
		x.deliveries = envEdit{x.fake.Deliveries(), func(r *delivery.EnvResult) { delete(r.Env, "API_KEY") }}
		x.rebuild()
		wantNotStarted(t, x.waitLaunch(x.startLaunch(x.ctx, sandboxA, backendA, "API_KEY")), unavailable("API_KEY"))
		x.wantFetches(x.fetch(false, []string{"API_KEY"}, unavailable("API_KEY")))
	})
	t.Run("variables beyond the launch", func(t *testing.T) {
		x := newLaunchFixture(t)
		x.writeNamed("API_KEY")
		x.deliveries = envEdit{x.fake.Deliveries(), func(r *delivery.EnvResult) {
			delete(r.Env, "GIT_SSH_COMMAND")
			r.Missing = append(r.Missing, delivery.MissingEnv{Name: "GIT_SSH_COMMAND", Reason: "upstream"})
			r.Env["OTHER"] = "other"
		}}
		x.rebuild()
		vars, err := x.launch("API_KEY")
		if err != nil {
			t.Fatal(err)
		}
		want := launchVars("API_KEY")
		delete(want, "GIT_SSH_COMMAND")
		wantVars(t, vars, want)
		if logs := x.logs.String(); !strings.Contains(logs, "variable=GIT_SSH_COMMAND reason=upstream") {
			t.Errorf("the log %q does not name the variable left out", logs)
		}
		x.wantFetches(x.fetch(true, []string{"API_KEY"}))
	})
}

func TestLaunchEnvRecordFirst(t *testing.T) {
	for _, tc := range []struct {
		name     string
		notGiven bool
	}{{"the value taken", false}, {"the value not given", true}} {
		t.Run(tc.name, func(t *testing.T) {
			x := newLaunchFixture(t)
			x.writeNamed("API_KEY")
			g := &gatedRecords{recordsFake: x.records, fake: x.fake, entered: make(chan int, 1), release: make(chan struct{})}
			x.recordsPort = g
			if tc.notGiven {
				x.deliveries = envEdit{x.fake.Deliveries(), func(r *delivery.EnvResult) {
					delete(r.Env, "API_KEY")
					r.Missing = append(r.Missing, delivery.MissingEnv{Name: "API_KEY", Reason: "disabled"})
				}}
			}
			x.rebuild()
			done := x.startLaunch(x.ctx, sandboxA, backendA, "API_KEY")
			var before int
			select {
			case before = <-g.entered:
			case <-time.After(10 * time.Second):
				t.Fatal("no fetch record was written")
			}
			if c := x.fake.Calls(); c[before-1].Method != mEnv {
				t.Errorf("the record follows %s, want Env", c[before-1].Method)
			}
			select {
			case <-done:
				t.Fatal("LaunchEnv returned before its record was written")
			case <-time.After(10 * time.Millisecond):
			}
			close(g.release)
			r := x.waitLaunch(done)
			if x.mark() != before {
				t.Error("delivery was called after the record")
			}
			if tc.notGiven {
				wantNotStarted(t, r, exec.MissingCredential{Name: "API_KEY", Reason: exec.MissingUnavailable})
			} else if r.err != nil {
				t.Fatal(r.err)
			} else {
				wantVars(t, r.vars, launchVars("API_KEY"))
			}
			if n := len(x.records.storedFetches(tenantA, commandA)); n != 1 {
				t.Errorf("%d fetch records, want 1", n)
			}
		})
	}
}

func TestLaunchEnvRecordFails(t *testing.T) {
	for _, tc := range []struct {
		name  string
		names []string
	}{
		{"after Env", []string{"API_KEY"}},
		{"after the check", []string{"API_KEY", "ABSENT"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := newLaunchFixture(t)
			x.writeNamed("API_KEY")
			x.records.failNext(methodInsertFetch, exec.ErrNoSuchCommand)
			r := x.waitLaunch(x.startLaunch(x.ctx, sandboxA, backendA, tc.names...))
			var ns *exec.NotStartedError
			if !errors.Is(r.err, exec.ErrNoSuchCommand) || errors.As(r.err, &ns) || errors.Is(r.err, exec.ErrNotStarted) {
				t.Errorf("LaunchEnv = %v, want the records error and not a not-started error", r.err)
			}
			if r.vars != nil {
				t.Error("variables were returned")
			}
			x.wantFetches()
		})
	}
}

func TestLaunchEnvRunToken(t *testing.T) {
	x := newLaunchFixture(t)
	x.opts = []Option{WithSkipPrefix(runTokenPrefix)}
	x.rebuild()
	name := runTokenPrefix + "0A1B2C"
	id := x.addStatic(namedPrefix+name, ValueField)
	vars, err := x.launch(name)
	if err != nil {
		t.Fatal(err)
	}
	wantVars(t, vars, launchVars(name))
	if got := x.applied(backendA).Use[aliasNamedPrefix+name].Credential; got != id {
		t.Errorf("the run token uses credential %s, want %s", got, id)
	}
	x.wantFetches(x.fetch(true, []string{name}))
}

func TestLaunchEnvRefusesOwnNames(t *testing.T) {
	x := newLaunchFixture(t)
	x.writeNamed("API_KEY")
	credCalls, from, platformCalls := len(x.creds.Calls()), x.mark(), x.external.count()
	for _, name := range []string{"SSH_AUTH_SOCK", "GIT_SSH_COMMAND", "GIT_CONFIG_COUNT", "GIT_CONFIG_OTHER"} {
		_, err := x.launch("API_KEY", name)
		var bad *exec.BadNameError
		if !errors.Is(err, exec.ErrInvalidRequest) || !errors.As(err, &bad) ||
			*bad != (exec.BadNameError{Name: name, Reason: exec.NameReserved, Module: exec.ModuleName}) {
			t.Errorf("LaunchEnv(%s) = %v, want the name refused as reserved by exec", name, err)
		}
	}
	if len(x.creds.Calls()) != credCalls || x.mark() != from || x.external.count() != platformCalls {
		t.Error("a refused launch reached a dependency")
	}
	x.wantFetches()
}

func TestLaunchEnvErrorsWithoutRecord(t *testing.T) {
	leak := "open " + hostPath + "/env: permission denied"
	for _, tc := range []struct {
		name     string
		noTenant bool
		names    []string
		setup    func(*deliveryFixture)
		want     error
	}{
		{"no tenant", true, []string{"API_KEY"}, nil, tenant.ErrNoTenantInContext},
		{"an invalid name", false, []string{"1API_KEY"}, nil, exec.ErrInvalidRequest},
		{"Sync", false, []string{"API_KEY"}, func(x *deliveryFixture) {
			x.creds.FailNext(credfake.MethodList, credential.ErrUpstream)
		}, credential.ErrUpstream},
		{"the recorded plan", false, []string{"API_KEY"}, func(x *deliveryFixture) {
			x.records.failNext(methodPlan, exec.ErrNoSuchSandbox)
		}, exec.ErrNoSuchSandbox},
		{"Apply", false, []string{"API_KEY"}, func(x *deliveryFixture) {
			x.fake.FailNext(mApply, fmt.Errorf("%w: %s", delivery.ErrBusy, leak))
		}, delivery.ErrBusy},
		{"Env", false, []string{"API_KEY"}, func(x *deliveryFixture) {
			x.fake.FailNext(mEnv, fmt.Errorf("%w: %s", delivery.ErrNotRunning, leak))
		}, delivery.ErrNotRunning},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := newLaunchFixture(t)
			x.writeNamed("API_KEY")
			if tc.setup != nil {
				tc.setup(x)
			}
			ctx := x.ctx
			if tc.noTenant {
				ctx = context.Background()
			}
			credCalls, from := len(x.creds.Calls()), x.mark()
			r := x.waitLaunch(x.startLaunch(ctx, sandboxA, backendA, tc.names...))
			if !errors.Is(r.err, tc.want) || errors.Is(r.err, exec.ErrNotStarted) || r.vars != nil {
				t.Fatalf("LaunchEnv = %v, want %v", r.err, tc.want)
			}
			if strings.Contains(r.err.Error(), hostPath) || strings.Contains(x.logs.String(), hostPath) {
				t.Errorf("speed's text leaked: error %q, log %q", r.err, x.logs.String())
			}
			if tc.noTenant && (len(x.creds.Calls()) != credCalls || x.mark() != from) {
				t.Error("a launch without a tenant reached a dependency")
			}
			x.wantFetches()
		})
	}
}

func TestLaunchEnvSharesTurns(t *testing.T) {
	t.Run("a launch waits for Deliver", func(t *testing.T) {
		x := newLaunchFixture(t)
		x.writeNamed("API_KEY")
		release := make(chan struct{})
		entered := x.fake.BlockNext(mSync, release)
		delivered := x.start(x.ctx, sandboxA, backendA, port.DeliverResumed)
		<-entered
		credCalls, fakeCalls := len(x.creds.Calls()), x.mark()
		launched := x.startLaunch(x.ctx, sandboxA, backendA, "API_KEY")
		x.waitForTurns(sandboxA, 2)
		ctx, cancel := context.WithCancel(x.ctx)
		cancelled := x.startLaunch(ctx, sandboxA, backendA, "API_KEY")
		x.waitForTurns(sandboxA, 3)
		cancel()
		if r := x.waitLaunch(cancelled); !errors.Is(r.err, context.Canceled) {
			t.Errorf("the cancelled waiting launch = %v, want context.Canceled", r.err)
		}
		if len(x.creds.Calls()) != credCalls || x.mark() != fakeCalls {
			t.Error("a launch waiting for its turn did some of its work")
		}
		if r := x.waitLaunch(x.startLaunch(x.ctx, sandboxB, backendB, "API_KEY")); r.err != nil {
			t.Fatalf("another sandbox: %v", r.err)
		}
		from := x.mark()
		close(release)
		if r := x.result(delivered); r.err != nil {
			t.Fatal(r.err)
		}
		if r := x.waitLaunch(launched); r.err != nil {
			t.Fatal(r.err)
		}
		x.wantMethods(from, mStatus, mApply, mEnv)
	})
	t.Run("Deliver waits for a launch", func(t *testing.T) {
		x := newLaunchFixture(t)
		release := make(chan struct{})
		entered := x.fake.BlockNext(mEnv, release)
		launched := x.startLaunch(x.ctx, sandboxA, backendA)
		<-entered
		from := x.mark()
		delivered := x.start(x.ctx, sandboxA, backendA, port.DeliverResumed)
		x.waitForTurns(sandboxA, 2)
		if x.mark() != from {
			t.Error("Deliver waiting for its turn did some of its work")
		}
		close(release)
		if r := x.waitLaunch(launched); r.err != nil {
			t.Fatal(r.err)
		}
		if r := x.result(delivered); r.err != nil {
			t.Fatal(r.err)
		}
		x.wantMethods(from, mSync, mStatus)
	})
}

func TestLaunchEnvNoValueInRecords(t *testing.T) {
	x := newLaunchFixture(t)
	x.writeNamed("API_KEY", "DB_PASSWORD")
	vars, err := x.launch("API_KEY")
	if err != nil {
		t.Fatal(err)
	}
	if vars["API_KEY"] != sentinelValue {
		t.Fatal("the value of API_KEY was not taken")
	}
	release := make(chan struct{})
	entered := x.fake.BlockNext(mEnv, release)
	done := x.startLaunch(x.ctx, sandboxA, backendA, "API_KEY", "DB_PASSWORD")
	<-entered
	x.disable("DB_PASSWORD")
	close(release)
	if r := x.waitLaunch(done); !errors.Is(r.err, exec.ErrNotStarted) {
		t.Fatalf("LaunchEnv = %v, want not started", r.err)
	}
	x.fake.FailNext(mEnv, fmt.Errorf("%w: rendering the value %s", delivery.ErrNotRunning, sentinelValue))
	if _, err = x.launch("API_KEY"); err == nil {
		t.Fatal("LaunchEnv succeeded")
	}
	fetches := x.records.storedFetches(tenantA, commandA)
	if len(fetches) != 2 || strings.Contains(jsonOf(t, fetches), sentinelValue) {
		t.Errorf("fetch records %s, want two without a value", jsonOf(t, fetches))
	}
	if bytes.Contains(x.records.storedPlan(tenantA, sandboxA), []byte(sentinelValue)) {
		t.Error("the plan record holds a value")
	}
	if strings.Contains(x.logs.String(), sentinelValue) {
		t.Error("a log line holds a value")
	}
}

func TestLaunchEnvRepairsMissingPlan(t *testing.T) {
	forget := func(x *deliveryFixture) {
		if err := x.fake.Deliveries().Forget(x.ctx, environment(backendA)); err != nil {
			x.t.Fatal(err)
		}
	}
	t.Run("without names", func(t *testing.T) {
		x := newLaunchFixture(t)
		forget(x)
		from := x.mark()
		vars, err := x.launch()
		if err != nil {
			t.Fatal(err)
		}
		wantVars(t, vars, launchVars())
		x.wantMethods(from, mEnv, mApply, mEnv)
		x.wantRecorded(sandboxA, backendA)
	})
	t.Run("with names", func(t *testing.T) {
		x := newLaunchFixture(t)
		x.writeNamed("API_KEY")
		if _, err := x.launch("API_KEY"); err != nil {
			t.Fatal(err)
		}
		forget(x)
		from := x.mark()
		vars, err := x.launch("API_KEY")
		if err != nil {
			t.Fatal(err)
		}
		wantVars(t, vars, launchVars("API_KEY"))
		x.wantMethods(from, mEnv, mApply, mEnv)
		x.wantFetches(x.fetch(true, []string{"API_KEY"}), x.fetch(true, []string{"API_KEY"}))
	})
	t.Run("one repair only", func(t *testing.T) {
		x := newLaunchFixture(t)
		x.writeNamed("API_KEY")
		if _, err := x.launch("API_KEY"); err != nil {
			t.Fatal(err)
		}
		x.fake.FailNext(mEnv, delivery.ErrNotFound)
		x.fake.FailNext(mEnv, delivery.ErrNotFound)
		from := x.mark()
		if _, err := x.launch("API_KEY"); !errors.Is(err, delivery.ErrNotFound) {
			t.Errorf("LaunchEnv = %v, want delivery.ErrNotFound", err)
		}
		x.wantMethods(from, mEnv, mApply, mEnv)
		x.wantFetches(x.fetch(true, []string{"API_KEY"}))
	})
}
