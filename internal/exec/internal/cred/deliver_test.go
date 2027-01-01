package cred

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/credential/delivery"
	"github.com/vislake/speed/pkg/credential/sandbox"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/credfake"
	"github.com/wangzw/deepflow/internal/exec/internal/deliveryfake"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

const (
	sandboxA ids.SandboxID = "sb-a"
	sandboxB ids.SandboxID = "sb-b"
	backendA               = "backend-a"
	backendB               = "backend-b"
	// sentinelValue is the value of every credential in these tests; it must
	// appear in no record, error or log line.
	sentinelValue = "sentinel-value-never-recorded"
	// hostPath stands for a daemon host path in speed's error text.
	hostPath = "/var/lib/speed/daemon/sandboxes/x1"
)

const (
	mPrepare = deliveryfake.MethodPrepare
	mApply   = deliveryfake.MethodApply
	mSync    = deliveryfake.MethodSync
	mStatus  = deliveryfake.MethodStatus
	mForget  = deliveryfake.MethodForget
)

type externalStub struct {
	mu        sync.Mutex
	platforms []port.Platform
	err       error
	calls     int
}

func (e *externalStub) Project(context.Context, ids.ProjectID) (port.Project, error) {
	return port.Project{}, exec.ErrNoSuchProject
}

func (e *externalStub) Platforms(context.Context) ([]port.Platform, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	return slices.Clone(e.platforms), e.err
}

func (e *externalStub) set(ps ...port.Platform) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.platforms = ps
}

func (e *externalStub) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// dirsDeliveries answers Prepare with a directory declaration.
type dirsDeliveries struct{ delivery.Deliveries }

func (dirsDeliveries) Prepare(context.Context, string, delivery.Plan) (delivery.Prepared, error) {
	return delivery.Prepared{Dirs: []delivery.DirDeclaration{{}}}, nil
}

type deliveryFixture struct {
	t          *testing.T
	ctx        context.Context
	creds      *credfake.Fake
	fake       *deliveryfake.Fake
	deliveries delivery.Deliveries
	records    *recordsFake
	external   *externalStub
	clock      *clocktest.Manual
	logs       *logBuffer
	dir        string
	knownHosts string
	agent      string
	d          *Delivery

	// recordsPort, when set, is the Delivery's Records in place of records.
	recordsPort Records
	opts        []Option
}

// newDeliveryFixture has one platform, a known_hosts file and two sandboxes;
// agent names the SSH agent, empty for none.
func newDeliveryFixture(t *testing.T, agent string) *deliveryFixture {
	t.Helper()
	creds := credfake.New()
	dir := t.TempDir()
	x := &deliveryFixture{
		t: t, ctx: tenanttest.Enter(t, context.Background(), tenantA), creds: creds,
		fake: deliveryfake.New(creds.Credentials(), creds.Uses()), records: newRecordsFake(),
		external: &externalStub{}, clock: clocktest.New(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)),
		logs: &logBuffer{}, dir: dir, knownHosts: filepath.Join(dir, "known_hosts"), agent: agent,
	}
	x.writeKnownHosts("github.com ssh-ed25519 AAAAC3Nza\n")
	x.addPlatform("https://github.com")
	x.records.addSandbox(tenantA, sandboxA)
	x.records.addSandbox(tenantA, sandboxB)
	x.rebuild()
	t.Cleanup(x.wantNoValue)
	return x
}

// rebuild makes a new Delivery over the fixture's doubles and options.
func (x *deliveryFixture) rebuild() {
	x.t.Helper()
	deliveries := x.deliveries
	if deliveries == nil {
		deliveries = x.fake.Deliveries()
	}
	var records Records = x.records
	if x.recordsPort != nil {
		records = x.recordsPort
	}
	svc := New(exec.Options{CredentialDir: x.dir, KnownHosts: x.knownHosts, SSHAgent: x.agent},
		x.creds.Credentials(), x.creds.Uses(), x.opts...)
	d, err := NewDelivery(DeliveryConfig{
		Credentials: svc, Deliveries: deliveries, External: x.external, Records: records, Clock: x.clock,
		Logger: slog.New(slog.NewTextHandler(x.logs, nil)), DeliverWait: 3 * time.Second, PollInterval: time.Second,
	})
	if err != nil {
		x.t.Fatal(err)
	}
	x.d = d
}

func (x *deliveryFixture) addStatic(name string, fields ...string) string {
	x.t.Helper()
	values := map[string][]byte{}
	for _, f := range fields {
		values[f] = []byte(sentinelValue)
	}
	c, err := x.creds.Credentials().Create(x.ctx, credential.Spec{Name: name, Kind: "static", Fields: values})
	if err != nil {
		x.t.Fatal(err)
	}
	return c.ID
}

// addPlatform registers a platform with a token credential and returns the
// credential's ID.
func (x *deliveryFixture) addPlatform(address string) string {
	x.t.Helper()
	id := x.addStatic("token "+address, fieldUsername, fieldPassword)
	platforms, _ := x.external.Platforms(x.ctx)
	x.external.set(append(platforms, port.Platform{Address: address, Credential: id, CLI: "gh", TokenEnv: "GH_TOKEN"})...)
	return id
}

func (x *deliveryFixture) signingID() string {
	for _, s := range x.creds.Stored() {
		if s.Credential.Kind == kindSSHAgent {
			return s.Credential.ID
		}
	}
	return ""
}

func (x *deliveryFixture) writeKnownHosts(content string) {
	x.t.Helper()
	if err := os.WriteFile(x.knownHosts, []byte(content), 0o600); err != nil {
		x.t.Fatal(err)
	}
}

type deliverResult struct {
	signer port.SignerCommand
	err    error
}

func (x *deliveryFixture) start(ctx context.Context, sb ids.SandboxID, backend string, kind port.DeliverKind) <-chan deliverResult {
	done := make(chan deliverResult, 1)
	go func() {
		s, err := x.d.Deliver(ctx, sb, backend, kind)
		done <- deliverResult{s, err}
	}()
	return done
}

func (x *deliveryFixture) result(done <-chan deliverResult) deliverResult {
	x.t.Helper()
	select {
	case r := <-done:
		if r.err != nil && strings.Contains(r.err.Error(), sentinelValue) {
			x.t.Errorf("Deliver's error holds a credential value")
		}
		return r
	case <-time.After(10 * time.Second):
		x.t.Fatal("Deliver did not return")
		return deliverResult{}
	}
}

func (x *deliveryFixture) deliver(sb ids.SandboxID, backend string, kind port.DeliverKind) (port.SignerCommand, error) {
	x.t.Helper()
	r := x.result(x.start(x.ctx, sb, backend, kind))
	return r.signer, r.err
}

func (x *deliveryFixture) mark() int { return len(x.fake.Calls()) }

func (x *deliveryFixture) wantMethods(from int, want ...deliveryfake.Method) {
	x.t.Helper()
	var got []deliveryfake.Method
	for _, c := range x.fake.Calls()[from:] {
		got = append(got, c.Method)
	}
	if !slices.Equal(got, want) {
		x.t.Errorf("calls %v, want %v", got, want)
	}
}

func (x *deliveryFixture) applied(backend string) delivery.Plan {
	x.t.Helper()
	p, ok := x.fake.Plan(tenantA, environment(backend))
	if !ok {
		x.t.Fatalf("backend %s has no plan", backend)
	}
	return p
}

// wantRecorded checks that the sandbox's record is the record of the plan
// applied to the backend.
func (x *deliveryFixture) wantRecorded(sb ids.SandboxID, backend string) planRecord {
	x.t.Helper()
	p := x.applied(backend)
	r, ok := decodeRecord(x.records.storedPlan(tenantA, sb))
	if !ok {
		x.t.Fatalf("sandbox %s has no plan record", sb)
	}
	sum := sha256.Sum256([]byte(jsonOf(x.t, p)))
	aliases := map[string]string{}
	for alias, u := range p.Use {
		aliases[alias] = u.Credential
	}
	if r.Digest != hex.EncodeToString(sum[:]) || !maps.Equal(r.Aliases, aliases) {
		x.t.Errorf("record %s is not the record of the plan applied to %s", jsonOf(x.t, r), backend)
	}
	return r
}

func (x *deliveryFixture) waitForTimer() {
	x.t.Helper()
	waitUntil(x.t, "Deliver waits for its next poll", func() bool { return x.clock.Waiters() == 1 })
}

func (x *deliveryFixture) waitForTurns(sb ids.SandboxID, refs int) {
	x.t.Helper()
	waitUntil(x.t, fmt.Sprintf("%d calls hold or wait for the turn of %s", refs, sb), func() bool {
		l := &x.d.turns.locks
		l.mu.Lock()
		defer l.mu.Unlock()
		e := l.held[nameKey{tenant: tenantA, name: string(sb)}]
		return e != nil && e.refs == refs
	})
}

func (x *deliveryFixture) wantNoValue() {
	for _, sb := range []ids.SandboxID{sandboxA, sandboxB} {
		if bytes.Contains(x.records.storedPlan(tenantA, sb), []byte(sentinelValue)) {
			x.t.Errorf("the plan record of %s holds a credential value", sb)
		}
	}
	if strings.Contains(x.logs.String(), sentinelValue) {
		x.t.Error("a log line holds a credential value")
	}
}

func TestNewDeliveryRefusesConfig(t *testing.T) {
	x := newDeliveryFixture(t, "")
	full := func() DeliveryConfig {
		return DeliveryConfig{
			Credentials: x.d.creds, Deliveries: x.fake.Deliveries(), External: x.external, Records: x.records, Clock: x.clock,
		}
	}
	for _, tc := range []struct {
		want   string
		change func(*DeliveryConfig)
	}{
		{"Credentials is nil", func(c *DeliveryConfig) { c.Credentials = nil }},
		{"Deliveries is nil", func(c *DeliveryConfig) { c.Deliveries = nil }},
		{"External is nil", func(c *DeliveryConfig) { c.External = nil }},
		{"Records is nil", func(c *DeliveryConfig) { c.Records = nil }},
		{"Clock is nil", func(c *DeliveryConfig) { c.Clock = nil }},
		{"DeliverWait is negative", func(c *DeliveryConfig) { c.DeliverWait = -time.Second }},
		{"PollInterval is negative", func(c *DeliveryConfig) { c.PollInterval = -time.Second }},
	} {
		c := full()
		tc.change(&c)
		if d, err := NewDelivery(c); d != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("NewDelivery = %v, %v; want an error saying %q", d, err, tc.want)
		}
	}
	_, err := NewDelivery(DeliveryConfig{PollInterval: -1})
	for _, want := range []string{"Credentials", "Deliveries", "External", "Records", "Clock", "PollInterval"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("NewDelivery of an empty configuration = %v; want it to name %s", err, want)
		}
	}
	d, err := NewDelivery(full())
	if err != nil {
		t.Fatal(err)
	}
	if d.wait != 3*time.Minute || d.poll != time.Second || d.logger == nil {
		t.Errorf("zero durations gave wait %v, poll %v, logger %v; want 3m, 1s and a logger", d.wait, d.poll, d.logger)
	}
}

func TestPrepareDeclaresCalls(t *testing.T) {
	for _, tc := range []struct {
		name, agent string
		platforms   bool
	}{
		{"platforms and an SSH agent", "host", true},
		{"no platform and no SSH agent", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := newDeliveryFixture(t, tc.agent)
			if !tc.platforms {
				x.external.set()
			}
			from := x.mark()
			if p, err := x.d.Prepare(x.ctx, sandboxA); err != nil || !p.Calls {
				t.Fatalf("Prepare = %+v, %v; want Calls", p, err)
			}
			x.wantMethods(from, mPrepare)
			if x.records.storedPlan(tenantA, sandboxA) != nil {
				t.Error("Prepare recorded a plan")
			}
		})
	}
	t.Run("a Signing error is returned", func(t *testing.T) {
		x := newDeliveryFixture(t, "host")
		x.creds.FailNext(credfake.MethodList, credential.ErrUpstream)
		if _, err := x.d.Prepare(x.ctx, sandboxA); !errors.Is(err, credential.ErrUpstream) {
			t.Errorf("Prepare = %v, want the Signing error", err)
		}
		x.wantMethods(0)
	})
	t.Run("a Platforms error is returned", func(t *testing.T) {
		x := newDeliveryFixture(t, "host")
		boom := errors.New("external is down")
		x.external.err = boom
		if _, err := x.d.Prepare(x.ctx, sandboxA); !errors.Is(err, boom) {
			t.Errorf("Prepare = %v, want the Platforms error", err)
		}
		x.wantMethods(0)
	})
}

func TestPrepareChecksPlan(t *testing.T) {
	for _, tc := range []struct {
		name, agent string
		setup       func(*deliveryFixture)
	}{
		{"two platforms and $ in known_hosts", "host", func(x *deliveryFixture) {
			x.addPlatform("https://GHE.Example:8443/")
			x.writeKnownHosts("a $b $$c ${d}\n")
		}},
		{"platforms left out", "host", func(x *deliveryFixture) {
			platforms, _ := x.external.Platforms(x.ctx)
			x.external.set(append(platforms, port.Platform{Address: "no-host", Credential: "c1"},
				port.Platform{Address: "https://off.example", Unavailable: "disabled"},
				port.Platform{Address: "https://bad.example", Credential: "bad id"})...)
		}},
		{"no platform", "host", func(x *deliveryFixture) { x.external.set() }},
		{"no SSH agent", "", func(*deliveryFixture) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := newDeliveryFixture(t, tc.agent)
			tc.setup(x)
			from := x.mark()
			if _, err := x.d.Prepare(x.ctx, sandboxA); err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			x.wantMethods(from, mPrepare)
			if c := x.fake.Calls()[from]; c.Environment.Kind != carrierKind {
				t.Errorf("Prepare for kind %q, want %q", c.Environment.Kind, carrierKind)
			}
		})
	}
	t.Run("left-out platforms are logged", func(t *testing.T) {
		x := newDeliveryFixture(t, "")
		x.external.set(port.Platform{Address: "no-host", Credential: "c1"})
		if _, err := x.d.Prepare(x.ctx, sandboxA); err != nil {
			t.Fatal(err)
		}
		if logs := x.logs.String(); !strings.Contains(logs, "address=no-host") || !strings.Contains(logs, "no host") {
			t.Errorf("log %q does not name the platform and its reason", logs)
		}
	})
	t.Run("a refused plan", func(t *testing.T) {
		x := newDeliveryFixture(t, "host")
		x.fake.FailNext(mPrepare, delivery.ErrInvalidPlan)
		if _, err := x.d.Prepare(x.ctx, sandboxA); !errors.Is(err, delivery.ErrInvalidPlan) {
			t.Errorf("Prepare = %v, want delivery.ErrInvalidPlan", err)
		}
	})
	t.Run("directories are refused", func(t *testing.T) {
		x := newDeliveryFixture(t, "host")
		x.deliveries = dirsDeliveries{x.fake.Deliveries()}
		x.rebuild()
		if _, err := x.d.Prepare(x.ctx, sandboxA); err == nil || !strings.Contains(err.Error(), "directories") {
			t.Errorf("Prepare = %v, want an error about directories", err)
		}
	})
}

func TestDeliverCreated(t *testing.T) {
	for _, tc := range []struct {
		name, agent string
		want        []string
	}{
		{"with an SSH agent", "host", []string{scratch + "ssh-sign", "serve"}},
		{"without an SSH agent", "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := newDeliveryFixture(t, tc.agent)
			from := x.mark()
			signer, err := x.deliver(sandboxA, backendA, port.DeliverCreated)
			if err != nil || !slices.Equal(signer.Argv, tc.want) {
				t.Fatalf("Deliver = %v, %v; want %v", signer.Argv, err, tc.want)
			}
			x.wantMethods(from, mApply, mStatus)
			x.wantRecorded(sandboxA, backendA)
		})
	}
	t.Run("a failed Apply records nothing", func(t *testing.T) {
		x := newDeliveryFixture(t, "host")
		x.fake.FailNext(mApply, delivery.ErrBusy)
		if _, err := x.deliver(sandboxA, backendA, port.DeliverCreated); !errors.Is(err, delivery.ErrBusy) {
			t.Errorf("Deliver = %v, want delivery.ErrBusy", err)
		}
		if x.records.storedPlan(tenantA, sandboxA) != nil {
			t.Error("a plan was recorded")
		}
	})
	t.Run("a records error is returned", func(t *testing.T) {
		x := newDeliveryFixture(t, "host")
		x.records.failNext(methodSetPlan, exec.ErrNoSuchSandbox)
		from := x.mark()
		if _, err := x.deliver(sandboxA, backendA, port.DeliverCreated); !errors.Is(err, exec.ErrNoSuchSandbox) {
			t.Errorf("Deliver = %v, want exec.ErrNoSuchSandbox", err)
		}
		x.wantMethods(from, mApply)
	})
	t.Run("a rebuild applies to the new backend", func(t *testing.T) {
		x := newDeliveryFixture(t, "host")
		if _, err := x.deliver(sandboxA, backendA, port.DeliverCreated); err != nil {
			t.Fatal(err)
		}
		from := x.mark()
		if _, err := x.deliver(sandboxA, backendB, port.DeliverCreated); err != nil {
			t.Fatal(err)
		}
		if c := x.fake.Calls()[from]; c.Method != mApply || c.Environment != environment(backendB) {
			t.Errorf("first call %+v, want Apply to %s", c, backendB)
		}
		x.wantRecorded(sandboxA, backendB)
	})
}

func TestDeliverResumed(t *testing.T) {
	created := func(t *testing.T) *deliveryFixture {
		x := newDeliveryFixture(t, "host")
		if _, err := x.deliver(sandboxA, backendA, port.DeliverCreated); err != nil {
			t.Fatal(err)
		}
		return x
	}
	t.Run("nothing changed", func(t *testing.T) {
		x := created(t)
		from := x.mark()
		signer, err := x.deliver(sandboxA, backendA, port.DeliverResumed)
		if err != nil || len(signer.Argv) != 2 {
			t.Fatalf("Deliver = %v, %v", signer.Argv, err)
		}
		x.wantMethods(from, mSync, mStatus)
	})
	for _, tc := range []struct {
		name   string
		change func(*deliveryFixture)
	}{
		{"known_hosts changed", func(x *deliveryFixture) { x.writeKnownHosts("other ssh-ed25519 AAAA\n") }},
		{"a platform was added", func(x *deliveryFixture) { x.addPlatform("https://gitlab.example") }},
		{"the signing credential changed", func(x *deliveryFixture) { x.agent = "other"; x.rebuild() }},
		{"the recorded plan names credentials", func(x *deliveryFixture) {
			platforms, _ := x.external.Platforms(x.ctx)
			knownHosts, _ := os.ReadFile(x.knownHosts)
			b := mustBuild(x.t, planInputs{
				platforms: platforms, signing: x.signingID(), knownHosts: knownHosts,
				named: map[string]string{"API_KEY": x.addStatic("named:API_KEY", ValueField)},
			})
			if err := x.fake.Deliveries().Apply(x.ctx, environment(backendA), b.plan); err != nil {
				x.t.Fatal(err)
			}
			if err := x.records.SetPlan(x.ctx, sandboxA, b.encoded); err != nil {
				x.t.Fatal(err)
			}
		}},
		{"no plan is recorded", func(x *deliveryFixture) { _ = x.records.SetPlan(x.ctx, sandboxA, nil) }},
		{"the record cannot be decoded", func(x *deliveryFixture) { _ = x.records.SetPlan(x.ctx, sandboxA, []byte("{")) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := created(t)
			tc.change(x)
			from := x.mark()
			if _, err := x.deliver(sandboxA, backendA, port.DeliverResumed); err != nil {
				t.Fatal(err)
			}
			x.wantMethods(from, mApply, mSync, mStatus)
			if r := x.wantRecorded(sandboxA, backendA); len(r.Named) != 0 {
				t.Errorf("the record names %v", r.Named)
			}
			if _, ok := envItem(x.applied(backendA), "API_KEY"); ok {
				t.Error("the applied plan still carries a named credential")
			}
		})
	}
	t.Run("the credential module has no plan", func(t *testing.T) {
		x := created(t)
		if err := x.fake.Deliveries().Forget(x.ctx, environment(backendA)); err != nil {
			t.Fatal(err)
		}
		from := x.mark()
		if _, err := x.deliver(sandboxA, backendA, port.DeliverResumed); err != nil {
			t.Fatal(err)
		}
		x.wantMethods(from, mSync, mStatus, mApply, mStatus)
		x.wantRecorded(sandboxA, backendA)
	})
	t.Run("the status has no plan", func(t *testing.T) {
		x := created(t)
		x.fake.FailNext(mStatus, delivery.ErrNotFound)
		from := x.mark()
		if _, err := x.deliver(sandboxA, backendA, port.DeliverResumed); err != nil {
			t.Fatal(err)
		}
		x.wantMethods(from, mSync, mStatus, mApply, mStatus)
	})
	t.Run("one repair only", func(t *testing.T) {
		x := created(t)
		x.fake.FailNext(mStatus, delivery.ErrNotFound)
		x.fake.FailNext(mStatus, delivery.ErrNotFound)
		from := x.mark()
		if _, err := x.deliver(sandboxA, backendA, port.DeliverResumed); !errors.Is(err, delivery.ErrNotFound) {
			t.Errorf("Deliver = %v, want delivery.ErrNotFound", err)
		}
		x.wantMethods(from, mSync, mStatus, mApply, mStatus)
	})
	t.Run("a records error is returned", func(t *testing.T) {
		x := created(t)
		x.records.failNext(methodPlan, exec.ErrNoSuchSandbox)
		from := x.mark()
		if _, err := x.deliver(sandboxA, backendA, port.DeliverResumed); !errors.Is(err, exec.ErrNoSuchSandbox) {
			t.Errorf("Deliver = %v, want exec.ErrNoSuchSandbox", err)
		}
		x.wantMethods(from)
	})
}

func TestDeliverWaits(t *testing.T) {
	t.Run("returns once everything is delivered", func(t *testing.T) {
		x := newDeliveryFixture(t, "host")
		x.addPlatform("https://ghe.example")
		from := x.mark()
		if _, err := x.deliver(sandboxA, backendA, port.DeliverCreated); err != nil {
			t.Fatal(err)
		}
		x.wantMethods(from, mApply, mStatus)
	})
	t.Run("a disabled token's helpers are not waited for", func(t *testing.T) {
		x := newDeliveryFixture(t, "host")
		platforms, _ := x.external.Platforms(x.ctx)
		if err := x.creds.Credentials().Disable(x.ctx, platforms[0].Credential); err != nil {
			t.Fatal(err)
		}
		from := x.mark()
		if _, err := x.deliver(sandboxA, backendA, port.DeliverCreated); err != nil {
			t.Fatal(err)
		}
		x.wantMethods(from, mApply, mStatus)
		st, err := x.fake.Deliveries().Status(x.ctx, environment(backendA))
		if err != nil {
			t.Fatal(err)
		}
		for _, it := range st.Items {
			if it.Item.Helper != nil && it.Item.Helper.Protocol != protocolSSHAgent &&
				(it.Delivered || it.Reason != string(credential.ReasonDisabled)) {
				t.Errorf("helper %s: delivered %v, reason %q; want undelivered, disabled", it.Item.Helper.Path,
					it.Delivered, it.Reason)
			}
		}
	})
	for _, tc := range []struct{ path, reason string }{
		{scratch + "token/github.com/helper", "write-failed"},
		{scratch + "git-credential", "unsupported"},
		{scratch + "token/github.com/helper", string(credential.ReasonPending)},
		{scratch + "known_hosts", ""},
	} {
		t.Run(fmt.Sprintf("waits on %s with reason %q", tc.path, tc.reason), func(t *testing.T) {
			x := newDeliveryFixture(t, "host")
			x.fake.HoldUndelivered(tenantA, environment(backendA), tc.path, tc.reason)
			from := x.mark()
			done := x.start(x.ctx, sandboxA, backendA, port.DeliverCreated)
			x.waitForTimer()
			x.clock.Advance(time.Second)
			x.waitForTimer()
			select {
			case r := <-done:
				t.Fatalf("Deliver returned %v while %s was undelivered", r.err, tc.path)
			default:
			}
			x.fake.ReleaseHeld(tenantA, environment(backendA), tc.path)
			x.clock.Advance(time.Second)
			if r := x.result(done); r.err != nil {
				t.Fatal(r.err)
			}
			x.wantMethods(from, mApply, mStatus, mStatus, mStatus)
		})
	}
}

func TestDeliverWaitEnds(t *testing.T) {
	t.Run("names what is left", func(t *testing.T) {
		x := newDeliveryFixture(t, "host")
		x.fake.HoldUndelivered(tenantA, environment(backendA), scratch+"known_hosts", "write-failed")
		x.fake.HoldUndelivered(tenantA, environment(backendA), scratch+"git-credential", "")
		from := x.mark()
		done := x.start(x.ctx, sandboxA, backendA, port.DeliverCreated)
		for range 3 {
			x.waitForTimer()
			x.clock.Advance(time.Second)
		}
		r := x.result(done)
		for _, want := range []string{scratch + "known_hosts (write-failed)", scratch + "git-credential (no reason given)", "3s"} {
			if r.err == nil || !strings.Contains(r.err.Error(), want) {
				t.Errorf("Deliver = %v; want it to say %q", r.err, want)
			}
		}
		if errors.Is(r.err, exec.ErrBackendUnavailable) || r.signer.Argv != nil {
			t.Errorf("Deliver = %v, %v; want no signer and not exec.ErrBackendUnavailable", r.signer.Argv, r.err)
		}
		x.wantMethods(from, mApply, mStatus, mStatus, mStatus, mStatus)
	})
	t.Run("ends with its context", func(t *testing.T) {
		x := newDeliveryFixture(t, "host")
		x.fake.HoldUndelivered(tenantA, environment(backendA), scratch+"known_hosts", "write-failed")
		ctx, cancel := context.WithCancel(x.ctx)
		done := x.start(ctx, sandboxA, backendA, port.DeliverCreated)
		x.waitForTimer()
		cancel()
		if r := x.result(done); !errors.Is(r.err, context.Canceled) {
			t.Errorf("Deliver = %v, want context.Canceled", r.err)
		}
		if n := x.clock.Waiters(); n != 0 {
			t.Errorf("%d timers left armed", n)
		}
	})
}

func TestDeliverTurns(t *testing.T) {
	x := newDeliveryFixture(t, "host")
	release := make(chan struct{})
	entered := x.fake.BlockNext(mApply, release)
	first := x.start(x.ctx, sandboxA, backendA, port.DeliverCreated)
	<-entered
	credCalls, fakeCalls, platformCalls := len(x.creds.Calls()), x.mark(), x.external.count()
	second := x.start(x.ctx, sandboxA, backendA, port.DeliverResumed)
	x.waitForTurns(sandboxA, 2)
	ctx, cancel := context.WithCancel(x.ctx)
	third := x.start(ctx, sandboxA, backendA, port.DeliverResumed)
	x.waitForTurns(sandboxA, 3)
	cancel()
	if r := x.result(third); !errors.Is(r.err, context.Canceled) {
		t.Errorf("the cancelled waiting call = %v, want context.Canceled", r.err)
	}
	if len(x.creds.Calls()) != credCalls || x.mark() != fakeCalls || x.external.count() != platformCalls {
		t.Error("a call waiting for its turn did some of its work")
	}
	if r := x.result(x.start(x.ctx, sandboxB, backendB, port.DeliverCreated)); r.err != nil {
		t.Fatalf("another sandbox: %v", r.err)
	}
	from := x.mark()
	close(release)
	for _, done := range []<-chan deliverResult{first, second} {
		if r := x.result(done); r.err != nil {
			t.Fatal(r.err)
		}
	}
	x.wantMethods(from, mStatus, mSync, mStatus)
}

func TestDeliverKnownHosts(t *testing.T) {
	oneMiB := strings.Repeat("a", maxKnownHosts)
	for _, tc := range []struct {
		name  string
		setup func(*deliveryFixture)
		want  string
	}{
		{"a missing file gives an empty file", func(x *deliveryFixture) { _ = os.Remove(x.knownHosts) }, ""},
		{"an empty path gives an empty file", func(x *deliveryFixture) { x.knownHosts = ""; x.rebuild() }, ""},
		{"a symbolic link is followed", func(x *deliveryFixture) {
			target := filepath.Join(x.dir, "target")
			if err := os.WriteFile(target, []byte("linked\n"), 0o600); err != nil {
				x.t.Fatal(err)
			}
			_ = os.Remove(x.knownHosts)
			if err := os.Symlink(target, x.knownHosts); err != nil {
				x.t.Fatal(err)
			}
		}, "linked\n"},
		{"1 MiB is read", func(x *deliveryFixture) { x.writeKnownHosts(oneMiB) }, oneMiB},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := newDeliveryFixture(t, "")
			tc.setup(x)
			if _, err := x.d.Prepare(x.ctx, sandboxA); err != nil {
				t.Fatal(err)
			}
			if _, err := x.deliver(sandboxA, backendA, port.DeliverCreated); err != nil {
				t.Fatal(err)
			}
			for _, it := range x.applied(backendA).Items {
				if it.File != nil && it.File.Path == scratch+"known_hosts" && it.Value != tc.want {
					t.Errorf("known_hosts has %d bytes, want %d", len(it.Value), len(tc.want))
				}
			}
		})
	}
	for _, tc := range []struct {
		name  string
		setup func(*deliveryFixture)
		cause error
	}{
		{"a file over 1 MiB", func(x *deliveryFixture) { x.writeKnownHosts(oneMiB + "a") }, errKnownHostsTooLarge},
		{"an unreadable file", func(x *deliveryFixture) {
			_ = os.Remove(x.knownHosts)
			if err := os.Mkdir(x.knownHosts, 0o700); err != nil {
				x.t.Fatal(err)
			}
		}, syscall.EISDIR},
	} {
		t.Run(tc.name+" fails", func(t *testing.T) {
			x := newDeliveryFixture(t, "")
			tc.setup(x)
			from := x.mark()
			_, prepareErr := x.d.Prepare(x.ctx, sandboxA)
			_, deliverErr := x.deliver(sandboxA, backendA, port.DeliverCreated)
			for what, err := range map[string]error{"Prepare": prepareErr, "Deliver": deliverErr} {
				switch {
				case err == nil:
					t.Errorf("%s succeeded", what)
				case strings.Contains(err.Error(), x.knownHosts):
					t.Errorf("%s error names the known_hosts path: %v", what, err)
				case !errors.Is(err, tc.cause):
					t.Errorf("%s error = %v, want cause %v", what, err, tc.cause)
				}
			}
			if strings.Contains(x.logs.String(), x.knownHosts) {
				t.Error("a log line names the known_hosts path")
			}
			x.wantMethods(from)
		})
	}
}

func TestDeliveryErrorsOwnText(t *testing.T) {
	leak := "open " + hostPath + "/plan: permission denied"
	prepare := func(x *deliveryFixture) error { _, err := x.d.Prepare(x.ctx, sandboxA); return err }
	created := func(x *deliveryFixture) error {
		_, err := x.deliver(sandboxA, backendA, port.DeliverCreated)
		return err
	}
	for _, tc := range []struct {
		name  string
		setup func(*deliveryFixture)
		call  func(*deliveryFixture) error
		class error
	}{
		{
			"Prepare", func(x *deliveryFixture) {
				x.fake.FailNext(mPrepare, fmt.Errorf("%w: %s", delivery.ErrInvalidPlan, leak))
			},
			prepare, delivery.ErrInvalidPlan,
		},
		{
			"Apply", func(x *deliveryFixture) { x.fake.FailNext(mApply, fmt.Errorf("%w: %s", delivery.ErrBusy, leak)) },
			created, delivery.ErrBusy,
		},
		{"Sync", func(x *deliveryFixture) {
			if err := created(x); err != nil {
				x.t.Fatal(err)
			}
			x.fake.FailNext(mSync, fmt.Errorf("%w: %s", delivery.ErrGone, leak))
		}, func(x *deliveryFixture) error {
			_, err := x.deliver(sandboxA, backendA, port.DeliverResumed)
			return err
		}, delivery.ErrGone},
		{
			"Status", func(x *deliveryFixture) { x.fake.FailNext(mStatus, fmt.Errorf("%w: %s", delivery.ErrNotRunning, leak)) },
			created, delivery.ErrNotRunning,
		},
		{
			"Forget", func(x *deliveryFixture) { x.fake.FailNext(mForget, errors.New(leak)) },
			func(x *deliveryFixture) error { return x.d.Forget(x.ctx, backendA) }, nil,
		},
		{"Signing", func(x *deliveryFixture) {
			x.creds.FailNext(credfake.MethodList, fmt.Errorf("%w: %s", credential.ErrUpstream, leak))
		}, prepare, credential.ErrUpstream},
		{
			"a context error", func(x *deliveryFixture) {
				x.fake.FailNext(mApply, fmt.Errorf("%s: %w", leak, context.DeadlineExceeded))
			},
			created, context.DeadlineExceeded,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := newDeliveryFixture(t, "host")
			tc.setup(x)
			err := tc.call(x)
			if err == nil {
				t.Fatal("no error")
			}
			if strings.Contains(err.Error(), hostPath) || strings.Contains(x.logs.String(), hostPath) {
				t.Errorf("speed's text leaked: error %q, log %q", err, x.logs.String())
			}
			if tc.class != nil && !errors.Is(err, tc.class) {
				t.Errorf("error %v does not match %v", err, tc.class)
			}
			for _, class := range speedClasses {
				if tc.class == nil && errors.Is(err, class) {
					t.Errorf("error %v matches %v", err, class)
				}
			}
			if errors.Is(err, exec.ErrBackendUnavailable) {
				t.Errorf("error %v matches exec.ErrBackendUnavailable", err)
			}
		})
	}
}

func TestDeliveryNeedsTenant(t *testing.T) {
	x := newDeliveryFixture(t, "host")
	credCalls, platformCalls := len(x.creds.Calls()), x.external.count()
	ctx := context.Background()
	for name, call := range map[string]func() error{
		"Prepare": func() error { _, err := x.d.Prepare(ctx, sandboxA); return err },
		"Deliver": func() error { _, err := x.d.Deliver(ctx, sandboxA, backendA, port.DeliverCreated); return err },
		"Forget":  func() error { return x.d.Forget(ctx, backendA) },
	} {
		if err := call(); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s = %v, want tenant.ErrNoTenantInContext", name, err)
		}
	}
	if x.mark() != 0 || len(x.creds.Calls()) != credCalls || x.external.count() != platformCalls ||
		x.records.storedPlan(tenantA, sandboxA) != nil {
		t.Error("a call without a tenant reached a dependency")
	}
}

func TestCarrierKind(t *testing.T) {
	if carrierKind != sandbox.Kind {
		t.Fatalf("carrier kind %q, speed's sandbox carrier is %q", carrierKind, sandbox.Kind)
	}
	x := newDeliveryFixture(t, "host")
	if _, err := x.d.Prepare(x.ctx, sandboxA); err != nil {
		t.Fatal(err)
	}
	if _, err := x.deliver(sandboxA, backendA, port.DeliverCreated); err != nil {
		t.Fatal(err)
	}
	if err := x.d.Forget(x.ctx, backendA); err != nil {
		t.Fatal(err)
	}
	for _, c := range x.fake.Calls() {
		if c.Environment.Kind != sandbox.Kind {
			t.Errorf("%s for kind %q", c.Method, c.Environment.Kind)
		}
	}
}

func TestForget(t *testing.T) {
	x := newDeliveryFixture(t, "host")
	if _, err := x.deliver(sandboxA, backendA, port.DeliverCreated); err != nil {
		t.Fatal(err)
	}
	from := x.mark()
	if err := x.d.Forget(x.ctx, backendA); err != nil {
		t.Fatal(err)
	}
	if calls := x.fake.Calls()[from:]; len(calls) != 1 || calls[0].Method != mForget ||
		calls[0].Environment != environment(backendA) {
		t.Errorf("calls %+v, want one Forget of %s", calls, backendA)
	}
	if _, ok := x.fake.Plan(tenantA, environment(backendA)); ok {
		t.Error("the plan is still there")
	}
	for _, h := range x.creds.Holdings() {
		if h.Holder == environment(backendA) {
			t.Error("the backend still holds its credentials")
		}
	}
	x.fake.FailNext(mForget, fmt.Errorf("%w: %s", delivery.ErrBusy, hostPath))
	if err := x.d.Forget(x.ctx, backendA); !errors.Is(err, delivery.ErrBusy) || strings.Contains(err.Error(), hostPath) {
		t.Errorf("Forget = %v, want delivery.ErrBusy without speed's text", err)
	}
}

func TestDeliverLogsWrapperOnlyLeftOut(t *testing.T) {
	x := newDeliveryFixture(t, "")
	x.external.set()
	x.addPlatform("https://a.example")
	x.addPlatform("https://b.example")
	x.addPlatform("no-host")
	if _, err := x.d.Prepare(x.ctx, sandboxA); err != nil {
		t.Fatal(err)
	}
	var wrapperOnly, leftOut []string
	for _, line := range strings.Split(x.logs.String(), "\n") {
		switch {
		case strings.Contains(line, "CLI wrapper configuration only"):
			wrapperOnly = append(wrapperOnly, line)
		case strings.Contains(line, "left out of the delivery plan"):
			leftOut = append(leftOut, line)
		}
	}
	if len(wrapperOnly) != 1 || !strings.Contains(wrapperOnly[0], "address=https://b.example") ||
		strings.Contains(wrapperOnly[0], "left out of the delivery plan") {
		t.Errorf("wrapper-only records %q, want one for https://b.example", wrapperOnly)
	}
	if len(leftOut) != 1 || !strings.Contains(leftOut[0], "address=no-host") {
		t.Errorf("left-out records %q, want one for no-host", leftOut)
	}
}
