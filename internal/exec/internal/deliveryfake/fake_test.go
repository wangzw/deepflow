package deliveryfake

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/credential/delivery"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/exec/internal/credfake"
)

const (
	dir          = "/.speed-scratch/deepflow/"
	secretToken  = "tok-secret-1234"
	secretNamed  = "named-secret-5678"
	tenantA      = tenant.ID("tenant-a")
	tenantB      = tenant.ID("tenant-b")
	sandboxEnvID = "sbx-1"
)

var env = delivery.Environment{Kind: "sandbox", ID: sandboxEnvID}

type fixture struct {
	t       *testing.T
	ctx     context.Context
	creds   *credfake.Fake
	fake    *Fake
	d       delivery.Deliveries
	token   string
	signing string
	named   string
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx := tenanttest.Enter(t, context.Background(), tenantA)
	cf := credfake.New()
	fx := &fixture{t: t, ctx: ctx, creds: cf, fake: New(cf.Credentials(), cf.Uses())}
	fx.d = fx.fake.Deliveries()
	fx.token = fx.create(credential.Spec{Name: "token", Kind: "static", Fields: map[string][]byte{
		"username": []byte("oauth"), "password": []byte(secretToken),
	}})
	fx.signing = fx.create(credential.Spec{Name: "sign", Kind: "ssh-agent", Fields: map[string][]byte{"agent": []byte("a")}})
	fx.named = fx.create(credential.Spec{Name: "named", Kind: "static", Fields: map[string][]byte{"value": []byte(secretNamed)}})
	return fx
}

func (fx *fixture) create(s credential.Spec) string {
	fx.t.Helper()
	c, err := fx.creds.Credentials().Create(fx.ctx, s)
	if err != nil {
		fx.t.Fatalf("Create %s: %v", s.Name, err)
	}
	return c.ID
}

// plan is shaped like the plan of a sandbox with one platform, a signing
// credential and one named credential.
func (fx *fixture) plan() delivery.Plan {
	return delivery.Plan{
		Use: map[string]credential.Use{
			"token-" + fx.token:     {Credential: fx.token},
			"signing-" + fx.signing: {Credential: fx.signing},
			"named-NAME":            {Credential: fx.named},
		},
		Items: []delivery.Item{
			{Helper: &delivery.HelperTarget{Path: dir + "git-credential", Protocol: "git-credential", Routes: []delivery.Route{{
				Host:  "ghe.example:8443",
				Slots: map[string]string{"username": "${token-" + fx.token + ".username}", "password": "${token-" + fx.token + ".password}"},
			}}}},
			{Helper: &delivery.HelperTarget{Path: dir + "token/ghe.example:8443/helper", Protocol: "plain", Routes: []delivery.Route{{
				Slots: map[string]string{"value": "${token-" + fx.token + ".password}"},
			}}}},
			{Helper: &delivery.HelperTarget{Path: dir + "ssh-sign", Protocol: "ssh-agent", Socket: dir + "ssh.sock", Routes: []delivery.Route{{
				Slots: map[string]string{"key": "${signing-" + fx.signing + ".key}"},
			}}}},
			{File: &delivery.FileTarget{Path: dir + "known_hosts"}, Value: "host $$1 key\n"},
			{Env: "GIT_CONFIG_COUNT", Value: "2"},
			{Env: "GIT_CONFIG_KEY_0", Value: "credential.helper"},
			{Env: "SSH_AUTH_SOCK", Value: "${socket(" + dir + "ssh-sign)}"},
			{Env: "NAME", Value: "${named-NAME.value}"},
		},
	}
}

func isInvalid(err error) bool { return errors.Is(err, delivery.ErrInvalidPlan) }

func TestFakePrepareChecksPlans(t *testing.T) {
	fx := newFixture(t)
	prep, err := fx.d.Prepare(fx.ctx, env.Kind, fx.plan())
	if err != nil || !prep.Helper {
		t.Fatalf("Prepare of a plan shaped like the delivery plan: %+v, %v", prep, err)
	}
	if _, ok := fx.fake.Plan(tenantA, env); ok {
		t.Fatal("Prepare recorded a plan")
	}
	if prep, err = fx.d.Prepare(fx.ctx, env.Kind, delivery.Plan{}); err != nil || prep.Helper {
		t.Fatalf("Prepare of an empty plan: %+v, %v", prep, err)
	}

	gitItem := func(p *delivery.Plan) *delivery.HelperTarget { return p.Items[0].Helper }
	agentItem := func(p *delivery.Plan) *delivery.HelperTarget { return p.Items[2].Helper }
	cases := []struct {
		name   string
		mutate func(p *delivery.Plan)
	}{
		{"no target", func(p *delivery.Plan) { p.Items = append(p.Items, delivery.Item{Value: "x"}) }},
		{"two targets", func(p *delivery.Plan) {
			p.Items = append(p.Items, delivery.Item{Env: "X", File: &delivery.FileTarget{Path: dir + "x"}})
		}},
		{"duplicate variable", func(p *delivery.Plan) { p.Items = append(p.Items, delivery.Item{Env: "NAME", Value: "y"}) }},
		{"variable with equals", func(p *delivery.Plan) { p.Items = append(p.Items, delivery.Item{Env: "A=B", Value: "y"}) }},
		{"relative file path", func(p *delivery.Plan) { p.Items[3].File.Path = "known_hosts" }},
		{"relative helper path", func(p *delivery.Plan) { gitItem(p).Path = "git-credential" }},
		{"same path twice", func(p *delivery.Plan) { p.Items[3].File.Path = dir + "git-credential" }},
		{"file on helper conf", func(p *delivery.Plan) { p.Items[3].File.Path = dir + "git-credential.conf" }},
		{"socket on a path", func(p *delivery.Plan) { agentItem(p).Socket = dir + "known_hosts" }},
		{"unknown protocol", func(p *delivery.Plan) { gitItem(p).Protocol = "docker-credential" }},
		{"unknown slot", func(p *delivery.Plan) { gitItem(p).Routes[0].Slots["value"] = "x" }},
		{"socket on a plain helper", func(p *delivery.Plan) { p.Items[1].Helper.Socket = dir + "s" }},
		{"agent without socket", func(p *delivery.Plan) { agentItem(p).Socket = "" }},
		{"agent relative socket", func(p *delivery.Plan) { agentItem(p).Socket = "ssh.sock" }},
		{"agent long socket", func(p *delivery.Plan) { agentItem(p).Socket = "/" + strings.Repeat("s", 100) }},
		{"agent without route", func(p *delivery.Plan) { agentItem(p).Routes = nil }},
		{"agent route without key", func(p *delivery.Plan) { agentItem(p).Routes[0].Slots = map[string]string{} }},
		{"key slot with text", func(p *delivery.Plan) { agentItem(p).Routes[0].Slots["key"] += "x" }},
		{"key slot of a static credential", func(p *delivery.Plan) {
			agentItem(p).Routes[0].Slots["key"] = "${token-" + fx.token + ".key}"
		}},
		{"alias not in use", func(p *delivery.Plan) { p.Items[4].Value = "${missing.value}" }},
		{"signing alias in a value", func(p *delivery.Plan) { p.Items[4].Value = "${signing-" + fx.signing + ".key}" }},
		{"lone dollar", func(p *delivery.Plan) { p.Items[3].Value = "price $" }},
		{"dollar letter", func(p *delivery.Plan) { p.Items[3].Value = "$x" }},
		{"unterminated reference", func(p *delivery.Plan) { p.Items[3].Value = "${named-NAME.value" }},
		{"unknown function", func(p *delivery.Plan) { p.Items[3].Value = "${base64(x)}" }},
		{"reference without field", func(p *delivery.Plan) { p.Items[3].Value = "${named-NAME}" }},
		{"socket of nothing", func(p *delivery.Plan) { p.Items[6].Value = "${socket(" + dir + "other)}" }},
		{"socket of a plain helper", func(p *delivery.Plan) { p.Items[6].Value = "${socket(" + dir + "git-credential)}" }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := fx.plan()
			c.mutate(&p)
			_, perr := fx.d.Prepare(fx.ctx, env.Kind, p)
			if !isInvalid(perr) {
				t.Fatalf("Prepare: got %v, want delivery.ErrInvalidPlan", perr)
			}
			for _, v := range []string{secretToken, secretNamed} {
				if strings.Contains(perr.Error(), v) {
					t.Fatal("the error holds a credential value")
				}
			}
		})
	}

	p := fx.plan()
	p.Items[3].Value = "$$ and $$$$"
	if _, err = fx.d.Prepare(fx.ctx, env.Kind, p); err != nil {
		t.Fatalf("Prepare with escaped dollars: %v", err)
	}
	if _, err = fx.d.Prepare(fx.ctx, "", fx.plan()); !errors.Is(err, delivery.ErrUnsupported) {
		t.Fatalf("Prepare without a carrier kind: got %v, want ErrUnsupported", err)
	}
	if _, err = fx.d.Prepare(context.Background(), env.Kind, fx.plan()); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Fatalf("Prepare without a tenant: got %v", err)
	}
	if err = fx.d.Apply(fx.ctx, env, func() delivery.Plan { q := fx.plan(); q.Items[3].Value = "$x"; return q }()); !isInvalid(err) {
		t.Fatalf("Apply of an invalid plan: got %v", err)
	}
	if h := fx.creds.Holdings(); len(h) != 0 {
		t.Fatalf("Apply of an invalid plan held uses: %+v", h)
	}
}

func TestFakeApplyHoldsUses(t *testing.T) {
	fx := newFixture(t)
	p := fx.plan()
	if err := fx.d.Apply(fx.ctx, env, p); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	holds := fx.creds.Holdings()
	if len(holds) != 1 || holds[0].Holder != env || holds[0].Tenant != tenantA || len(holds[0].Uses) != 3 {
		t.Fatalf("holdings after Apply: %+v", holds)
	}
	got, ok := fx.fake.Plan(tenantA, env)
	if !ok || len(got.Items) != len(p.Items) || got.Items[3].Value != p.Items[3].Value {
		t.Fatalf("stored plan: %+v, %v", got, ok)
	}
	got.Items[3].Value = "changed"
	got.Items[0].Helper.Routes[0].Host = "changed"
	if again, _ := fx.fake.Plan(tenantA, env); again.Items[3].Value != p.Items[3].Value ||
		again.Items[0].Helper.Routes[0].Host != "ghe.example:8443" {
		t.Fatal("Plan returned the stored plan, not a copy")
	}

	p.Use = map[string]credential.Use{"token-" + fx.token: {Credential: fx.token}}
	p.Items = []delivery.Item{{Env: "A", Value: "${token-" + fx.token + ".password}"}}
	if err := fx.d.Apply(fx.ctx, env, p); err != nil {
		t.Fatalf("second Apply: %v", err)
	}
	if h := fx.creds.Holdings(); len(h) != 1 || len(h[0].Uses) != 1 {
		t.Fatalf("Apply did not replace the uses: %+v", h)
	}
	if cur, _ := fx.fake.Plan(tenantA, env); len(cur.Items) != 1 {
		t.Fatalf("Apply did not replace the plan: %+v", cur)
	}

	p.Use["gone"] = credential.Use{Credential: "no-such-credential"}
	if err := fx.d.Apply(fx.ctx, env, p); !errors.Is(err, credential.ErrInvalidUse) {
		t.Fatalf("Apply naming a missing credential: got %v, want ErrInvalidUse", err)
	}

	other := tenanttest.Enter(t, context.Background(), tenantB)
	if _, err := fx.d.Env(other, env); !errors.Is(err, delivery.ErrNotFound) {
		t.Fatalf("Env of another tenant: got %v, want ErrNotFound", err)
	}
	if err := fx.d.Apply(context.Background(), env, p); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Fatalf("Apply without a tenant: got %v", err)
	}
}

func TestFakeEnvRendersAndLists(t *testing.T) {
	fx := newFixture(t)
	p := fx.plan()
	p.Items = append(p.Items, delivery.Item{Env: "FROM_TEXT", Value: "a$$b ${named-NAME.value}"})
	if _, err := fx.d.Env(fx.ctx, env); !errors.Is(err, delivery.ErrNotFound) {
		t.Fatalf("Env without a plan: got %v, want ErrNotFound", err)
	}
	if err := fx.d.Apply(fx.ctx, env, p); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	res, err := fx.d.Env(fx.ctx, env)
	if err != nil || len(res.Missing) != 0 {
		t.Fatalf("Env: %+v, %v", res, err)
	}
	if res.Env["GIT_CONFIG_COUNT"] != "2" || res.Env["SSH_AUTH_SOCK"] != dir+"ssh.sock" ||
		res.Env["NAME"] != secretNamed || res.Env["FROM_TEXT"] != "a$b "+secretNamed || len(res.Env) != 5 {
		t.Fatal("Env rendered the wrong variables")
	}

	if err = fx.creds.Credentials().Disable(fx.ctx, fx.named); err != nil {
		t.Fatal(err)
	}
	res, err = fx.d.Env(fx.ctx, env)
	if err != nil {
		t.Fatalf("Env with a disabled credential: %v", err)
	}
	want := []delivery.MissingEnv{{Name: "FROM_TEXT", Reason: "disabled"}, {Name: "NAME", Reason: "disabled"}}
	if !slices.Equal(res.Missing, want) {
		t.Fatalf("Missing: got %+v, want %+v", res.Missing, want)
	}
	if res.Env["GIT_CONFIG_COUNT"] != "2" || res.Env["SSH_AUTH_SOCK"] == "" || len(res.Env) != 3 {
		t.Fatalf("Env without aliases: %v", slices.Sorted(maps.Keys(res.Env)))
	}

	if err = fx.creds.Credentials().Delete(fx.ctx, fx.named, credential.DeleteOptions{Force: true}); err != nil {
		t.Fatal(err)
	}
	if res, err = fx.d.Env(fx.ctx, env); err != nil || res.Missing[1].Reason != "deleted" {
		t.Fatalf("Env with a deleted credential: %+v, %v", res.Missing, err)
	}
}

func statusOf(t *testing.T, fx *fixture, path string) delivery.ItemStatus {
	t.Helper()
	st, err := fx.d.Status(fx.ctx, env)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	for _, it := range st.Items {
		if (path != "" && itemPath(it.Item) == path) || (path == "" && it.Item.Env == "NAME") {
			return it
		}
	}
	t.Fatalf("Status has no item %q", path)
	return delivery.ItemStatus{}
}

func TestFakeSyncWithoutPlanIsNil(t *testing.T) {
	fx := newFixture(t)
	if err := fx.d.Sync(fx.ctx, env); err != nil {
		t.Fatalf("Sync without a plan: got %v, want nil", err)
	}
	if _, ok := fx.fake.Plan(tenantA, env); ok {
		t.Fatal("Sync created a plan")
	}
	if c := fx.fake.Calls(); len(c) != 1 || c[0].Method != MethodSync {
		t.Fatalf("calls: %+v, want one Sync", c)
	}
}

func TestFakeStatusFollowsValues(t *testing.T) {
	fx := newFixture(t)
	if _, err := fx.d.Status(fx.ctx, env); !errors.Is(err, delivery.ErrNotFound) {
		t.Fatalf("Status without a plan: got %v", err)
	}
	if err := fx.d.Apply(fx.ctx, env, fx.plan()); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{dir + "git-credential", dir + "token/ghe.example:8443/helper", dir + "ssh-sign", dir + "known_hosts", ""} {
		if st := statusOf(t, fx, path); !st.Delivered || st.Reason != "" {
			t.Fatalf("item %q before disabling: %+v", path, st)
		}
	}
	if st := statusOf(t, fx, ""); st.Versions["named-NAME"] != 1 {
		t.Fatalf("variable versions: %+v", st.Versions)
	}

	for _, id := range []string{fx.token, fx.named, fx.signing} {
		if err := fx.creds.Credentials().Disable(fx.ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{dir + "git-credential", dir + "token/ghe.example:8443/helper"} {
		if st := statusOf(t, fx, path); st.Delivered || st.Reason != "disabled" {
			t.Fatalf("plain helper %q of a disabled credential: %+v", path, st)
		}
	}
	if st := statusOf(t, fx, dir+"ssh-sign"); !st.Delivered {
		t.Fatalf("ssh-agent helper of a disabled credential: %+v", st)
	}
	if st := statusOf(t, fx, dir+"known_hosts"); !st.Delivered {
		t.Fatalf("file: %+v", st)
	}
	if st := statusOf(t, fx, ""); st.Delivered || st.Reason != "disabled" {
		t.Fatalf("variable of a disabled credential: %+v", st)
	}
}

func TestFakeForgetReleases(t *testing.T) {
	fx := newFixture(t)
	if err := fx.d.Forget(fx.ctx, env); err != nil {
		t.Fatalf("Forget without a plan: %v", err)
	}
	if err := fx.d.Apply(fx.ctx, env, fx.plan()); err != nil {
		t.Fatal(err)
	}
	fx.fake.HoldUndelivered(tenantA, env, dir+"known_hosts", "pending")
	if err := fx.d.Forget(fx.ctx, env); err != nil {
		t.Fatalf("Forget: %v", err)
	}
	if h := fx.creds.Holdings(); len(h) != 0 {
		t.Fatalf("Forget left holdings: %+v", h)
	}
	if _, ok := fx.fake.Plan(tenantA, env); ok {
		t.Fatal("Forget left the plan")
	}
	for _, f := range []func() error{
		func() error { _, err := fx.d.Env(fx.ctx, env); return err },
		func() error { _, err := fx.d.Status(fx.ctx, env); return err },
	} {
		if err := f(); !errors.Is(err, delivery.ErrNotFound) {
			t.Fatalf("call after Forget: got %v, want ErrNotFound", err)
		}
		if err := fx.d.Sync(fx.ctx, env); err != nil {
			t.Fatalf("Sync after Forget: got %v, want nil", err)
		}
	}
	if err := fx.d.Apply(fx.ctx, env, fx.plan()); err != nil {
		t.Fatal(err)
	}
	if st := statusOf(t, fx, dir+"known_hosts"); !st.Delivered {
		t.Fatalf("a hold survived Forget: %+v", st)
	}
}

func TestFakeControls(t *testing.T) {
	fx := newFixture(t)
	if err := fx.d.Apply(fx.ctx, env, fx.plan()); err != nil {
		t.Fatal(err)
	}

	fx.fake.HoldUndelivered(tenantA, env, dir+"known_hosts", "pending")
	if st := statusOf(t, fx, dir+"known_hosts"); st.Delivered || st.Reason != "pending" {
		t.Fatalf("held file: %+v", st)
	}
	fx.fake.ReleaseHeld(tenantA, env, dir+"known_hosts")
	if st := statusOf(t, fx, dir+"known_hosts"); !st.Delivered {
		t.Fatalf("released file: %+v", st)
	}

	boom := errors.New("boom")
	fx.fake.FailNext(MethodEnv, boom)
	if _, err := fx.d.Env(fx.ctx, env); !errors.Is(err, boom) {
		t.Fatalf("failed Env: got %v", err)
	}
	if _, err := fx.d.Env(fx.ctx, env); err != nil {
		t.Fatalf("Env after the failure: %v", err)
	}

	release := make(chan struct{})
	entered := fx.fake.BlockNext(MethodSync, release)
	done := make(chan error, 1)
	go func() { done <- fx.d.Sync(fx.ctx, env) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the blocked call did not start")
	}
	select {
	case err := <-done:
		t.Fatalf("the blocked call returned: %v", err)
	default:
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("released Sync: %v", err)
	}

	cancelled, cancel := context.WithCancel(fx.ctx)
	entered = fx.fake.BlockNext(MethodSync, make(chan struct{}))
	go func() { done <- fx.d.Sync(cancelled, env) }()
	<-entered
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("blocked Sync with a cancelled context: got %v", err)
	}

	if err := fx.d.Withdraw(fx.ctx, env); !errors.Is(err, delivery.ErrUnsupported) {
		t.Fatalf("Withdraw: got %v, want ErrUnsupported", err)
	}

	var methods []Method
	for _, c := range fx.fake.Calls() {
		if c.Tenant != tenantA {
			t.Fatalf("call %+v has the wrong tenant", c)
		}
		if c.Method != MethodStatus {
			methods = append(methods, c.Method)
		}
	}
	want := []Method{MethodApply, MethodEnv, MethodEnv, MethodSync, MethodSync, MethodWithdraw}
	if !slices.Equal(methods, want) {
		t.Fatalf("calls: got %v, want %v", methods, want)
	}
}
