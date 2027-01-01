package token

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
)

const (
	credForge            = "https://cred.test"
	credTenant tenant.ID = "tenant-a"
)

// credRig is a keeper with one forge, a scripted token command and the
// credential and store fakes, used inside credTenant.
type credRig struct {
	k     *Keeper
	clk   *clocktest.Manual
	run   *scriptedRun
	creds *credFake
	store *storeFake
	ctx   context.Context
}

func newCredRig(t *testing.T, answers ...any) *credRig {
	t.Helper()
	clk := clocktest.New(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
	creds, store := newCredFake(), newStoreFake()
	k := New(Options{Clock: clk, Credentials: creds, Uses: creds, Store: store})
	k.AddForge(forgetest.NewForge(credForge, clk))
	s := &scriptedRun{}
	s.push(answers...)
	k.run = s.run
	return &credRig{k: k, clk: clk, run: s, creds: creds, store: store, ctx: tenanttest.Enter(t, context.Background(), credTenant)}
}

func (r *credRig) fetch(t *testing.T, forgeURL string) {
	t.Helper()
	if _, err := r.k.Source().Refresh(r.ctx, forgeURL); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
}

func (r *credRig) id() string { return r.store.recordedID(credTenant, credForge) }

func (r *credRig) wantPassword(t *testing.T, step, want string) {
	t.Helper()
	got, ok := r.creds.password(credTenant, r.id())
	if !ok || string(got) != want {
		t.Fatalf("%s: credential %q exists %v, password is the expected token: %v", step, r.id(), ok, string(got) == want)
	}
}

func (r *credRig) wantWrites(t *testing.T, step string, want ...string) {
	t.Helper()
	if got := r.creds.writes(); !slices.Equal(got, want) {
		t.Fatalf("%s: credential writes %v, want %v", step, got, want)
	}
}

// forgeCalls returns the methods of the logged credential calls that concern
// the forge in credTenant.
func (r *credRig) forgeCalls(forgeURL string) []string {
	id := r.store.recordedID(credTenant, forgeURL)
	var out []string
	for _, c := range r.creds.log() {
		if c.name == credentialName(forgeURL) || c.holder == holderOf(forgeURL).ID || (id != "" && c.id == id) {
			out = append(out, c.method)
		}
	}
	return out
}

// gateUpdated returns the digest the gate was last told the forge's credential
// holds.
func gateUpdated(k *Keeper, forgeURL string) (digest, bool) {
	k.gate.mu.Lock()
	defer k.gate.mu.Unlock()
	s := k.gate.forges[forgeURL]
	if s == nil || !s.updated {
		return digest{}, false
	}
	return s.updatedDigest, true
}

// TestUpdateCredentialTable checks every row of the credential table for a
// token obtained, and that the gate learns the token the credential holds.
func TestUpdateCredentialTable(t *testing.T) {
	r := newCredRig(t, "tok-1", "tok-2", "tok-3")
	fetch := func(t *testing.T) { r.fetch(t, credForge) }
	rows := []struct {
		name    string
		prepare func(t *testing.T)
		token   string
		writes  []string
	}{
		{"register", fetch, "tok-1", []string{"Create", "Hold"}},
		{"equal", nil, "tok-1", nil},
		{"different", fetch, "tok-2", []string{"Replace"}},
		{"disabled", func(t *testing.T) {
			if err := r.creds.Disable(r.ctx, r.id()); err != nil {
				t.Fatal(err)
			}
			fetch(t)
		}, "tok-3", []string{"Replace", "Enable"}},
	}
	for _, row := range rows {
		if row.prepare != nil {
			row.prepare(t)
		}
		r.creds.resetLog()
		if err := r.k.UpdateCredential(r.ctx, credForge); err != nil {
			t.Fatalf("%s: %v", row.name, err)
		}
		r.wantWrites(t, row.name, row.writes...)
		r.wantPassword(t, row.name, row.token)
		if d, ok := gateUpdated(r.k, credForge); !ok || d != digestOf(row.token) {
			t.Fatalf("%s: the gate was not told the credential holds the token", row.name)
		}
	}
	if c, err := r.creds.Get(r.ctx, r.id()); err != nil || c.Unavailable != "" {
		t.Fatalf("credential after the disabled row: err %v, unavailable %q", err, c.Unavailable)
	}

	r.creds.setUnavailable(credTenant, r.id(), credential.UnavailableKindMissing)
	r.creds.resetLog()
	if err := r.k.UpdateCredential(r.ctx, credForge); err == nil {
		t.Fatal("another unavailability: want an error")
	}
	r.wantWrites(t, "another unavailability")
}

// TestRegisterRecordsIDFirst checks that the id is recorded before Create, so
// a Create that failed is retried under the recorded id.
func TestRegisterRecordsIDFirst(t *testing.T) {
	r := newCredRig(t, "tok-1")
	r.fetch(t, credForge)
	r.creds.failNext("Create", errors.New("create failed"))
	if err := r.k.UpdateCredential(r.ctx, credForge); err == nil {
		t.Fatal("want the Create failure")
	}
	recorded := r.id()
	if recorded == "" {
		t.Fatal("no id recorded before Create")
	}
	if ids := r.creds.ids(credTenant); len(ids) != 0 {
		t.Fatalf("credentials after a failed Create: %v", ids)
	}
	if err := r.k.UpdateCredential(r.ctx, credForge); err != nil {
		t.Fatal(err)
	}
	if ids := r.creds.ids(credTenant); !slices.Equal(ids, []string{recorded}) || r.id() != recorded {
		t.Fatalf("credentials %v, recorded %q, want only %q", ids, r.id(), recorded)
	}
	r.wantPassword(t, "retried", "tok-1")
}

// TestRegisterIDTaken checks that an id still referenced after a forced delete
// is replaced by a new recorded id, although ErrIDTaken also matches
// ErrInvalidSpec.
func TestRegisterIDTaken(t *testing.T) {
	r := newCredRig(t, "tok-1")
	r.fetch(t, credForge)
	if err := r.k.UpdateCredential(r.ctx, credForge); err != nil {
		t.Fatal(err)
	}
	first := r.id()
	if err := r.creds.Delete(r.ctx, first, credential.DeleteOptions{Force: true}); err != nil {
		t.Fatal(err)
	}
	_, err := r.creds.Create(r.ctx, credential.Spec{ID: first, Name: "probe", Kind: staticKind})
	if !errors.Is(err, credential.ErrIDTaken) || !errors.Is(err, credential.ErrInvalidSpec) {
		t.Fatalf("the fake must answer a taken id with ErrIDTaken and ErrInvalidSpec, got %v", err)
	}
	r.creds.resetLog()

	if err = r.k.UpdateCredential(r.ctx, credForge); err != nil {
		t.Fatal(err)
	}
	second := r.id()
	if second == "" || second == first {
		t.Fatalf("recorded id %q after ErrIDTaken, want a new one", second)
	}
	var got []credCall
	for _, c := range r.creds.log() {
		if c.method == "Create" || c.method == "Hold" {
			got = append(got, credCall{method: c.method, id: c.id})
		}
	}
	want := []credCall{{method: "Create", id: first}, {method: "Create", id: second}, {method: "Hold", id: second}}
	if !slices.Equal(got, want) {
		t.Fatalf("calls %v, want %v", got, want)
	}
	r.wantPassword(t, "new id", "tok-1")
	r.creds.resetLog()
	if err = r.k.UpdateCredential(r.ctx, credForge); err != nil {
		t.Fatal(err)
	}
	r.wantWrites(t, "after re-registration")

	if err = r.creds.Delete(r.ctx, second, credential.DeleteOptions{Force: true}); err != nil {
		t.Fatal(err)
	}
	r.creds.failNext("Create", credential.ErrIDTaken)
	r.creds.failNext("Create", credential.ErrIDTaken)
	if err = r.k.UpdateCredential(r.ctx, credForge); !errors.Is(err, credential.ErrIDTaken) {
		t.Fatalf("ErrIDTaken twice: got %v", err)
	}
}

// TestRegisterNameTaken checks that a name held by another credential is an
// error naming it, with nothing held.
func TestRegisterNameTaken(t *testing.T) {
	r := newCredRig(t, "tok-1")
	r.fetch(t, credForge)
	if _, err := r.creds.Create(r.ctx, credential.Spec{ID: "other", Name: credentialName(credForge), Kind: staticKind}); err != nil {
		t.Fatal(err)
	}
	r.creds.resetLog()
	err := r.k.UpdateCredential(r.ctx, credForge)
	if !errors.Is(err, credential.ErrNameTaken) || !strings.Contains(err.Error(), credentialName(credForge)) {
		t.Fatalf("want ErrNameTaken naming %q, got %v", credentialName(credForge), err)
	}
	r.wantWrites(t, "name taken", "Create")
}

// TestUpdateCredentialUsesHeldToken checks that the credential receives the
// token the source holds, fetched only when none is held.
func TestUpdateCredentialUsesHeldToken(t *testing.T) {
	r := newCredRig(t, "tok-1", "tok-2", "tok-3")
	if err := r.k.UpdateCredential(r.ctx, credForge); err != nil {
		t.Fatal(err)
	}
	if n := r.run.calls.Load(); n != 1 {
		t.Fatalf("runs with no token held: got %d, want 1", n)
	}
	r.wantPassword(t, "none held", "tok-1")

	r.fetch(t, credForge)
	r.fetch(t, credForge)
	if err := r.k.UpdateCredential(r.ctx, credForge); err != nil {
		t.Fatal(err)
	}
	if n := r.run.calls.Load(); n != 3 {
		t.Fatalf("runs: got %d, want 3", n)
	}
	r.wantPassword(t, "two fetches", "tok-3")
}

// TestCredentialStepsSerialised checks that credential steps of one forge never
// interleave while another forge's steps do not wait for them.
func TestCredentialStepsSerialised(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const otherForge = "https://other-cred.test"
		r := newCredRig(t, "tok-a", "tok-b")
		r.k.AddForge(forgetest.NewForge(otherForge, r.clk))
		r.fetch(t, credForge)
		r.fetch(t, otherForge)

		entered, release := make(chan struct{}), make(chan struct{})
		var enterOnce, releaseOnce sync.Once
		t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
		r.creds.hook = func(c credCall) {
			if c.method == "Create" && c.name == credentialName(credForge) {
				enterOnce.Do(func() { close(entered) })
				<-release
			}
		}

		first, second, other := make(chan error, 1), make(chan error, 1), make(chan error, 1)
		go func() { first <- r.k.UpdateCredential(r.ctx, credForge) }()
		synctest.Wait()
		select {
		case <-entered:
		default:
			t.Fatal("the first step did not reach Create")
		}
		go func() { second <- r.k.UpdateCredential(r.ctx, credForge) }()
		go func() { other <- r.k.UpdateCredential(r.ctx, otherForge) }()
		synctest.Wait()
		select {
		case err := <-other:
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("the other forge waited for the first forge's step")
		}
		if got := r.forgeCalls(credForge); !slices.Equal(got, []string{"Create"}) {
			t.Fatalf("calls while the first step is inside Create: %v", got)
		}
		releaseOnce.Do(func() { close(release) })
		for _, ch := range []chan error{first, second} {
			if err := <-ch; err != nil {
				t.Fatal(err)
			}
		}
		if got, want := r.forgeCalls(credForge), []string{"Create", "Hold", "Get", "Value"}; !slices.Equal(got, want) {
			t.Fatalf("calls %v, want %v", got, want)
		}
	})
}

// TestDisableRecorded checks that the disable step disables the recorded
// credential idempotently and does nothing without one.
func TestDisableRecorded(t *testing.T) {
	r := newCredRig(t, "tok-1")
	if err := r.k.disableCredential(r.ctx, credForge); err != nil {
		t.Fatalf("nothing recorded: %v", err)
	}
	r.wantWrites(t, "nothing recorded")

	r.fetch(t, credForge)
	if err := r.k.UpdateCredential(r.ctx, credForge); err != nil {
		t.Fatal(err)
	}
	for _, step := range []string{"disable", "disable again"} {
		r.creds.resetLog()
		if err := r.k.disableCredential(r.ctx, credForge); err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		r.wantWrites(t, step, "Disable")
		if c, err := r.creds.Get(r.ctx, r.id()); err != nil || c.Unavailable != credential.UnavailableDisabled {
			t.Fatalf("%s: err %v, unavailable %q", step, err, c.Unavailable)
		}
	}

	r.creds.failNext("Disable", errors.New("disable failed"))
	if err := r.k.disableCredential(r.ctx, credForge); err == nil {
		t.Fatal("a Disable failure must be returned")
	}
	if err := r.creds.Delete(r.ctx, r.id(), credential.DeleteOptions{Force: true}); err != nil {
		t.Fatal(err)
	}
	if err := r.k.disableCredential(r.ctx, credForge); err != nil {
		t.Fatalf("recorded credential gone: %v", err)
	}
	if err := r.k.disableCredential(r.ctx, "https://unknown.test"); !errors.Is(err, external.ErrUnknownForge) {
		t.Fatalf("unknown forge: got %v", err)
	}
}

// TestForgeTokenCredential checks the materials query: an existing credential
// in any state, registration when none exists, a failed fetch that changes
// nothing, and an unknown forge.
func TestForgeTokenCredential(t *testing.T) {
	r := newCredRig(t, "tok-1", "tok-2")
	if _, err := r.k.ForgeTokenCredential(r.ctx, "https://unknown.test"); !errors.Is(err, external.ErrUnknownForge) {
		t.Fatalf("unknown forge: got %v", err)
	}

	id, err := r.k.ForgeTokenCredential(r.ctx, credForge)
	if err != nil || id == "" || id != r.id() {
		t.Fatalf("none registered: id %q, recorded %q, err %v", id, r.id(), err)
	}
	if n := r.run.calls.Load(); n != 1 {
		t.Fatalf("runs: got %d, want 1", n)
	}
	r.wantWrites(t, "none registered", "Create", "Hold")
	r.wantPassword(t, "none registered", "tok-1")
	if d, ok := gateUpdated(r.k, credForge); !ok || d != digestOf("tok-1") {
		t.Fatal("the gate was not told the registered credential holds the token")
	}

	for _, step := range []string{"existing", "disabled"} {
		if step == "disabled" {
			if err = r.creds.Disable(r.ctx, id); err != nil {
				t.Fatal(err)
			}
		}
		r.creds.resetLog()
		var got string
		if got, err = r.k.ForgeTokenCredential(r.ctx, credForge); err != nil || got != id {
			t.Fatalf("%s: id %q, err %v, want %q", step, got, err, id)
		}
		if n := r.run.calls.Load(); n != 1 {
			t.Fatalf("%s: runs %d, want 1", step, n)
		}
		r.wantWrites(t, step)
	}

	if err = r.creds.Delete(r.ctx, id, credential.DeleteOptions{Force: true}); err != nil {
		t.Fatal(err)
	}
	again, err := r.k.ForgeTokenCredential(r.ctx, credForge)
	if err != nil || again == id || again != r.id() {
		t.Fatalf("recorded credential gone: id %q, recorded %q, err %v", again, r.id(), err)
	}
	r.wantPassword(t, "registered again", "tok-2")

	u := newCredRig(t, &external.TokenError{Failure: external.TokenUnobtainable, Text: "no login"})
	u.store.setProjects(credTenant, credForge, 2)
	_, err = u.k.ForgeTokenCredential(u.ctx, credForge)
	var te *external.TokenError
	if !errors.As(err, &te) || te.Failure != external.TokenUnobtainable {
		t.Fatalf("unobtainable: got %v", err)
	}
	if u.id() != "" || len(u.creds.ids(credTenant)) != 0 || len(u.creds.writes()) != 0 {
		t.Fatalf("unobtainable changed the credential: recorded %q, credentials %v", u.id(), u.creds.ids(credTenant))
	}
	if invalid, _, _ := u.k.gate.tokenState(credForge); invalid || u.k.Gate().State(credForge).Mode != forge.GateAvailable {
		t.Fatal("unobtainable changed the token state")
	}
	if n, changes := u.store.called("SetTokenState"), u.store.appended(); n != 0 || len(changes) != 0 {
		t.Fatalf("token state written %d times, %d changes appended", n, len(changes))
	}
}

// TestCredentialErrorsCarryNoToken checks that no failure of the credential
// steps quotes the token and none matches external's sentinels.
func TestCredentialErrorsCarryNoToken(t *testing.T) {
	const secret, secret2 = "tok-secret-0123456789", "tok-secret-9876543210"
	register := func(t *testing.T, r *credRig) {
		t.Helper()
		if err := r.k.UpdateCredential(r.ctx, credForge); err != nil {
			t.Fatal(err)
		}
	}
	update := func(r *credRig) error { return r.k.UpdateCredential(r.ctx, credForge) }
	materials := func(r *credRig) error {
		_, err := r.k.ForgeTokenCredential(r.ctx, credForge)
		return err
	}
	cases := []struct {
		name    string
		prepare func(t *testing.T, r *credRig)
		call    func(r *credRig) error
	}{
		{"store read", func(_ *testing.T, r *credRig) { r.store.failNext("ForgeCredential", errors.New("read failed")) }, update},
		{"store record", func(_ *testing.T, r *credRig) { r.store.failNext("RecordForgeCredential", errors.New("write failed")) }, update},
		{"create", func(_ *testing.T, r *credRig) { r.creds.failNext("Create", errors.New("create failed")) }, update},
		{"hold", func(_ *testing.T, r *credRig) { r.creds.failNext("Hold", errors.New("hold failed")) }, update},
		{"name taken", func(t *testing.T, r *credRig) {
			if _, err := r.creds.Create(r.ctx, credential.Spec{ID: "other", Name: credentialName(credForge), Kind: staticKind}); err != nil {
				t.Fatal(err)
			}
		}, update},
		{"get", func(t *testing.T, r *credRig) {
			register(t, r)
			r.creds.failNext("Get", errors.New("get failed"))
		}, update},
		{"value", func(t *testing.T, r *credRig) {
			register(t, r)
			r.creds.failNext("Value", credential.ErrUnavailable)
			r.creds.failNext("Value", credential.ErrUnavailable)
		}, update},
		{"replace", func(t *testing.T, r *credRig) {
			register(t, r)
			r.fetch(t, credForge)
			r.creds.failNext("Replace", errors.New("replace failed"))
		}, update},
		{"enable", func(t *testing.T, r *credRig) {
			register(t, r)
			if err := r.creds.Disable(r.ctx, r.id()); err != nil {
				t.Fatal(err)
			}
			r.creds.failNext("Enable", errors.New("enable failed"))
		}, update},
		{"unavailable", func(t *testing.T, r *credRig) {
			register(t, r)
			r.creds.setUnavailable(credTenant, r.id(), credential.UnavailableAccountDisabled)
		}, update},
		{"materials create", func(_ *testing.T, r *credRig) { r.creds.failNext("Create", errors.New("create failed")) }, materials},
		{"disable", func(t *testing.T, r *credRig) {
			register(t, r)
			r.creds.failNext("Disable", errors.New("disable failed"))
		}, func(r *credRig) error { return r.k.disableCredential(r.ctx, credForge) }},
	}
	sentinels := []error{
		external.ErrInvalid, external.ErrProjectNotFound, external.ErrRegistrationRefused, external.ErrUnknownForge,
		external.ErrTokenInvalid, external.ErrRateLimited, external.ErrUnreachable, external.ErrUnknown,
		external.ErrNotFound, external.ErrRejected, external.ErrMismatch, external.ErrNotApplied,
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newCredRig(t, secret, secret2)
			r.fetch(t, credForge)
			c.prepare(t, r)
			err := c.call(r)
			if err == nil {
				t.Fatal("want an error")
			}
			if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), secret2) {
				t.Fatal("the error quotes the token")
			}
			for _, s := range sentinels {
				if errors.Is(err, s) {
					t.Fatalf("the error matches %v", s)
				}
			}
		})
	}
}
