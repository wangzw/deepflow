package token

import (
	"errors"
	"testing"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

func TestRecordEveryTenant(t *testing.T) {
	r := newRoundRig(t, "tok-1")
	r.store.setProjects(credTenant, roundForge, 2)
	r.store.setProjects(tenantB, roundForge, 1)
	r.store.setProjects(tenantGone, roundForge, 1)
	r.k.Gate().Report(roundForge, forge.Reply{TokenRejected: true})
	if err := r.k.Record(r.ctx); err != nil {
		t.Fatal(err)
	}
	if n := r.store.called("SetTokenState"); n != 2 {
		t.Fatalf("SetTokenState calls %d, want 2 (the deleted tenant is skipped)", n)
	}
	perTenant := map[string]int{}
	for _, c := range r.store.appended() {
		if c.kind != external.ChangeTokenInvalid || c.failure != external.TokenRejected {
			t.Fatalf("change %+v", c)
		}
		perTenant[string(c.tenant)]++
	}
	if perTenant[string(credTenant)] != 2 || perTenant[string(tenantB)] != 1 || len(perTenant) != 2 {
		t.Fatalf("changes per tenant %v", perTenant)
	}
}

func TestRecordRepeatable(t *testing.T) {
	r := newRoundRig(t, "tok-1")
	r.store.setProjects(credTenant, roundForge, 1)
	r.store.setProjects(tenantB, roundForge, 1)
	r.k.Gate().Report(roundForge, forge.Reply{TokenRejected: true})

	r.store.failNext("SetTokenState", errors.New("store down"))
	if err := r.k.Record(r.ctx); err == nil {
		t.Fatal("want the store failure returned")
	}
	for range 2 {
		if err := r.k.Record(r.ctx); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(r.store.appended()); n != 2 {
		t.Fatalf("changes %d after a retry and a repeat, want 2", n)
	}
}

func TestLoadStartsInvalid(t *testing.T) {
	r := newRoundRig(t, "tok-1")
	if err := r.k.Load(r.ctx); err != nil {
		t.Fatal(err)
	}
	if r.mode() != forge.GateAvailable {
		t.Fatalf("nothing stored: mode %q", r.mode())
	}

	r.store.states[storeKey{tenantB, roundForge}] = storedState{invalid: true, failure: external.TokenRejected}
	if err := r.k.Load(r.ctx); err != nil {
		t.Fatal(err)
	}
	if r.mode() != forge.GateTokenInvalid {
		t.Fatalf("stored invalid: mode %q", r.mode())
	}
	wantRoundTokenError(t, "before a credential update", r.k.Gate().Admit(r.ctx, roundForge), external.TokenRejected)
	if err := r.k.UpdateCredential(r.ctx, roundForge); err != nil {
		t.Fatal(err)
	}
	if err := r.k.Gate().Admit(r.ctx, roundForge); err != nil {
		t.Fatalf("probe after the first credential update: %v", err)
	}

	r.store.failNext("TokenState", errors.New("store down"))
	if err := r.k.Load(r.ctx); err == nil {
		t.Fatal("want the store failure returned")
	}
}
