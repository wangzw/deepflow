package cred

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/credfake"
)

func newSigning(t *testing.T, agent string) (*credfake.Fake, *Service, context.Context) {
	t.Helper()
	fake := credfake.New()
	s := New(exec.Options{CredentialDir: t.TempDir(), SSHAgent: agent}, fake.Credentials(), fake.Uses())
	return fake, s, tenanttest.Enter(t, context.Background(), tenantA)
}

func countCalls(f *credfake.Fake, m credfake.Method) int {
	n := 0
	for _, c := range f.Calls() {
		if c.Method == m {
			n++
		}
	}
	return n
}

func TestRegisterSigningCredential(t *testing.T) {
	t.Run("no agent registers nothing", func(t *testing.T) {
		fake, s, ctx := newSigning(t, "")
		id, err := s.Signing(ctx)
		if err != nil || id != "" {
			t.Fatalf("Signing = %q, %v; want empty and nil", id, err)
		}
		if n := len(fake.Calls()); n != 0 {
			t.Errorf("%d calls to the credential module, want none", n)
		}
	})

	t.Run("first call creates and later calls return the same id", func(t *testing.T) {
		fake, s, ctx := newSigning(t, "host")
		id, err := s.Signing(ctx)
		if err != nil || id == "" {
			t.Fatalf("Signing = %q, %v", id, err)
		}
		again, err := s.Signing(ctx)
		if err != nil || again != id {
			t.Fatalf("second Signing = %q, %v; want %q", again, err, id)
		}
		if n := countCalls(fake, credfake.MethodCreate); n != 1 {
			t.Errorf("%d Create calls, want 1", n)
		}
		st := fake.Stored()
		if len(st) != 1 {
			t.Fatalf("%d credentials stored, want 1", len(st))
		}
		c := st[0].Credential
		if c.Name != "ssh-agent:host" || c.Kind != "ssh-agent" || c.Owner != (credential.Owner{}) || string(st[0].Fields["agent"]) != "host" {
			t.Errorf("stored credential %q of kind %q owned by %+v with agent %q", c.Name, c.Kind, c.Owner, st[0].Fields["agent"])
		}
	})

	t.Run("a new service finds the credential again", func(t *testing.T) {
		fake, s, ctx := newSigning(t, "host")
		id, err := s.Signing(ctx)
		if err != nil {
			t.Fatal(err)
		}
		s2 := New(exec.Options{CredentialDir: t.TempDir(), SSHAgent: "host"}, fake.Credentials(), fake.Uses())
		if got, err := s2.Signing(ctx); err != nil || got != id {
			t.Fatalf("Signing = %q, %v; want %q", got, err, id)
		}
		if n := countCalls(fake, credfake.MethodCreate); n != 1 {
			t.Errorf("%d Create calls, want 1", n)
		}
	})

	t.Run("a disabled credential is returned as it is", func(t *testing.T) {
		fake, s, ctx := newSigning(t, "host")
		id, err := s.Signing(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := fake.Credentials().Disable(ctx, id); err != nil {
			t.Fatal(err)
		}
		before := len(fake.Calls())
		if got, err := s.Signing(ctx); err != nil || got != id {
			t.Fatalf("Signing = %q, %v; want %q", got, err, id)
		}
		for _, c := range fake.Calls()[before:] {
			if c.Method != credfake.MethodList {
				t.Errorf("call %v after the credential was disabled, want only List", c.Method)
			}
		}
	})

	t.Run("a race on the name is absorbed", func(t *testing.T) {
		fake, s, ctx := newSigning(t, "host")
		release := make(chan struct{})
		waiting := fake.BlockNext(credfake.MethodCreate, release)
		type result struct {
			id  string
			err error
		}
		done := make(chan result, 1)
		go func() {
			id, err := s.Signing(ctx)
			done <- result{id, err}
		}()
		select {
		case <-waiting:
		case <-time.After(10 * time.Second):
			t.Fatal("the first call did not reach Create")
		}
		other := New(exec.Options{CredentialDir: t.TempDir(), SSHAgent: "host"}, fake.Credentials(), fake.Uses())
		won, err := other.Signing(ctx)
		if err != nil {
			t.Fatal(err)
		}
		close(release)
		select {
		case r := <-done:
			if r.err != nil || r.id != won {
				t.Fatalf("Signing = %q, %v; want %q", r.id, r.err, won)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the first call did not return")
		}
		if n := len(fake.Stored()); n != 1 {
			t.Errorf("%d credentials stored, want 1", n)
		}
	})

	t.Run("a renamed agent gets its own credential", func(t *testing.T) {
		fake, s, ctx := newSigning(t, "host")
		id, err := s.Signing(ctx)
		if err != nil {
			t.Fatal(err)
		}
		s2 := New(exec.Options{CredentialDir: t.TempDir(), SSHAgent: "other"}, fake.Credentials(), fake.Uses())
		id2, err := s2.Signing(ctx)
		if err != nil || id2 == "" || id2 == id {
			t.Fatalf("Signing = %q, %v; want a new id besides %q", id2, err, id)
		}
		if n := len(fake.Stored()); n != 2 {
			t.Errorf("%d credentials stored, want 2", n)
		}
	})

	t.Run("an error of the credential module is passed on", func(t *testing.T) {
		for _, m := range []credfake.Method{credfake.MethodList, credfake.MethodCreate} {
			fake, s, ctx := newSigning(t, "host")
			boom := fmt.Errorf("credfake: injected failure: %w", credential.ErrUpstream)
			fake.FailNext(m, boom)
			if id, err := s.Signing(ctx); !errors.Is(err, credential.ErrUpstream) || id != "" {
				t.Errorf("%v failing: Signing = %q, %v", m, id, err)
			}
		}
	})

	t.Run("a name taken by another kind is an error", func(t *testing.T) {
		fake, s, ctx := newSigning(t, "host")
		if _, err := fake.Credentials().Create(ctx, credential.Spec{
			Name: "ssh-agent:host", Kind: "static", Fields: map[string][]byte{"value": []byte("x")},
		}); err != nil {
			t.Fatal(err)
		}
		if id, err := s.Signing(ctx); !errors.Is(err, credential.ErrNameTaken) || id != "" {
			t.Fatalf("Signing = %q, %v; want ErrNameTaken", id, err)
		}
	})

	t.Run("no tenant", func(t *testing.T) {
		fake := credfake.New()
		s := New(exec.Options{CredentialDir: t.TempDir(), SSHAgent: "host"}, fake.Credentials(), fake.Uses())
		if _, err := s.Signing(context.Background()); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Fatalf("Signing = %v, want the tenant error", err)
		}
	})
}

func TestSigningTextsClassified(t *testing.T) {
	for _, c := range []struct {
		name  string
		fail  credfake.Method
		err   error
		class error
	}{
		{"list", credfake.MethodList, speedFailure(credential.ErrUpstream), credential.ErrUpstream},
		{"create", credfake.MethodCreate, speedFailure(credential.ErrQuotaExceeded), credential.ErrQuotaExceeded},
		{"name taken by another credential", credfake.MethodCreate, speedFailure(credential.ErrNameTaken), credential.ErrNameTaken},
		{"unclassified", credfake.MethodList, errors.New(speedText), nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			fake, s, ctx := newSigning(t, "host")
			fake.FailNext(c.fail, c.err)
			id, err := s.Signing(ctx)
			if err == nil || id != "" {
				t.Fatalf("Signing = %q, %v; want an error", id, err)
			}
			wantNoSpeedText(t, err)
			if c.class != nil && !errors.Is(err, c.class) {
				t.Errorf("error %q does not match %v", err, c.class)
			}
			wantNoExecSentinel(t, err)
		})
	}
}
