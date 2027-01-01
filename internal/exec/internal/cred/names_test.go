package cred

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/credfake"
)

func newService(t *testing.T) *Service {
	t.Helper()
	f := credfake.New()
	return New(exec.Options{CredentialDir: t.TempDir()}, f.Credentials(), f.Uses())
}

func badName(t *testing.T, err error) *exec.BadNameError {
	t.Helper()
	if !errors.Is(err, exec.ErrBadName) {
		t.Fatalf("error %v does not match ErrBadName", err)
	}
	var b *exec.BadNameError
	if !errors.As(err, &b) {
		t.Fatalf("error %v is not a *BadNameError", err)
	}
	return b
}

func TestCheckName(t *testing.T) {
	ctx := context.Background()
	s := newService(t)
	if err := s.DeclareVariables(ctx, "exec", []string{"PATH"}, []string{"GIT_CONFIG_"}); err != nil {
		t.Fatal(err)
	}
	if err := s.DeclareVariables(ctx, "agent", []string{"PATH", "HOME"}, []string{"GIT_"}); err != nil {
		t.Fatal(err)
	}

	for _, name := range []string{"API_TOKEN", "_x", "GITHUB", "PATHS"} {
		if err := s.CheckName(ctx, name); err != nil {
			t.Errorf("CheckName(%q) = %v, want nil", name, err)
		}
	}
	for _, name := range []string{"", "1A", "A-B", "a b"} {
		if b := badName(t, s.CheckName(ctx, name)); b.Reason != exec.NameSyntax || b.Name != name {
			t.Errorf("CheckName(%q) = %+v, want syntax", name, b)
		}
	}
	reserved := []struct{ name, module string }{
		{"PATH", "agent"},
		{"HOME", "agent"},
		{"GIT_CONFIG_COUNT", "agent"},
		{"GIT_", "agent"},
		{"GIT_SSH_COMMAND", "agent"},
	}
	for _, c := range reserved {
		b := badName(t, s.CheckName(ctx, c.name))
		if b.Reason != exec.NameReserved || b.Module != c.module || b.Name != c.name {
			t.Errorf("CheckName(%q) = %+v, want reserved by %s", c.name, b, c.module)
		}
	}
	if b := badName(t, s.CheckName(ctx, "GIT_CONFIG_X")); b.Module != "agent" {
		t.Errorf("first declaring module in name order: got %q, want agent", b.Module)
	}
}

func TestDeclareVariables(t *testing.T) {
	ctx := context.Background()
	s := newService(t)

	for _, c := range []struct {
		module          string
		names, prefixes []string
	}{
		{"", []string{"A"}, nil},
		{"m", []string{"1A"}, nil},
		{"m", nil, []string{"A-"}},
		{"m", []string{"OK"}, []string{""}},
	} {
		if err := s.DeclareVariables(ctx, c.module, c.names, c.prefixes); !errors.Is(err, exec.ErrInvalidRequest) {
			t.Errorf("DeclareVariables(%q, %v, %v) = %v, want ErrInvalidRequest", c.module, c.names, c.prefixes, err)
		}
	}
	if err := s.CheckName(ctx, "OK"); err != nil {
		t.Errorf("a refused declaration reserved a name: %v", err)
	}

	if err := s.DeclareVariables(ctx, "m", []string{"A", "B"}, []string{"P_"}); err != nil {
		t.Fatal(err)
	}
	if err := s.DeclareVariables(ctx, "m", []string{"A", "B"}, []string{"P_"}); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"A", "B", "P_X"} {
		if b := badName(t, s.CheckName(ctx, n)); b.Module != "m" {
			t.Errorf("%s reserved by %q, want m", n, b.Module)
		}
	}

	if err := s.DeclareVariables(ctx, "m", []string{"A"}, nil); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"B", "P_X"} {
		if err := s.CheckName(ctx, n); err != nil {
			t.Errorf("%s still reserved after redeclaration: %v", n, err)
		}
	}
	if b := badName(t, s.CheckName(ctx, "A")); b.Reason != exec.NameReserved {
		t.Errorf("A: %+v", b)
	}

	if err := s.DeclareVariables(ctx, "m", nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.CheckName(ctx, "A"); err != nil {
		t.Errorf("an empty declaration still reserves A: %v", err)
	}
}

func TestDeclareVariablesConcurrent(t *testing.T) {
	ctx := context.Background()
	s := newService(t)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for range 50 {
				_ = s.DeclareVariables(ctx, fmt.Sprintf("m%d", i), []string{fmt.Sprintf("V%d", i)}, []string{"P_"})
			}
		}()
		go func() {
			defer wg.Done()
			for range 50 {
				_ = s.CheckName(ctx, fmt.Sprintf("V%d", i))
			}
		}()
	}
	wg.Wait()
}
