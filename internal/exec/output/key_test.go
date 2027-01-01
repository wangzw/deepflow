package output

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

func TestKeyValidation(t *testing.T) {
	good := Key{Tenant: "acme-1", Command: "0b9f2c1e-7d3a-4e55-9a10-1c2d3e4f5a6b", Stream: "stdout"}
	if err := good.validate(); err != nil {
		t.Fatalf("valid key rejected: %v", err)
	}
	if err := (Key{Tenant: "a.b_c", Command: strings.Repeat("x", 128), Stream: "..x"}).validate(); err != nil {
		t.Fatalf("valid key rejected: %v", err)
	}

	bad := []string{"", "a/b", `a\b`, "..", ".", "a\x00b", strings.Repeat("x", 129), "a b", "é"}
	for _, value := range bad {
		for i, k := range []Key{
			{value, "c", "s"}, {"t", value, "s"}, {"t", "c", value},
		} {
			if err := k.validate(); !errors.Is(err, ErrInvalidKey) {
				t.Errorf("component %d %q: err %v", i, value, err)
			}
			if _, err := k.path("/root"); !errors.Is(err, ErrInvalidKey) {
				t.Errorf("path component %d %q: err %v", i, value, err)
			}
		}
	}
}

func TestKeyPathInsideRoot(t *testing.T) {
	root := t.TempDir()
	got, err := Key{"acme", "cmd1", "stdout"}.path(root)
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(root, "acme", "cmd1", "stdout"); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}

	for _, k := range []Key{{"..", "c", "s"}, {"t", "..", "s"}, {"t", "c", ".."}, {"t", "c/../../x", "s"}} {
		if p, err := k.path(root); err == nil {
			t.Errorf("%+v gave path %q", k, p)
		}
	}
	for _, k := range []Key{{"...", "c", "s"}, {"..t", "c", "s"}, {"t", "c", "s."}} {
		p, err := k.path(root)
		if err != nil {
			t.Fatal(err)
		}
		if rel, err := filepath.Rel(root, p); err != nil || !filepath.IsLocal(rel) {
			t.Errorf("%+v escapes the root: %q", k, p)
		}
	}
}
