package kinds

import (
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

func TestEveryExecTableHasKind(t *testing.T) {
	fx := openFixture(t)
	var stored []string
	err := fx.db.Raw(
		`SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'exec\_%' ESCAPE '\'`,
	).Scan(&stored).Error
	if err != nil {
		t.Fatalf("list tables: %v", err)
	}
	want := []string{"exec_commands", "exec_credential_fetches", "exec_sandbox_backends", "exec_sandboxes"}
	slices.Sort(stored)
	if !slices.Equal(stored, want) {
		t.Fatalf("exec tables = %v, want %v", stored, want)
	}
	if err := querykind.Coverage(stored, Kinds(fx.db)); err != nil {
		t.Fatalf("coverage of migrated tables: %v", err)
	}
}

func TestKindsSortedByName(t *testing.T) {
	fx := openFixture(t)
	var names []string
	for _, k := range Kinds(fx.db) {
		names = append(names, k.Descriptor().Name)
	}
	want := []string{"exec.command", "exec.credential_fetch", "exec.sandbox"}
	if !slices.Equal(names, want) {
		t.Errorf("kind names = %v, want %v", names, want)
	}
}
