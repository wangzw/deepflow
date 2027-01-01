package reconcile_test

import (
	"errors"
	"testing"

	"github.com/wangzw/deepflow/internal/reconcile"
)

func TestDependencyRefWriting(t *testing.T) {
	dep := reconcile.DependencyRef{
		Kind: reconcile.DependencyKindDependency, Project: "p1",
		Waiting: "u1", Counterpart: "u2", Until: "landed", Blocks: "start",
	}
	wait := reconcile.DependencyRef{
		Kind: reconcile.DependencyKindWait, Project: "p1", Waiting: "u1", Counterpart: "u2",
	}
	for _, c := range []struct {
		ref  reconcile.DependencyRef
		want string
	}{
		{dep, "dependency:u1:u2:landed:start"},
		{wait, "wait:u1:u2"},
	} {
		if got := c.ref.String(); got != c.want {
			t.Errorf("String() = %q, want %q", got, c.want)
		}
		if err := c.ref.Validate(); err != nil {
			t.Errorf("Validate(%s) = %v", c.want, err)
		}
		if c.ref.IsZero() {
			t.Errorf("%s is zero", c.want)
		}
		key, err := reconcile.NeverMetKey(c.ref.String())
		if err != nil || key.Argument() != c.want {
			t.Errorf("NeverMetKey(%s) = %q, %v", c.want, key, err)
		}
		other := c.ref
		other.Project = "p2"
		if other.String() != c.want {
			t.Errorf("the project is written: %q", other.String())
		}
	}

	if !(reconcile.DependencyRef{}).IsZero() {
		t.Error("the zero ref is not zero")
	}
	if (reconcile.DependencyRef{Project: "p1"}).IsZero() {
		t.Error("a ref with a project is zero")
	}
	if got := (reconcile.DependencyRef{Waiting: "u1", Counterpart: "u2", Until: "landed", Blocks: "start"}).String(); got != "unknown:u1:u2:landed:start" {
		t.Errorf("String() of a ref without a kind = %q", got)
	}

	with := func(change func(*reconcile.DependencyRef), base reconcile.DependencyRef) reconcile.DependencyRef {
		change(&base)
		return base
	}
	refused := map[string]reconcile.DependencyRef{
		"zero kind":                    with(func(r *reconcile.DependencyRef) { r.Kind = reconcile.DependencyKindUnknown }, dep),
		"kind out of range":            with(func(r *reconcile.DependencyRef) { r.Kind = 9 }, dep),
		"empty waiting":                with(func(r *reconcile.DependencyRef) { r.Waiting = "" }, dep),
		"empty counterpart":            with(func(r *reconcile.DependencyRef) { r.Counterpart = "" }, wait),
		"dependency without until":     with(func(r *reconcile.DependencyRef) { r.Until = "" }, dep),
		"dependency without blocks":    with(func(r *reconcile.DependencyRef) { r.Blocks = "" }, dep),
		"dependency without any step":  with(func(r *reconcile.DependencyRef) { r.Until, r.Blocks = "", "" }, dep),
		"wait with until":              with(func(r *reconcile.DependencyRef) { r.Until = "landed" }, wait),
		"wait with blocks":             with(func(r *reconcile.DependencyRef) { r.Blocks = "start" }, wait),
		"colon in waiting":             with(func(r *reconcile.DependencyRef) { r.Waiting = "u:1" }, dep),
		"colon in counterpart":         with(func(r *reconcile.DependencyRef) { r.Counterpart = "u:2" }, wait),
		"colon in until":               with(func(r *reconcile.DependencyRef) { r.Until = "land:ed" }, dep),
		"colon in blocks":              with(func(r *reconcile.DependencyRef) { r.Blocks = "st:art" }, dep),
		"blank in waiting":             with(func(r *reconcile.DependencyRef) { r.Waiting = "u 1" }, dep),
		"no-break space in until":      with(func(r *reconcile.DependencyRef) { r.Until = "land\u00a0ed" }, dep),
		"tab in blocks":                with(func(r *reconcile.DependencyRef) { r.Blocks = "start\t" }, dep),
		"control character in waiting": with(func(r *reconcile.DependencyRef) { r.Waiting = "u\x001" }, wait),
		"delete character in counter":  with(func(r *reconcile.DependencyRef) { r.Counterpart = "u2\x7f" }, dep),
	}
	for name, ref := range refused {
		if err := ref.Validate(); !errors.Is(err, reconcile.ErrInvalidCauseKey) {
			t.Errorf("%s: Validate(%+v) = %v, want ErrInvalidCauseKey", name, ref, err)
		}
	}
}

func TestOnReadEnums(t *testing.T) {
	for _, c := range []struct{ got, want string }{
		{reconcile.ItemKindUnknown.String(), "unknown"},
		{reconcile.ItemTask.String(), "task"},
		{reconcile.ItemUnit.String(), "unit"},
		{reconcile.ItemWorkItem.String(), "work-item"},
		{reconcile.ItemKind(9).String(), "unknown"},
		{reconcile.DependencyKindUnknown.String(), "unknown"},
		{reconcile.DependencyKindDependency.String(), "dependency"},
		{reconcile.DependencyKindWait.String(), "wait"},
		{reconcile.DependencyKind(-1).String(), "unknown"},
	} {
		if c.got != c.want {
			t.Errorf("enum text = %q, want %q", c.got, c.want)
		}
	}
	for _, it := range []reconcile.ItemKind{reconcile.ItemTask, reconcile.ItemUnit, reconcile.ItemWorkItem} {
		if !it.Valid() {
			t.Errorf("%s is not valid", it)
		}
	}
	for _, k := range []reconcile.DependencyKind{reconcile.DependencyKindDependency, reconcile.DependencyKindWait} {
		if !k.Valid() {
			t.Errorf("%s is not valid", k)
		}
	}
	if reconcile.ItemKindUnknown.Valid() || reconcile.ItemKind(4).Valid() || reconcile.ItemKind(-1).Valid() {
		t.Error("an item kind outside the defined ones is valid")
	}
	if reconcile.DependencyKindUnknown.Valid() || reconcile.DependencyKind(3).Valid() || reconcile.DependencyKind(-1).Valid() {
		t.Error("a dependency kind outside the defined ones is valid")
	}
}
