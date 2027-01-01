package dashboard

import (
	"reflect"
	"slices"
	"testing"
)

// designBlocks is design-dashboard "块" in its order: each block name and the
// modules whose change sequences it watches.
var designBlocks = []struct {
	name    BlockName
	sources []Source
}{
	{"projects", []Source{"external"}},
	{"dispatch_stop", []Source{"flow", "ledger"}},
	{"pending", []Source{"ledger"}},
	{"anomalies", []Source{"reconcile", "flow"}},
	{"demands", []Source{"flow", "ledger"}},
	{"units", []Source{"flow", "ledger", "train", "agent", "reconcile"}},
	{"train", []Source{"train", "flow"}},
	{"recent", []Source{"flow", "ledger", "reconcile"}},
	{"usage", []Source{"telemetry", "agent"}},
	{"conversations", []Source{"intake"}},
}

// TestBlockSourcesFollowDesign checks that the block names, their order and
// the sources each block watches are those of the design, and that every
// source is watched by some block.
func TestBlockSourcesFollowDesign(t *testing.T) {
	var want []BlockName
	for _, b := range designBlocks {
		want = append(want, b.name)
	}
	if got := BlockNames(); !slices.Equal(got, want) {
		t.Errorf("BlockNames() = %v, want %v", got, want)
	}

	used := map[Source]bool{}
	for _, b := range designBlocks {
		got := SourcesOf(b.name)
		if !slices.Equal(got, b.sources) {
			t.Errorf("SourcesOf(%q) = %v, want %v", b.name, got, b.sources)
		}
		for _, s := range got {
			used[s] = true
		}
	}

	sources := Sources()
	wantSources := []Source{"external", "train", "ledger", "agent", "telemetry", "flow", "reconcile", "intake"}
	if !slices.Equal(sources, wantSources) {
		t.Errorf("Sources() = %v, want %v", sources, wantSources)
	}
	for _, s := range sources {
		if !used[s] {
			t.Errorf("source %q is watched by no block", s)
		}
	}
	if len(used) != len(sources) {
		t.Errorf("blocks watch %d sources, Sources() lists %d", len(used), len(sources))
	}

	if got := SourcesOf("unknown"); got != nil {
		t.Errorf("SourcesOf(unknown) = %v, want nil", got)
	}

	names := BlockNames()
	names[0] = "changed"
	if BlockNames()[0] != BlockProjects {
		t.Error("changing the slice BlockNames returned changed the next result")
	}
}

// TestNewBlockValueEveryName checks that every block name gives a distinct
// pointer type whose Block is that name, and that an unknown name gives none.
func TestNewBlockValueEveryName(t *testing.T) {
	types := map[reflect.Type]BlockName{}
	for _, name := range BlockNames() {
		v, ok := NewBlockValue(name)
		if !ok || v == nil {
			t.Errorf("NewBlockValue(%q) = %v, %v, want a value and true", name, v, ok)
			continue
		}
		if got := v.Block(); got != name {
			t.Errorf("NewBlockValue(%q).Block() = %q", name, got)
		}
		typ := reflect.TypeOf(v)
		if typ.Kind() != reflect.Pointer {
			t.Errorf("NewBlockValue(%q) is a %s, want a pointer", name, typ)
			continue
		}
		if other, seen := types[typ]; seen {
			t.Errorf("NewBlockValue(%q) and NewBlockValue(%q) are both %s", name, other, typ)
		}
		types[typ] = name
		if elem, ok := reflect.ValueOf(v).Elem().Interface().(BlockValue); !ok || elem.Block() != name {
			t.Errorf("the value %s does not implement BlockValue with Block() %q", typ.Elem(), name)
		}
	}

	if v, ok := NewBlockValue("unknown"); ok || v != nil {
		t.Errorf("NewBlockValue(unknown) = %v, %v, want nil, false", v, ok)
	}
}
