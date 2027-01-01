package ledger

import (
	"reflect"
	"testing"
)

// TestPayloadKinds checks that PayloadFor gives every event kind the zero value
// of its own struct type, whose Kind is that event kind, and nil for an invalid
// kind.
func TestPayloadKinds(t *testing.T) {
	seen := map[reflect.Type]EventKind{}
	for _, k := range EventKind("").Values() {
		p := PayloadFor(k)
		if p == nil {
			t.Errorf("PayloadFor(%s) = nil", k)
			continue
		}
		if p.Kind() != k {
			t.Errorf("PayloadFor(%s).Kind() = %s", k, p.Kind())
		}
		typ := reflect.TypeOf(p)
		if typ.Kind() != reflect.Struct {
			t.Errorf("PayloadFor(%s) is a %s, want a struct value", k, typ.Kind())
		}
		if !reflect.ValueOf(p).IsZero() {
			t.Errorf("PayloadFor(%s) = %#v, want the zero value", k, p)
		}
		if other, ok := seen[typ]; ok {
			t.Errorf("%s and %s share the payload type %s", other, k, typ)
		}
		seen[typ] = k
	}
	if len(seen) != 22 {
		t.Errorf("%d payload types, want 22", len(seen))
	}
	for _, k := range []EventKind{"", "no-such-event"} {
		if p := PayloadFor(k); p != nil {
			t.Errorf("PayloadFor(%q) = %#v, want nil", k, p)
		}
	}
}
