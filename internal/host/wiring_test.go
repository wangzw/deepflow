package host

import (
	"reflect"
	"slices"
	"testing"

	"github.com/vislake/speed/pkg/core"
)

// TestWiredRequirementsProvided checks that every capability a module of the
// production wiring list requires, when the root package of another wired
// business module declares it, is provided by a module of that module's
// entry. Nothing in the service meets such a requirement otherwise, while the
// test kit's stand-ins would meet it in every assembled test.
func TestWiredRequirementsProvided(t *testing.T) {
	in := wireInput{cfg: asmConfig(t), listenersOpen: make(chan struct{})}
	built := make(map[string][]core.Module, len(wiring))
	for _, e := range wiring {
		modules, err := e.build(in)
		if err != nil {
			t.Fatalf("building the entry of %s: %v", e.module, err)
		}
		built[e.module] = modules
	}
	provides := func(modules []core.Module, token core.Token) bool {
		return slices.ContainsFunc(modules, func(m core.Module) bool {
			return slices.ContainsFunc(m.Provides, func(p core.Provision) bool {
				return reflect.TypeOf(p.Token) == reflect.TypeOf(token)
			})
		})
	}
	for _, e := range wiring {
		for _, m := range built[e.module] {
			for _, r := range m.Requires {
				declarer, ok := asmBusinessModule(r.Token)
				if !ok || declarer == e.module {
					continue
				}
				if providers, wired := built[declarer]; wired && !provides(providers, r.Token) {
					t.Errorf("module %s requires %s, which the wired module %s declares and does not provide",
						m.Name, reflect.TypeOf(r.Token).Elem(), declarer)
				}
			}
		}
	}
}
