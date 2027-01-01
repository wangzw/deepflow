package results

import (
	"fmt"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
)

// Reply answers one question or user message.
type Reply = kinds.Reply

// catalog is where Check finds kinds and decodes results: the registered
// kinds, or test kinds in this package's tests.
type catalog struct {
	lookup func(kinds.Name) (kinds.Spec, bool)
	decode func([]byte) (kinds.Result, error)
}

var registered = catalog{lookup: kinds.Lookup, decode: kinds.Decode}

// kindOf reads the kind member of the result object and returns the spec of
// that kind when it is allowed and known. Otherwise the error says why and
// names the allowed kinds.
func (c catalog) kindOf(obj map[string]any, allowed []string) (kinds.Spec, *InvalidError) {
	fail := func(message string) (kinds.Spec, *InvalidError) {
		sorted := slices.Sorted(slices.Values(allowed))
		return kinds.Spec{}, &InvalidError{Problems: []Problem{{
			Path:    "/kind",
			Message: message + "; allowed: " + strings.Join(sorted, ", "),
		}}}
	}
	v, ok := obj["kind"]
	if !ok {
		return fail(`required field "kind" is missing`)
	}
	name, ok := v.(string)
	switch {
	case !ok:
		return fail("expected string, got " + typeOf(v))
	case !slices.Contains(allowed, name):
		return fail(fmt.Sprintf("kind %q is not allowed here", name))
	}
	spec, ok := c.lookup(kinds.Name(name))
	if !ok {
		return fail(fmt.Sprintf("kind %q is unknown to this program", name))
	}
	return spec, nil
}
