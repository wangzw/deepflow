package intake

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

// queryKindRegistry holds every kind the query tools reach, under its name.
// It does not change after newQueryKindRegistry returns, so it is safe for
// concurrent use without a lock.
type queryKindRegistry struct {
	byName map[string]queryRegisteredKind
	// sorted holds the same kinds ordered by name.
	sorted []queryRegisteredKind
}

// queryRegisteredKind is a kind with the descriptor it gave when it was
// registered.
type queryRegisteredKind struct {
	kind querykind.Kind
	desc querykind.Descriptor
}

// newQueryKindRegistry registers kinds. Every descriptor must pass
// querykind.Validate and every name must be unique; a repeated name is
// reported with the modules of both kinds. All problems come back in one
// error, and then no registry is returned.
func newQueryKindRegistry(kinds ...querykind.Kind) (*queryKindRegistry, error) {
	r := &queryKindRegistry{byName: make(map[string]queryRegisteredKind, len(kinds))}
	var errs []error
	for i, k := range kinds {
		if k == nil {
			errs = append(errs, fmt.Errorf("kind %d is nil", i))
			continue
		}
		d := k.Descriptor()
		if err := querykind.Validate(d); err != nil {
			errs = append(errs, err)
		}
		if first, ok := r.byName[d.Name]; ok {
			errs = append(errs, fmt.Errorf("kind %q is registered by module %q and by module %q", d.Name, first.desc.Module, d.Module))
			continue
		}
		rk := queryRegisteredKind{kind: k, desc: d}
		r.byName[d.Name] = rk
		r.sorted = append(r.sorted, rk)
	}
	if len(errs) > 0 {
		return nil, fmt.Errorf("intake: query kinds: %w", errors.Join(errs...))
	}
	slices.SortFunc(r.sorted, func(a, b queryRegisteredKind) int { return strings.Compare(a.desc.Name, b.desc.Name) })
	return r, nil
}

// lookup returns the kind registered under name and its descriptor. An
// unknown name gives an error wrapping querykind.ErrUnknownKind.
func (r *queryKindRegistry) lookup(name string) (querykind.Kind, querykind.Descriptor, error) {
	rk, ok := r.byName[name]
	if !ok {
		return nil, querykind.Descriptor{}, fmt.Errorf("%w: %q", querykind.ErrUnknownKind, name)
	}
	return rk.kind, rk.desc, nil
}

// descriptors returns the descriptor of every registered kind, sorted by
// name.
func (r *queryKindRegistry) descriptors() []querykind.Descriptor {
	out := make([]querykind.Descriptor, len(r.sorted))
	for i, rk := range r.sorted {
		out[i] = rk.desc
	}
	return out
}
