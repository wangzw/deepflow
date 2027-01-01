package host

import (
	"maps"
	"slices"

	"github.com/vislake/speed/pkg/core"

	"github.com/wangzw/deepflow/internal/external"
	externalassembly "github.com/wangzw/deepflow/internal/external/assembly"
)

// wireExternal returns the external module with the project roots and the
// memory root of in.cfg, or an error naming every value that is not an
// absolute, clean path.
func wireExternal(in wireInput) ([]core.Module, error) {
	o := externalOptions(in.cfg.Paths)
	if err := o.Validate(); err != nil {
		return nil, err
	}
	return []core.Module{externalassembly.Module(o)}, nil
}

// externalOptions returns external's options for p, the project roots ordered
// by root name.
func externalOptions(p PathsConfig) external.Options {
	var roots []string
	for _, name := range slices.Sorted(maps.Keys(p.ProjectRoots)) {
		roots = append(roots, p.ProjectRoots[name])
	}
	return external.Options{ProjectRoots: roots, MemoryRoot: p.MemoryRoot}
}
