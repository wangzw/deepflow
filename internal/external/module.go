package external

import (
	"errors"
	"fmt"
	"path/filepath"
)

// ModuleName is the name under which the external module is registered.
const ModuleName = "external"

// Options holds the service-level settings external takes from host. There
// are no defaults: host supplies every value.
type Options struct {
	// MemoryRoot is the parent directory of the projects' memory directories:
	// an absolute, clean path.
	MemoryRoot string
}

// Validate reports every problem of o in one error, or returns nil.
func (o Options) Validate() error {
	if o.MemoryRoot == "" {
		return errors.New("external options: MemoryRoot is required")
	}
	var errs []error
	if !filepath.IsAbs(o.MemoryRoot) {
		errs = append(errs, fmt.Errorf("external options: MemoryRoot %q is not an absolute path", o.MemoryRoot))
	}
	if filepath.Clean(o.MemoryRoot) != o.MemoryRoot {
		errs = append(errs, fmt.Errorf("external options: MemoryRoot %q is not clean", o.MemoryRoot))
	}
	return errors.Join(errs...)
}
