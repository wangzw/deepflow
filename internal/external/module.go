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
	// ProjectRoots are the directories the deployer keeps projects in: at
	// least one, each an absolute, clean path.
	ProjectRoots []string
	// MemoryRoot is the parent directory of the projects' memory directories:
	// an absolute, clean path.
	MemoryRoot string
}

// Validate reports every problem of o in one error, or returns nil.
func (o Options) Validate() error {
	var errs []error
	if len(o.ProjectRoots) == 0 {
		errs = append(errs, errors.New("external options: ProjectRoots needs at least one directory"))
	}
	for i, root := range o.ProjectRoots {
		errs = append(errs, dirProblems(fmt.Sprintf("ProjectRoots[%d]", i), root)...)
	}
	errs = append(errs, dirProblems("MemoryRoot", o.MemoryRoot)...)
	return errors.Join(errs...)
}

// dirProblems names what keeps dir, the value of field, from being an
// absolute, clean path.
func dirProblems(field, dir string) []error {
	if dir == "" {
		return []error{fmt.Errorf("external options: %s is required", field)}
	}
	var errs []error
	if !filepath.IsAbs(dir) {
		errs = append(errs, fmt.Errorf("external options: %s %q is not an absolute path", field, dir))
	}
	if filepath.Clean(dir) != dir {
		errs = append(errs, fmt.Errorf("external options: %s %q is not clean", field, dir))
	}
	return errs
}
