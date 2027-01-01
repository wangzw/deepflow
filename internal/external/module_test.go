package external_test

import (
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/external"
)

// TestOptionsValidate checks that valid options pass and that every problem
// of ProjectRoots and MemoryRoot is named in the one error returned.
func TestOptionsValidate(t *testing.T) {
	roots := []string{"/srv/projects"}
	for _, o := range []external.Options{
		{ProjectRoots: roots, MemoryRoot: "/var/lib/deepflow/memory"},
		{ProjectRoots: []string{"/srv/a", "/"}, MemoryRoot: "/"},
	} {
		if err := o.Validate(); err != nil {
			t.Errorf("%+v: %v", o, err)
		}
	}

	cases := []struct {
		name string
		o    external.Options
		want []string
	}{
		{"memory root missing", external.Options{ProjectRoots: roots}, []string{"MemoryRoot is required"}},
		{"memory root relative", external.Options{ProjectRoots: roots, MemoryRoot: "memory"}, []string{
			`MemoryRoot "memory" is not an absolute path`,
		}},
		{"memory root not clean", external.Options{ProjectRoots: roots, MemoryRoot: "/var/lib//memory"}, []string{
			`MemoryRoot "/var/lib//memory" is not clean`,
		}},
		{"memory root trailing slash", external.Options{ProjectRoots: roots, MemoryRoot: "/var/lib/memory/"}, []string{
			`MemoryRoot "/var/lib/memory/" is not clean`,
		}},
		{"memory root relative and not clean", external.Options{ProjectRoots: roots, MemoryRoot: "memory/../other"}, []string{
			`MemoryRoot "memory/../other" is not an absolute path`,
			`MemoryRoot "memory/../other" is not clean`,
		}},
		{"no project root", external.Options{MemoryRoot: "/memory"}, []string{"ProjectRoots needs at least one directory"}},
		{"project roots wrong", external.Options{ProjectRoots: []string{"/srv/a", "", "projects", "/srv/b/"}, MemoryRoot: "/memory"}, []string{
			"ProjectRoots[1] is required",
			`ProjectRoots[2] "projects" is not an absolute path`,
			`ProjectRoots[3] "/srv/b/" is not clean`,
		}},
		{"everything missing", external.Options{}, []string{
			"ProjectRoots needs at least one directory",
			"MemoryRoot is required",
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := c.o.Validate()
			if err == nil {
				t.Fatalf("Validate() = nil, want an error naming %q", c.want)
			}
			for _, w := range c.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("Validate() = %q, want it to contain %q", err, w)
				}
			}
			if strings.Contains(err.Error(), "ProjectRoots[0]") {
				t.Errorf("Validate() = %q names the valid first project root", err)
			}
		})
	}
}
