package external_test

import (
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/external"
)

// TestOptionsValidate checks that valid options pass and that every problem
// of MemoryRoot is named in the one error returned.
func TestOptionsValidate(t *testing.T) {
	for _, root := range []string{"/var/lib/deepflow/memory", "/"} {
		if err := (external.Options{MemoryRoot: root}).Validate(); err != nil {
			t.Errorf("MemoryRoot %q: %v", root, err)
		}
	}

	cases := []struct {
		name string
		root string
		want []string
	}{
		{"missing", "", []string{"MemoryRoot is required"}},
		{"relative", "memory", []string{`MemoryRoot "memory" is not an absolute path`}},
		{"not clean", "/var/lib//memory", []string{`MemoryRoot "/var/lib//memory" is not clean`}},
		{"trailing slash", "/var/lib/memory/", []string{`MemoryRoot "/var/lib/memory/" is not clean`}},
		{"relative and not clean", "memory/../other", []string{
			`MemoryRoot "memory/../other" is not an absolute path`,
			`MemoryRoot "memory/../other" is not clean`,
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := external.Options{MemoryRoot: c.root}.Validate()
			if err == nil {
				t.Fatalf("Validate() = nil, want an error naming %q", c.want)
			}
			for _, w := range c.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("Validate() = %q, want it to contain %q", err, w)
				}
			}
		})
	}
}
