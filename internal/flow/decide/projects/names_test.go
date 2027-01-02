package projects_test

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/projects"
)

const designFlow = "../../../../docs/design/modules/design-flow.md"

// inputItems returns the items of the table of design-flow "输入的清单": the
// cells after the first column, split at the full-width semicolons.
func inputItems(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(designFlow)
	if err != nil {
		t.Fatalf("read the design: %v", err)
	}
	lines := strings.Split(string(data), "\n")
	i := slices.Index(lines, "### 输入的清单")
	if i < 0 {
		t.Fatal(`heading "### 输入的清单" not found`)
	}
	var items []string
	for ; i < len(lines) && !strings.HasPrefix(lines[i], "|"); i++ {
	}
	for ; i < len(lines) && strings.HasPrefix(lines[i], "|"); i++ {
		if cells := strings.Split(strings.Trim(lines[i], "|"), "|"); len(cells) == 2 {
			for _, item := range strings.Split(strings.TrimSpace(cells[1]), "；") {
				items = append(items, strings.TrimSpace(item))
			}
		}
	}
	return items
}

// TestProjectNamesInDesign checks that every name Register adds is an item of
// the table of design-flow "输入的清单" and that the row of every rule is
// written design-flow#<heading>|<name>.
func TestProjectNamesInDesign(t *testing.T) {
	var r core.Rules
	if err := projects.Register(&r); err != nil {
		t.Fatalf("Register: %v", err)
	}
	items := inputItems(t)
	for _, name := range r.Other.Cells() {
		if !slices.Contains(items, string(name)) {
			t.Errorf("%s is not an item of 输入的清单", name)
		}
		e, _ := r.Other.Lookup(name)
		if heading, row, ok := strings.Cut(strings.TrimPrefix(e.Row, "design-flow#"), "|"); !strings.HasPrefix(e.Row, "design-flow#") ||
			!ok || heading == "" || row != string(name) {
			t.Errorf("row %q of %s is not design-flow#<heading>|%s", e.Row, name, name)
		}
	}
	if got := len(r.Other.Cells()); got != 12 {
		t.Errorf("Register adds %d names, want the 4 of grants and policy and the 8 of sandbox and fetch", got)
	}
}
