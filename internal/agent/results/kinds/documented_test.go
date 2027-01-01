package kinds_test

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
)

const designAgentDoc = "../../../../docs/design/modules/design-agent.md"

// tableColumn returns the backquoted cell of the given column of the table
// whose header row starts with header, one entry per body row.
func tableColumn(t *testing.T, doc, header string, column int) []string {
	t.Helper()
	lines := strings.Split(doc, "\n")
	start := slices.IndexFunc(lines, func(l string) bool { return strings.HasPrefix(l, header) })
	if start < 0 {
		t.Fatalf("table with header %q not found", header)
	}
	var cells []string
	for _, l := range lines[start+2:] {
		if !strings.HasPrefix(l, "|") {
			break
		}
		cols := strings.Split(strings.Trim(l, "|"), "|")
		if column >= len(cols) {
			t.Fatalf("row %q has no column %d", l, column)
		}
		cells = append(cells, strings.Trim(strings.TrimSpace(cols[column]), "`"))
	}
	return cells
}

func TestKindsDocumented(t *testing.T) {
	raw, err := os.ReadFile(designAgentDoc)
	if err != nil {
		t.Fatal(err)
	}
	doc := string(raw)

	var want []string
	for _, s := range kinds.All() {
		want = append(want, string(s.Name))
	}
	got := tableColumn(t, doc, "| 会话 | 种类 |", 1)
	slices.Sort(want)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("kind table lists %v, registry has %v", got, want)
	}

	var wantOutcomes []string
	for _, o := range kinds.Outcomes() {
		wantOutcomes = append(wantOutcomes, string(o))
	}
	gotOutcomes := tableColumn(t, doc, "| 标识 | 结论 |", 0)
	slices.Sort(wantOutcomes)
	slices.Sort(gotOutcomes)
	if !slices.Equal(gotOutcomes, wantOutcomes) {
		t.Errorf("outcome table lists %v, Outcomes() has %v", gotOutcomes, wantOutcomes)
	}
}
