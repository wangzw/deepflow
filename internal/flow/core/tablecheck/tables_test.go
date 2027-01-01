package tablecheck_test

import (
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/flow/core/tablecheck"
)

// TestParseTables checks that headings and the tables under each are read,
// code blocks skipped, and a malformed table refused with its line.
func TestParseTables(t *testing.T) {
	const doc = "intro\n" +
		"# Top\n" +
		"| a | b |\n" +
		"|---|:-:|\n" +
		"|  1 | two words |\n" +
		"\n" +
		"## Nested\n" +
		"- item\n" +
		"  | c |\n" +
		"  |---|\n" +
		"  | x |\n" +
		"```\n" +
		"# not a heading\n" +
		"| not | a table |\n" +
		"```\n" +
		"### Deeper\n" +
		"| d | e |\n" +
		"|---|---|\n" +
		"| y | z |\n" +
		"## Back\n"
	tables, err := tablecheck.Parse([]byte(doc))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	want := []tablecheck.Section{
		{},
		{Level: 1, Title: "Top", Line: 2, Tables: []tablecheck.Table{{
			Line: 3, Header: []string{"a", "b"},
			Rows: []tablecheck.TableRow{{Line: 5, Cells: []string{"1", "two words"}}},
		}}},
		{Level: 2, Title: "Nested", Line: 7, Tables: []tablecheck.Table{{
			Line: 9, Header: []string{"c"},
			Rows: []tablecheck.TableRow{{Line: 11, Cells: []string{"x"}}},
		}}},
		{Level: 3, Title: "Deeper", Line: 16, Tables: []tablecheck.Table{{
			Line: 17, Header: []string{"d", "e"},
			Rows: []tablecheck.TableRow{{Line: 19, Cells: []string{"y", "z"}}},
		}}},
		{Level: 2, Title: "Back", Line: 20},
	}
	if !reflect.DeepEqual(tables.Sections, want) {
		t.Errorf("sections\n got %#v\nwant %#v", tables.Sections, want)
	}

	for _, tc := range []struct{ name, doc, line string }{
		{"row with more cells than the header", "# T\n| a | b |\n|---|---|\n| 1 | 2 | 3 |\n", "line 4:"},
		{"no delimiter row", "# T\n| a | b |\n| 1 | 2 |\n", "line 2:"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tablecheck.Parse([]byte(tc.doc))
			if err == nil || !strings.Contains(err.Error(), tc.line) {
				t.Errorf("Parse error = %v, want one naming %q", err, tc.line)
			}
		})
	}
}
