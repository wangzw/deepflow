package tablecheck

import (
	"fmt"
	"strings"
)

// Section is a heading of a Markdown document with the pipe tables between it
// and the next heading.
type Section struct {
	// Level is the number of "#" of the heading; 0 for the text before the
	// first heading.
	Level int
	// Title is the heading's text without the "#".
	Title string
	// Line is the heading's line, counted from 1; 0 before the first heading.
	Line int
	// Tables are the tables directly under the heading, in order.
	Tables []Table
}

// Table is a pipe table: its header and body rows, every cell trimmed.
type Table struct {
	// Line is the header's line.
	Line int
	// Header are the cells of the first row.
	Header []string
	// Rows are the rows after the delimiter row, each with as many cells as
	// Header.
	Rows []TableRow
}

// TableRow is a body row of a Table.
type TableRow struct {
	// Line is the row's line.
	Line int
	// Cells are the row's cells in order.
	Cells []string
}

// readSections splits data into sections, the first holding the text before
// the first heading. Lines inside fenced code blocks are neither headings
// nor table rows. A table is a run of lines that start with "|" after
// indentation, whose second line is the delimiter row.
func readSections(data []byte) ([]Section, error) {
	lines := strings.Split(string(data), "\n")
	sections := []Section{{}}
	fence := ""
	for i := 0; i < len(lines); i++ {
		line := strings.TrimSpace(lines[i])
		switch {
		case fence != "":
			if strings.HasPrefix(line, fence) {
				fence = ""
			}
		case strings.HasPrefix(line, "```") || strings.HasPrefix(line, "~~~"):
			fence = line[:3]
		case strings.HasPrefix(lines[i], "#"):
			title := strings.TrimLeft(lines[i], "#")
			level := len(lines[i]) - len(title)
			if level <= 6 && (title == "" || title[0] == ' ') {
				sections = append(sections, Section{Level: level, Title: strings.TrimSpace(title), Line: i + 1})
			}
		case strings.HasPrefix(line, "|"):
			end := i
			for end < len(lines) && strings.HasPrefix(strings.TrimSpace(lines[end]), "|") {
				end++
			}
			t, err := readTable(lines[i:end], i+1)
			if err != nil {
				return nil, err
			}
			last := &sections[len(sections)-1]
			last.Tables = append(last.Tables, t)
			i = end - 1
		}
	}
	return sections, nil
}

// readTable reads the lines of one table, the first of them at line first.
func readTable(lines []string, first int) (Table, error) {
	t := Table{Line: first, Header: splitRow(lines[0])}
	if len(lines) < 2 || !delimiter(splitRow(lines[1]), len(t.Header)) {
		return Table{}, fmt.Errorf("line %d: the table has no delimiter row", first)
	}
	for k, l := range lines[2:] {
		cells := splitRow(l)
		if len(cells) != len(t.Header) {
			return Table{}, fmt.Errorf("line %d: the row has %d cells, its header %d", first+2+k, len(cells), len(t.Header))
		}
		t.Rows = append(t.Rows, TableRow{Line: first + 2 + k, Cells: cells})
	}
	return t, nil
}

func splitRow(line string) []string {
	s := strings.TrimSpace(line)
	s = strings.TrimSuffix(strings.TrimPrefix(s, "|"), "|")
	cells := strings.Split(s, "|")
	for i, c := range cells {
		cells[i] = strings.TrimSpace(c)
	}
	return cells
}

func delimiter(cells []string, n int) bool {
	if len(cells) != n {
		return false
	}
	for _, c := range cells {
		d := strings.TrimSuffix(strings.TrimPrefix(c, ":"), ":")
		if d == "" || strings.Trim(d, "-") != "" {
			return false
		}
	}
	return true
}
