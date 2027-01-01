package tablecheck

import (
	"cmp"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// Report is what Coverage finds.
type Report struct {
	// Problems are the rules that disagree with the document, the cells
	// without a rule of a design row that has rules for other cells, and the
	// cells without a rule of the tables declared complete.
	Problems []Problem
	// Pending are the design rows with no rule for any of their cells, in
	// document order.
	Pending []DesignRow
}

// DesignRow is a row of a decision table.
type DesignRow struct {
	// Table is the heading the table is under.
	Table string
	// Row is the row's first cell.
	Row string
	// Line is the row's line.
	Line int
}

// Coverage checks the rules r registers against the tables t reads
// (design-flow "算法保持的性质和验证", property 1). A rule of the total table
// of "单元的判定表" lies on one of its cells, has the cell's designation, and
// names in Row the designated table's heading and a row there that holds the
// cell. A rule of the tables of "任务的判定表", "跨项目的报告的判定表" and
// "目标分支故障" lies on a cell of its table, is WhereImpossible exactly where
// the cell says 不会出现 and WhereOwn elsewhere, and names the table's heading
// and the input's row. A registered next-step row sits at a position whose
// design row names its state, and its Row names the table's heading. A
// design row, the row of a designated table for cells of the total table,
// has rules for all of its cells or for none; a table under a heading in
// complete, the total table included, for all. Coverage does not check t
// against itself; Consistent does.
func Coverage(t *Tables, r *core.Rules, complete []string) Report {
	c := &coverage{t: t, r: r, placed: placedTables(&t.Unit)}
	rows := c.unitRules()
	rows = append(rows, stateRules(c, &t.Task, taskStates, r.Tasks.Lookup, cellsOf(r.Tasks.Cells(),
		func(k core.TaskCell) (core.TableInput, flow.TaskState) { return k.Input, k.State }))...)
	rows = append(rows, c.dispatcherRules()...)
	rows = append(rows, stateRules(c, &t.Report, reportProgresses, r.Reports.Lookup, cellsOf(r.Reports.Cells(),
		func(k core.ReportCell) (core.TableInput, flow.ReportProgress) { return k.Input, k.Progress }))...)
	rows = append(rows, stateRules(c, &t.Fault, faultSteps, r.Faults.Lookup, cellsOf(r.Faults.Cells(),
		func(k core.FaultCell) (core.TableInput, core.FaultStep) { return k.Input, k.Step }))...)
	rows = append(rows, nextRules(c, &t.UnitNext, unitStates, &r.UnitNext)...)
	rows = append(rows, nextRules(c, &t.TaskNext, taskStates, &r.TaskNext)...)
	return c.finish(rows, complete)
}

type coverage struct {
	t        *Tables
	r        *core.Rules
	placed   []placedTable
	problems report
}

// placedTable is a table the total table designates; a row with no States
// holds its inputs in every state.
type placedTable struct {
	where   core.Where
	heading string
	// states are those of a state's own table; nil for the other tables.
	states []flow.UnitState
	rows   []InputRow
}

func placedTables(u *UnitTables) []placedTable {
	var out []placedTable
	for _, own := range u.Own {
		out = append(out, placedTable{core.WhereOwn, own.Heading, own.States, own.Rows})
	}
	train := placedTable{where: core.WhereTrain, heading: u.Train.Heading}
	for _, e := range u.Train.Events {
		row := e.InputRow
		row.States = u.Train.EventStates
		train.rows = append(train.rows, row)
	}
	train.rows = append(train.rows, u.Train.Operations...)
	return append(out,
		placedTable{where: core.WhereGeneral, heading: u.General.Heading, rows: u.General.Rows},
		placedTable{where: core.WhereLate, heading: u.Late.Heading, rows: u.Late.Rows},
		placedTable{where: core.WhereImpossible, heading: u.Impossible.Heading, rows: u.Impossible.Rows},
		train)
}

func holds(row InputRow, k core.UnitCell) bool {
	return slices.Contains(row.Inputs, k.Input) && (row.States == nil || slices.Contains(row.States, k.State))
}

// designated returns the table that holds the handling of a cell of state s
// with designation w.
func (c *coverage) designated(w core.Where, s flow.UnitState) (placedTable, bool) {
	i := slices.IndexFunc(c.placed, func(p placedTable) bool {
		return p.where == w && (p.states == nil || slices.Contains(p.states, s))
	})
	if i < 0 {
		return placedTable{}, false
	}
	return c.placed[i], true
}

func rowParts(row string) (heading, text string) {
	heading, text, _ = strings.Cut(strings.TrimPrefix(row, "design-flow#"), "|")
	return heading, text
}

// heldRow is a design row with the names of the cells it holds and of those
// without a rule.
type heldRow struct {
	DesignRow
	cells   int
	missing []string
}

func (h *heldRow) cell(name string, ruled bool) {
	h.cells++
	if !ruled {
		h.missing = append(h.missing, name)
	}
}

func (c *coverage) unitRules() []heldRow {
	u := &c.t.Unit
	for _, k := range c.r.Units.Cells() {
		e, _ := c.r.Units.Lookup(k.Input, k.State)
		row, name := string(k.Input), cellName(k.Input, k.State)
		w, ok := u.Cells[k]
		if !ok {
			c.problems.add(u.Heading, row, name, 0, "the total table has no such cell")
			continue
		}
		if e.Where != w {
			c.problems.add(u.Heading, row, name, 0, "the rule is %s and the total table gives %s", designations.name(e.Where), designations.name(w))
		}
		p, ok := c.designated(w, k.State)
		heading, text := rowParts(e.Row)
		switch {
		case !ok:
			c.problems.add(u.Heading, row, name, 0, "the cell is %s and the state has no such table", designations.name(w))
		case heading != p.heading:
			c.problems.add(u.Heading, row, name, 0, "the rule names %q and the cell's handling is under %q", e.Row, p.heading)
		case !slices.ContainsFunc(p.rows, func(r InputRow) bool { return r.Text == text && holds(r, k) }):
			c.problems.add(u.Heading, row, name, 0, "the rule names %q and no such row of %q holds the cell", e.Row, p.heading)
		}
	}
	var rows []heldRow
	for _, p := range c.placed {
		for _, r := range p.rows {
			h := heldRow{DesignRow: DesignRow{p.heading, r.Text, r.Line}}
			for _, in := range r.Inputs {
				for _, s := range u.States {
					k := core.UnitCell{Input: in, State: s}
					if u.Cells[k] == p.where && holds(r, k) {
						_, ok := c.r.Units.Lookup(in, s)
						h.cell(cellName(in, s), ok)
					}
				}
			}
			if h.cells > 0 {
				rows = append(rows, h)
			}
		}
	}
	return rows
}

// inPlace checks rule e of a cell of a table that holds the cell's handling
// in place, in the row of input in, where the cell's designation is w.
func (c *coverage) inPlace(table string, in core.TableInput, cell string, line int, e core.RuleEntry, w core.Where) {
	if e.Where != w {
		c.problems.add(table, string(in), cell, line, "the rule is %s and the cell %s", designations.name(e.Where), designations.name(w))
	}
	if want := "design-flow#" + table + "|" + string(in); e.Row != want {
		c.problems.add(table, string(in), cell, line, "the rule names %q, not %q", e.Row, want)
	}
}

type cellOf[S comparable] struct {
	input core.TableInput
	state S
}

func cellsOf[K any, S comparable](keys []K, split func(K) (core.TableInput, S)) []cellOf[S] {
	out := make([]cellOf[S], 0, len(keys))
	for _, k := range keys {
		in, s := split(k)
		out = append(out, cellOf[S]{in, s})
	}
	return out
}

func stateRules[S comparable](c *coverage, st *StateTable[S], n names[S], lookup func(core.TableInput, S) (core.RuleEntry, bool), cells []cellOf[S]) []heldRow {
	for _, k := range cells {
		e, _ := lookup(k.input, k.state)
		col := n.name(k.state)
		i := slices.IndexFunc(st.Rows, func(r StateRow[S]) bool { return r.Input == k.input })
		if i < 0 {
			c.problems.add(st.Heading, string(k.input), col, 0, "the table has no row for the input")
			continue
		}
		w, ok := st.Rows[i].Cells[k.state]
		if !ok {
			c.problems.add(st.Heading, string(k.input), col, st.Rows[i].Line, "the table has no column for the state")
			continue
		}
		c.inPlace(st.Heading, k.input, col, st.Rows[i].Line, e, w)
	}
	rows := make([]heldRow, 0, len(st.Rows))
	for _, r := range st.Rows {
		h := heldRow{DesignRow: DesignRow{st.Heading, string(r.Input), r.Line}}
		for _, s := range st.States {
			_, ok := lookup(r.Input, s)
			h.cell(n.name(s), ok)
		}
		rows = append(rows, h)
	}
	return rows
}

func (c *coverage) dispatcherRules() []heldRow {
	d := &c.t.Dispatcher
	for _, in := range c.r.Dispatcher.Cells() {
		e, _ := c.r.Dispatcher.Lookup(in)
		i := slices.IndexFunc(d.Rows, func(r DispatcherRow) bool { return r.Input == in })
		if i < 0 {
			c.problems.add(d.Heading, string(in), "", 0, "the table has no row for the input")
			continue
		}
		c.inPlace(d.Heading, in, "", d.Rows[i].Line, e, d.Rows[i].Where)
	}
	rows := make([]heldRow, 0, len(d.Rows))
	for _, r := range d.Rows {
		h := heldRow{DesignRow: DesignRow{d.Heading, string(r.Input), r.Line}}
		_, ok := c.r.Dispatcher.Lookup(r.Input)
		h.cell("", ok)
		rows = append(rows, h)
	}
	return rows
}

func nextRules[S core.NextState](c *coverage, nt *NextTable[S], n names[S], registered *core.NextRows[S]) []heldRow {
	for _, state := range n {
		for _, e := range registered.Rows(state.value) {
			var row NextRow[S]
			if e.Position <= len(nt.Rows) {
				row = nt.Rows[e.Position-1]
			}
			switch {
			case row.Position == 0:
				c.problems.add(nt.Heading, "", state.name, 0, "the table has no row at position %d", e.Position)
			case !slices.Contains(row.States, state.value):
				c.problems.add(nt.Heading, row.Text, state.name, row.Line, "the row at position %d does not name the state", e.Position)
			}
			if heading, _ := rowParts(e.Row); heading != nt.Heading {
				c.problems.add(nt.Heading, row.Text, state.name, row.Line, "the rule at position %d names %q, which is not under the table's heading", e.Position, e.Row)
			}
		}
	}
	rows := make([]heldRow, 0, len(nt.Rows))
	for _, r := range nt.Rows {
		h := heldRow{DesignRow: DesignRow{nt.Heading, r.Text, r.Line}}
		for _, s := range r.States {
			ok := slices.ContainsFunc(registered.Rows(s), func(e core.NextRowEntry) bool { return e.Position == r.Position })
			h.cell(n.name(s), ok)
		}
		rows = append(rows, h)
	}
	return rows
}

// finish reports the design rows with rules for some of their cells, and the
// cells without a rule of the tables in complete, and returns the report with
// the rows that have no rule.
func (c *coverage) finish(rows []heldRow, complete []string) Report {
	t, u := c.t, &c.t.Unit
	known := []string{u.Heading, t.Task.Heading, t.Dispatcher.Heading, t.Report.Heading, t.Fault.Heading, t.UnitNext.Heading, t.TaskNext.Heading}
	for _, p := range c.placed {
		known = append(known, p.heading)
	}
	for _, h := range complete {
		if !slices.Contains(known, h) {
			c.problems.add(h, "", "", 0, "no decision table is under the heading")
		}
	}
	if slices.Contains(complete, u.Heading) {
		for _, in := range u.Inputs {
			for _, s := range u.States {
				if _, ok := c.r.Units.Lookup(in, s); !ok {
					c.problems.add(u.Heading, string(in), cellName(in, s), 0, "the table is complete and the cell has no rule")
				}
			}
		}
	}
	var pending []DesignRow
	for _, h := range rows {
		var detail string
		switch {
		case len(h.missing) == 0:
			continue
		case len(h.missing) < h.cells:
			detail = "the row has rules for other cells and none for this one"
		case slices.Contains(complete, h.Table):
			detail = "the table is complete and the cell has no rule"
		default:
			pending = append(pending, h.DesignRow)
			continue
		}
		for _, cell := range h.missing {
			c.problems.add(h.Table, h.Row, cell, h.Line, "%s", detail)
		}
	}
	slices.SortStableFunc(pending, func(a, b DesignRow) int { return cmp.Compare(a.Line, b.Line) })
	return Report{Problems: c.problems, Pending: pending}
}
