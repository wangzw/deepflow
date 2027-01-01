package tablecheck

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// Problem is a defect of the decision tables: a cell with no row or with two,
// a row that matches no cell, or a header or name that does not map.
type Problem struct {
	// Table is the heading the table is under.
	Table string
	// Row is the row's first cell; empty for the table as a whole.
	Row string
	// Cell is "<input>/<state>" for a cell of the total table of
	// "单元的判定表", an input, a state or a header cell; empty when the
	// problem is the row's first cell.
	Cell string
	// Line is the line of the row or header, 0 when there is none.
	Line int
	// Detail says what is wrong.
	Detail string
}

// Tables are the sections of a document and the typed views of the decision
// tables of design-flow read from them.
type Tables struct {
	// Sections are the document's headings in order, the first holding the
	// text before the first heading.
	Sections []Section
	// Unit is the total table of "单元的判定表" and the tables it designates.
	Unit UnitTables
	// Task is the table of inputs of "任务的判定表".
	Task StateTable[flow.TaskState]
	// Dispatcher is the table of the dispatcher queue under "任务的判定表".
	Dispatcher DispatcherTable
	// Report is the table of "跨项目的报告的判定表".
	Report StateTable[flow.ReportProgress]
	// Fault is the table of steps of "目标分支故障".
	Fault StateTable[core.FaultStep]
	// UnitNext is the table of "单元的下一步".
	UnitNext NextTable[flow.UnitState]
	// TaskNext is the table of states of "任务的判定表".
	TaskNext NextTable[flow.TaskState]

	problems report
}

// UnitTables is the total table of "单元的判定表" with the tables it
// designates.
type UnitTables struct {
	// Heading is the heading the total table is under.
	Heading string
	// Inputs are the total table's rows in order.
	Inputs []core.TableInput
	// States are its columns in order.
	States []flow.UnitState
	// Cells holds each cell's designation.
	Cells map[core.UnitCell]core.Where
	// Own are the states' own tables (本), one per subsection.
	Own []InputTable
	// General, Late and Impossible are the tables of 通, 迟 and 否.
	General, Late, Impossible InputTable
	// Train are the tables of 列.
	Train TrainTables
}

// OwnTable returns the own table of state s and whether s has one.
func (u *UnitTables) OwnTable(s flow.UnitState) (InputTable, bool) {
	i := slices.IndexFunc(u.Own, func(t InputTable) bool { return slices.Contains(t.States, s) })
	if i < 0 {
		return InputTable{}, false
	}
	return u.Own[i], true
}

// InputTable is a table the total table designates, with the inputs each row
// names.
type InputTable struct {
	// Heading is the heading the table is under.
	Heading string
	// States are the states a state's own table holds, as its heading names
	// them; nil for the other tables.
	States []flow.UnitState
	// Rows are the table's rows in order.
	Rows []InputRow
}

// InputRow is a row of a table the total table designates.
type InputRow struct {
	// Line is the row's line.
	Line int
	// Text is the first cell as written.
	Text string
	// Inputs are the inputs of the total table the first cell names.
	Inputs []core.TableInput
	// States are the states the row holds: the second column of the tables
	// of late and impossible inputs, the heading's states in a state's own
	// table; nil elsewhere.
	States []flow.UnitState
}

// TrainTables are the event table and the operation table of
// "与合并列车交界的判定表". A row that carries another name than its input
// in the total table names the input through one alias table.
type TrainTables struct {
	// Heading is the heading the tables are under.
	Heading string
	// EventStates are the event table's state columns in order.
	EventStates []flow.UnitState
	// Events are the event table's rows in order.
	Events []EventRow
	// Operations are the operation table's rows; a row about no unit input
	// has no Inputs.
	Operations []InputRow
}

// EventRow is a row of the event table with the text of each state column.
type EventRow struct {
	InputRow
	// Cells holds the text of each column of EventStates.
	Cells map[flow.UnitState]string
}

// StateTable is a decision table that holds each cell's handling in place:
// one row per input, one column per state.
type StateTable[S comparable] struct {
	// Heading is the heading the table is under.
	Heading string
	// States are the columns in order; a header cell that names two values
	// gives both.
	States []S
	// Rows are the table's rows in order.
	Rows []StateRow[S]
}

// StateRow is a row of a StateTable.
type StateRow[S comparable] struct {
	// Line is the row's line.
	Line int
	// Input is the first cell.
	Input core.TableInput
	// Cells holds each column's designation: WhereImpossible where the text
	// starts with "不会出现", WhereOwn elsewhere; a text "与<列>相同" takes the
	// designation of that column.
	Cells map[S]core.Where
}

// DispatcherTable is the table of the dispatcher queue under "任务的判定表",
// one cell per row.
type DispatcherTable struct {
	// Heading is the heading the table is under.
	Heading string
	// Rows are the table's rows in order.
	Rows []DispatcherRow
}

// DispatcherRow is a row of the DispatcherTable.
type DispatcherRow struct {
	// Line is the row's line.
	Line int
	// Input is the first cell.
	Input core.TableInput
	// Where is WhereImpossible when the handling starts with "不会出现",
	// WhereOwn otherwise.
	Where core.Where
}

// NextTable is a next-step table.
type NextTable[S comparable] struct {
	// Heading is the heading the table is under.
	Heading string
	// Rows are the table's rows in order.
	Rows []NextRow[S]
}

// NextRow is a row of a NextTable.
type NextRow[S comparable] struct {
	// Line is the row's line.
	Line int
	// Position is the row's place in the table, counted from 1.
	Position int
	// Text is the first cell as written.
	Text string
	// States are the valid states the first cell names.
	States []S
}

const (
	headingUnit       = "单元的判定表"
	headingGeneral    = "各状态通用的规定"
	headingLate       = "迟到或重复的输入"
	headingImpossible = "不会出现的输入"
	headingUnitNext   = "单元的下一步"
	headingTask       = "任务的判定表"
	headingReport     = "跨项目的报告的判定表"
	headingTrain      = "与合并列车交界的判定表"
	headingFault      = "目标分支故障"
)

type named[T comparable] struct {
	name  string
	value T
}

type names[T comparable] []named[T]

func (n names[T]) value(name string) (T, bool) {
	for _, e := range n {
		if e.name == name {
			return e.value, true
		}
	}
	var zero T
	return zero, false
}

func (n names[T]) name(v T) string {
	for _, e := range n {
		if e.value == v {
			return e.name
		}
	}
	return fmt.Sprintf("%q", fmt.Sprint(v))
}

// The design's names of the unit states, task states, report progress values,
// fault steps and designations.
var (
	unitStates = names[flow.UnitState]{
		{"待计划", flow.UnitAwaitingPlan},
		{"计划待生效", flow.UnitPlanPending},
		{"待开工", flow.UnitAwaitingStart},
		{"实施中", flow.UnitImplementing},
		{"评审中", flow.UnitInReview},
		{"已批准", flow.UnitApproved},
		{"在合并列车上", flow.UnitOnTrain},
		{"处理上车问题", flow.UnitHandlingTrainReport},
		{"已结束", flow.UnitEnded},
	}
	taskStates = names[flow.TaskState]{
		{"拆解中", flow.TaskDecomposing},
		{"等单元", flow.TaskAwaitingUnits},
		{"验收中", flow.TaskVerifying},
		{"撤回中", flow.TaskWithdrawing},
		{"已结束", flow.TaskEnded},
	}
	reportProgresses = names[flow.ReportProgress]{
		{"评估中", flow.ReportTriaging},
		{"等用户答复", flow.ReportAwaitingUser},
		{"已受理", flow.ReportAccepted},
		{"已有条目在做", flow.ReportExistingItem},
		{"未受理", flow.ReportDeclined},
		{"已完成", flow.ReportCompleted},
		{"已撤回", flow.ReportWithdrawn},
	}
	faultSteps = names[core.FaultStep]{
		{"没有故障", core.FaultNone},
		{"查因中", core.FaultInvestigating},
		{"等 architect 开修复单元", core.FaultAwaitingRepair},
		{"修复中", core.FaultRepairing},
		{"等外部", core.FaultAwaitingExternal},
	}
	designations = names[core.Where]{
		{"本", core.WhereOwn},
		{"通", core.WhereGeneral},
		{"列", core.WhereTrain},
		{"迟", core.WhereLate},
		{"否", core.WhereImpossible},
	}
)

// trainAliases maps each row of the train tables whose name differs from the
// input of the total table it holds to that input.
var trainAliases = map[string]core.TableInput{
	"已让出，因为搁置":   "已让出",
	"已让出，因为下车":   "已让出",
	"交来单元":       "交来和更新单元的结果",
	"更新单元":       "交来和更新单元的结果",
	"答复：带着修正再上车": "答复报告的结果",
	"答复：重试、放行、等前面的处理完、重建、按已落地结束": "答复报告的结果",
	"下车，为返工": "下车的结果",
	"下车，为等待": "下车的结果",
	"下车，为撤销": "下车的结果",
	"搁置一个单元": "搁置和解除的结果",
	"解除一个单元": "搁置和解除的结果",
}

type report []Problem

func (r *report) add(table, row, cell string, line int, format string, args ...any) {
	*r = append(*r, Problem{Table: table, Row: row, Cell: cell, Line: line, Detail: fmt.Sprintf(format, args...)})
}

func cellName(in core.TableInput, s flow.UnitState) string {
	return string(in) + "/" + unitStates.name(s)
}

// Parse reads the headings and pipe tables of data, a Markdown document, and
// the typed views of the decision tables of design-flow. It returns an error
// naming the line when a table has no delimiter row or a row whose number of
// cells differs from its header. What the views cannot read, a missing
// heading or table, a name that maps to no state or a first cell that names
// no input, is not an error: Consistent reports it.
func Parse(data []byte) (*Tables, error) {
	sections, err := readSections(data)
	if err != nil {
		return nil, err
	}
	t := &Tables{Sections: sections}
	t.readUnit()
	t.UnitNext = readNext(t, headingUnitNext, unitStates, flow.UnitEnded)
	t.TaskNext = readNext(t, headingTask, taskStates, flow.TaskEnded)
	t.Task = readStates(t, headingTask, taskStates)
	t.Report = readStates(t, headingReport, reportProgresses)
	t.Fault = readStates(t, headingFault, faultSteps)
	t.Dispatcher = DispatcherTable{Heading: headingTask}
	if tb := t.table(headingTask, func(h []string) bool { return slices.Equal(h, []string{"输入", "处理"}) }); tb != nil {
		for _, r := range tb.Rows {
			t.Dispatcher.Rows = append(t.Dispatcher.Rows, DispatcherRow{Line: r.Line, Input: core.TableInput(r.Cells[0]), Where: inPlace(r.Cells[1])})
		}
	}
	return t, nil
}

func inPlace(text string) core.Where {
	if strings.HasPrefix(text, "不会出现") {
		return core.WhereImpossible
	}
	return core.WhereOwn
}

func firstIs(name string) func([]string) bool {
	return func(h []string) bool { return h[0] == name && len(h) > 1 }
}

// section returns the index of the first section titled title, or -1 after
// reporting it missing.
func (t *Tables) section(title string) int {
	i := slices.IndexFunc(t.Sections, func(s Section) bool { return s.Title == title })
	if i < 0 {
		t.problems.add(title, "", "", 0, "the heading is missing")
	}
	return i
}

// table returns the first table directly under the heading title whose header
// match accepts, or nil after reporting it missing.
func (t *Tables) table(title string, match func([]string) bool) *Table {
	i := t.section(title)
	if i < 0 {
		return nil
	}
	return t.tableIn(&t.Sections[i], match, true)
}

func (t *Tables) tableIn(s *Section, match func([]string) bool, required bool) *Table {
	for k := range s.Tables {
		if match(s.Tables[k].Header) {
			return &s.Tables[k]
		}
	}
	if required {
		t.problems.add(s.Title, "", "", s.Line, "the table is missing")
	}
	return nil
}

// columns maps the header cells after the first to values of n, a cell that
// names several values separated by "、" to each. It reports a name that maps
// to no value, a value named twice, and, when all is set, a value not named.
func columns[T comparable](r *report, title string, tb *Table, n names[T], all bool) [][]T {
	cols := make([][]T, len(tb.Header)-1)
	var seen []T
	for k, h := range tb.Header[1:] {
		for name := range strings.SplitSeq(h, "、") {
			v, ok := n.value(name)
			switch {
			case !ok:
				r.add(title, "", name, tb.Line, "the header cell names no state")
			case slices.Contains(seen, v):
				r.add(title, "", name, tb.Line, "the header names the state twice")
			default:
				seen = append(seen, v)
				cols[k] = append(cols[k], v)
			}
		}
	}
	for _, e := range n {
		if all && !slices.Contains(seen, e.value) {
			r.add(title, "", e.name, tb.Line, "no header cell names the state")
		}
	}
	return cols
}

func (t *Tables) readUnit() {
	u := &t.Unit
	u.Heading, u.Train.Heading = headingUnit, headingTrain
	u.General.Heading, u.Late.Heading, u.Impossible.Heading = headingGeneral, headingLate, headingImpossible
	u.Cells = make(map[core.UnitCell]core.Where)
	i := t.section(headingUnit)
	if i < 0 {
		return
	}
	total := t.tableIn(&t.Sections[i], firstIs("输入"), true)
	if total == nil {
		return
	}
	cols := columns(&t.problems, headingUnit, total, unitStates, true)
	u.States = slices.Concat(cols...)
	for _, r := range total.Rows {
		in := core.TableInput(r.Cells[0])
		if slices.Contains(u.Inputs, in) {
			t.problems.add(headingUnit, r.Cells[0], "", r.Line, "the input has another row")
			continue
		}
		u.Inputs = append(u.Inputs, in)
		for k, states := range cols {
			w, ok := designations.value(r.Cells[k+1])
			for _, s := range states {
				if !ok {
					t.problems.add(headingUnit, r.Cells[0], cellName(in, s), r.Line, "%q is no designation", r.Cells[k+1])
					continue
				}
				u.Cells[core.UnitCell{Input: in, State: s}] = w
			}
		}
	}
	t.readDesignated(i)
	t.readTrain()
}

// readDesignated reads the tables under the subsections of the total table
// at section i.
func (t *Tables) readDesignated(i int) {
	u := &t.Unit
	byLength := slices.Clone(u.Inputs)
	slices.SortFunc(byLength, func(a, b core.TableInput) int { return cmp.Or(cmp.Compare(len(b), len(a)), cmp.Compare(a, b)) })
	var titles []string
	for j := i + 1; j < len(t.Sections) && t.Sections[j].Level > t.Sections[i].Level; j++ {
		s := &t.Sections[j]
		if s.Level != t.Sections[i].Level+1 {
			continue
		}
		titles = append(titles, s.Title)
		switch s.Title {
		case headingGeneral:
			u.General = t.readInputs(s, nil, byLength)
		case headingLate:
			u.Late = t.readInputs(s, nil, byLength)
		case headingImpossible:
			u.Impossible = t.readInputs(s, nil, byLength)
		default:
			if states := t.ownStates(s); states != nil {
				u.Own = append(u.Own, t.readInputs(s, states, byLength))
			}
		}
	}
	for _, h := range []string{headingGeneral, headingLate, headingImpossible} {
		if !slices.Contains(titles, h) {
			t.problems.add(h, "", "", 0, "the heading is missing under %s", headingUnit)
		}
	}
}

// ownStates returns the states whose own table s is: its heading names one
// state, or two joined by "和".
func (t *Tables) ownStates(s *Section) []flow.UnitState {
	var states []flow.UnitState
	for name := range strings.SplitSeq(s.Title, "和") {
		v, ok := unitStates.value(name)
		if !ok {
			t.problems.add(s.Title, "", s.Title, s.Line, "the heading names no state")
			return nil
		}
		if _, dup := t.Unit.OwnTable(v); dup {
			t.problems.add(s.Title, "", name, s.Line, "the state has another own table")
			return nil
		}
		states = append(states, v)
	}
	return slices.Clip(states)
}

// readInputs reads the table under s. In a state's own table every row holds
// states; in the tables of late and impossible inputs a row holds the states
// of its second column.
func (t *Tables) readInputs(s *Section, states []flow.UnitState, byLength []core.TableInput) InputTable {
	it := InputTable{Heading: s.Title, States: states}
	tb := t.tableIn(s, firstIs("输入"), states == nil)
	if tb == nil {
		return it
	}
	for _, r := range tb.Rows {
		row := InputRow{Line: r.Line, Text: r.Cells[0], Inputs: splitInputs(r.Cells[0], byLength), States: states}
		if row.Inputs == nil {
			t.problems.add(s.Title, r.Cells[0], "", r.Line, "the first cell is no list of inputs of the total table")
		}
		if states == nil && s.Title != headingGeneral {
			for name := range strings.SplitSeq(r.Cells[1], "、") {
				v, ok := unitStates.value(name)
				if !ok {
					t.problems.add(s.Title, r.Cells[0], name, r.Line, "the row names no state")
					continue
				}
				row.States = append(row.States, v)
			}
		}
		it.Rows = append(it.Rows, row)
	}
	return it
}

// splitInputs returns the inputs text lists, separated by "、", or nil when
// text is no such list. It takes at each place the first input of byLength,
// sorted longest first, that matches, since some inputs contain "、".
func splitInputs(text string, byLength []core.TableInput) []core.TableInput {
	var out []core.TableInput
	for rest := text; ; {
		i := slices.IndexFunc(byLength, func(in core.TableInput) bool {
			after, ok := strings.CutPrefix(rest, string(in))
			return ok && (after == "" || strings.HasPrefix(after, "、"))
		})
		if i < 0 {
			return nil
		}
		out = append(out, byLength[i])
		rest = rest[len(byLength[i]):]
		if rest == "" {
			return out
		}
		rest = strings.TrimPrefix(rest, "、")
	}
}

func (t *Tables) readTrain() {
	tt := &t.Unit.Train
	i := t.section(headingTrain)
	if i < 0 {
		return
	}
	events := t.tableIn(&t.Sections[i], firstIs("事件"), true)
	ops := t.tableIn(&t.Sections[i], firstIs("操作"), true)
	if events == nil || ops == nil {
		return
	}
	cols := columns(&t.problems, headingTrain, events, unitStates, false)
	tt.EventStates = slices.Concat(cols...)
	for _, r := range events.Rows {
		row := EventRow{InputRow: t.trainRow(r), Cells: make(map[flow.UnitState]string)}
		if row.Inputs == nil {
			t.problems.add(headingTrain, r.Cells[0], "", r.Line, "the event is no input of the total table")
		}
		for k, states := range cols {
			for _, s := range states {
				row.Cells[s] = r.Cells[k+1]
			}
		}
		tt.Events = append(tt.Events, row)
	}
	for _, r := range ops.Rows {
		tt.Operations = append(tt.Operations, t.trainRow(r))
	}
}

func (t *Tables) trainRow(r TableRow) InputRow {
	row := InputRow{Line: r.Line, Text: r.Cells[0]}
	in, ok := trainAliases[r.Cells[0]]
	if !ok {
		in = core.TableInput(r.Cells[0])
	}
	if slices.Contains(t.Unit.Inputs, in) {
		row.Inputs = []core.TableInput{in}
	}
	return row
}

func readStates[S comparable](t *Tables, title string, n names[S]) StateTable[S] {
	st := StateTable[S]{Heading: title}
	tb := t.table(title, func(h []string) bool { return h[0] == "输入" && len(h) > 2 })
	if tb == nil {
		return st
	}
	cols := columns(&t.problems, title, tb, n, true)
	st.States = slices.Concat(cols...)
	for _, r := range tb.Rows {
		row := StateRow[S]{Line: r.Line, Input: core.TableInput(r.Cells[0]), Cells: make(map[S]core.Where)}
		for k, values := range cols {
			w := t.resolve(title, tb, r, k+1)
			for _, v := range values {
				row.Cells[v] = w
			}
		}
		st.Rows = append(st.Rows, row)
	}
	return st
}

// resolve returns the designation of cell k of r: that of the column a text
// "与<列>相同" names, otherwise the one inPlace gives.
func (t *Tables) resolve(title string, tb *Table, r TableRow, k int) core.Where {
	for range tb.Header {
		rest, ok := strings.CutPrefix(r.Cells[k], "与")
		ref, _, same := strings.Cut(rest, "相同")
		if !ok || !same {
			return inPlace(r.Cells[k])
		}
		j := slices.Index(tb.Header, ref)
		if j < 1 {
			t.problems.add(title, r.Cells[0], tb.Header[k], r.Line, "the cell refers to column %q, which the table does not have", ref)
			return core.WhereOwn
		}
		k = j
	}
	t.problems.add(title, r.Cells[0], tb.Header[k], r.Line, "the cell's references form a cycle")
	return core.WhereOwn
}

func readNext[S comparable](t *Tables, title string, n names[S], ended S) NextTable[S] {
	nt := NextTable[S]{Heading: title}
	tb := t.table(title, firstIs("状态"))
	if tb == nil {
		return nt
	}
	var named []S
	for k, r := range tb.Rows {
		row := NextRow[S]{Line: r.Line, Position: k + 1, Text: r.Cells[0]}
		for name := range strings.SplitSeq(r.Cells[0], "、") {
			v, ok := n.value(name)
			if !ok {
				t.problems.add(title, r.Cells[0], name, r.Line, "the row names no state")
				continue
			}
			row.States = append(row.States, v)
		}
		named = append(named, row.States...)
		nt.Rows = append(nt.Rows, row)
	}
	for _, e := range n {
		if e.value != ended && !slices.Contains(named, e.value) {
			t.problems.add(title, "", e.name, tb.Line, "the state has no row")
		}
	}
	return nt
}

// Consistent checks the document against itself (design-flow "单元的判定表"):
// every 迟 cell of the total table is in exactly one row of
// "迟到或重复的输入" and every 否 cell in exactly one row of "不会出现的输入",
// and every cell those rows name is such a cell; every 本 cell has exactly
// one row in its state's own table and every row there is a 本 cell; every
// input with a 通 cell has exactly one row in "各状态通用的规定" and every row
// there has a 通 cell; every 列 cell has a row in the train tables, and a
// cell of the event table the total table does not mark 列 says 迟到 for 迟
// and 不会出现 for 否; the tables of tasks, the dispatcher queue, reports and
// target-branch faults hold each input in one row. It also returns what
// Parse could not read, including a header that does not name every state
// of its table, a state other than 已结束 without a row in a next-step table,
// and a "与<列>相同" naming no column.
func (t *Tables) Consistent() []Problem {
	r := slices.Clone(t.problems)
	repeated(&r, t.Task.Heading, t.Task.Rows, func(x StateRow[flow.TaskState]) (core.TableInput, int) { return x.Input, x.Line })
	repeated(&r, t.Dispatcher.Heading, t.Dispatcher.Rows, func(x DispatcherRow) (core.TableInput, int) { return x.Input, x.Line })
	repeated(&r, t.Report.Heading, t.Report.Rows, func(x StateRow[flow.ReportProgress]) (core.TableInput, int) { return x.Input, x.Line })
	repeated(&r, t.Fault.Heading, t.Fault.Rows, func(x StateRow[core.FaultStep]) (core.TableInput, int) { return x.Input, x.Line })
	u := &t.Unit
	u.listed(&r, u.Late, core.WhereLate, u.States)
	u.listed(&r, u.Impossible, core.WhereImpossible, u.States)
	for _, s := range u.States {
		if _, ok := u.OwnTable(s); ok {
			continue
		}
		for _, in := range u.Inputs {
			if u.Cells[core.UnitCell{Input: in, State: s}] == core.WhereOwn {
				r.add(u.Heading, "", cellName(in, s), 0, "the cell is 本 and the state has no own table")
			}
		}
	}
	for _, own := range u.Own {
		u.listed(&r, own, core.WhereOwn, own.States)
	}
	u.general(&r)
	u.train(&r)
	return r
}

// repeated reports each of rows, the rows of the table under title, whose
// input an earlier row holds.
func repeated[R any](r *report, title string, rows []R, input func(R) (core.TableInput, int)) {
	seen := make(map[core.TableInput]bool, len(rows))
	for _, row := range rows {
		in, line := input(row)
		if seen[in] {
			r.add(title, string(in), "", line, "the input has another row")
		}
		seen[in] = true
	}
}

// listed checks tbl, whose rows name cells of designation want: every cell a
// row names has it, and every cell of it in states is named exactly once.
func (u *UnitTables) listed(r *report, tbl InputTable, want core.Where, states []flow.UnitState) {
	seen := make(map[core.UnitCell]int)
	for _, row := range tbl.Rows {
		for _, in := range row.Inputs {
			for _, s := range row.States {
				c := core.UnitCell{Input: in, State: s}
				seen[c]++
				switch got, ok := u.Cells[c]; {
				case !ok:
					r.add(tbl.Heading, row.Text, cellName(in, s), row.Line, "the total table has no such cell")
				case got != want:
					r.add(tbl.Heading, row.Text, cellName(in, s), row.Line, "the total table gives %s, not %s", designations.name(got), designations.name(want))
				case seen[c] > 1:
					r.add(tbl.Heading, row.Text, cellName(in, s), row.Line, "the cell has another row")
				}
			}
		}
	}
	for _, in := range u.Inputs {
		for _, s := range states {
			c := core.UnitCell{Input: in, State: s}
			if u.Cells[c] == want && seen[c] == 0 {
				r.add(tbl.Heading, "", cellName(in, s), 0, "the cell is %s and has no row", designations.name(want))
			}
		}
	}
}

func (u *UnitTables) general(r *report) {
	hasGeneral := func(in core.TableInput) bool {
		return slices.ContainsFunc(u.States, func(s flow.UnitState) bool {
			return u.Cells[core.UnitCell{Input: in, State: s}] == core.WhereGeneral
		})
	}
	seen := make(map[core.TableInput]int)
	for _, row := range u.General.Rows {
		for _, in := range row.Inputs {
			seen[in]++
			switch {
			case !hasGeneral(in):
				r.add(u.General.Heading, row.Text, string(in), row.Line, "no cell of the input is 通")
			case seen[in] > 1:
				r.add(u.General.Heading, row.Text, string(in), row.Line, "the input has another row")
			}
		}
	}
	for _, in := range u.Inputs {
		if hasGeneral(in) && seen[in] == 0 {
			r.add(u.General.Heading, "", string(in), 0, "the input has 通 cells and no row")
		}
	}
}

func (u *UnitTables) train(r *report) {
	tt := &u.Train
	for _, in := range u.Inputs {
		event := slices.IndexFunc(tt.Events, func(e EventRow) bool { return slices.Contains(e.Inputs, in) })
		op := slices.ContainsFunc(tt.Operations, func(o InputRow) bool { return slices.Contains(o.Inputs, in) })
		for _, s := range u.States {
			if u.Cells[core.UnitCell{Input: in, State: s}] != core.WhereTrain {
				continue
			}
			switch {
			case event < 0 && !op:
				r.add(tt.Heading, "", cellName(in, s), 0, "the cell is 列 and the train tables have no row for it")
			case event >= 0 && !slices.Contains(tt.EventStates, s):
				e := tt.Events[event]
				r.add(tt.Heading, e.Text, cellName(in, s), e.Line, "the cell is 列 and the event table has no column for the state")
			}
		}
	}
	for _, e := range tt.Events {
		for _, in := range e.Inputs {
			for _, s := range tt.EventStates {
				w, text := u.Cells[core.UnitCell{Input: in, State: s}], e.Cells[s]
				if w == core.WhereTrain || w == core.WhereLate && strings.HasPrefix(text, "迟到") ||
					w == core.WhereImpossible && strings.HasPrefix(text, "不会出现") {
					continue
				}
				r.add(tt.Heading, e.Text, cellName(in, s), e.Line, "the total table gives %s and the event table says %q", designations.name(w), text)
			}
		}
	}
}
