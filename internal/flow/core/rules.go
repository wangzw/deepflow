package core

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
)

// Where says which table of design-flow holds the handling of a cell of a
// decision table, as the total table of "单元的判定表" designates it.
// The other decision tables hold each cell's handling in place: such a cell
// is WhereOwn, or WhereImpossible when it says the input cannot occur.
type Where string

// The designations: the state's own table (本); the rules common to every
// state (通); the table at the boundary with the merge train (列); late or
// repeated inputs (迟); inputs that cannot occur (否).
const (
	WhereOwn        Where = "own"
	WhereGeneral    Where = "general"
	WhereTrain      Where = "train"
	WhereLate       Where = "late"
	WhereImpossible Where = "impossible"
)

var wheres = []Where{WhereOwn, WhereGeneral, WhereTrain, WhereLate, WhereImpossible}

// Valid reports whether w is one of the constants.
func (w Where) Valid() bool { return slices.Contains(wheres, w) }

// String returns the text of w.
func (w Where) String() string { return string(w) }

// Values returns every designation in declaration order.
func (Where) Values() []Where { return slices.Clone(wheres) }

// ParseWhere accepts exactly the texts of the constants; any other text is
// ErrInvalid.
func ParseWhere(s string) (Where, error) { return parseEnum("designation", wheres, s) }

// TableInput names a row of a decision table of design-flow by its first
// cell, written as the design writes it, for example 送审核对的结果 in the
// total table of "单元的判定表". The registries do not map an Input to rows;
// the line does.
type TableInput string

// RegisterRule is the registration stage's rule of one cell: the plan for in
// about object on s. It is pure and changes neither s nor in.
type RegisterRule func(s *Snapshot, in Input, object ObjectRef) Plan

// RuleEntry is what a registry holds for one cell.
type RuleEntry struct {
	Where Where
	// Row is the design row that holds the cell's handling, written like
	// Plan.Row.
	Row string
	// Rule is nil exactly for WhereImpossible: for such a cell the line
	// records a stall instead of calling a rule.
	Rule RegisterRule
}

type cellRules[C comparable] struct {
	entries map[C]RuleEntry
	cells   []C
}

func (r *cellRules[C]) add(cell C, name string, where Where, row string, rule RegisterRule) error {
	if !where.Valid() {
		return invalid("designation %q of cell %s", where, name)
	}
	if (rule == nil) != (where == WhereImpossible) {
		return invalid("rule present: %v for %s cell %s", rule != nil, where, name)
	}
	if err := validRow(row); err != nil {
		return err
	}
	if _, ok := r.entries[cell]; ok {
		return duplicate("rule of cell %s", name)
	}
	if r.entries == nil {
		r.entries = make(map[C]RuleEntry)
	}
	r.entries[cell] = RuleEntry{Where: where, Row: row, Rule: rule}
	r.cells = append(r.cells, cell)
	return nil
}

func (r *cellRules[C]) lookup(cell C) (RuleEntry, bool) {
	e, ok := r.entries[cell]
	return e, ok
}

func (r *cellRules[C]) list() []C { return slices.Clone(r.cells) }

func cellName(input TableInput, column fmt.Stringer, valid bool) (string, error) {
	s := string(input)
	if s == "" || strings.TrimSpace(s) != s || strings.Contains(s, "|") {
		return "", invalid("table input %q", input)
	}
	if column == nil {
		return s, nil
	}
	if !valid {
		return "", invalid("column %q of table input %s", column, input)
	}
	return s + "/" + column.String(), nil
}

// UnitCell is a cell of the total table of design-flow "单元的判定表".
type UnitCell struct {
	Input TableInput
	State flow.UnitState
}

// UnitRules holds the registration rules of the cells of the total table of
// design-flow "单元的判定表". The zero value is empty and ready to use. Add is
// not safe for concurrent use; once the rules are added, Lookup and Cells
// are.
type UnitRules struct{ r cellRules[UnitCell] }

// Add registers rule for the cell (input, state) with its designation and the
// row that holds its handling. It returns ErrInvalid when input is empty, has
// surrounding spaces or contains "|"; when state or where is not valid; when
// row is not written like Plan.Row; or when rule is nil for a designation
// other than WhereImpossible or set for WhereImpossible. It returns
// ErrDuplicate when the cell already has an entry.
func (u *UnitRules) Add(input TableInput, state flow.UnitState, where Where, row string, rule RegisterRule) error {
	name, err := cellName(input, state, state.Valid())
	if err != nil {
		return err
	}
	return u.r.add(UnitCell{input, state}, name, where, row, rule)
}

// Lookup returns the entry of the cell (input, state) and whether it has one.
func (u *UnitRules) Lookup(input TableInput, state flow.UnitState) (RuleEntry, bool) {
	return u.r.lookup(UnitCell{input, state})
}

// Cells returns the cells that have an entry, in the order they were added.
func (u *UnitRules) Cells() []UnitCell { return u.r.list() }

// TaskCell is a cell of the table of inputs in design-flow "任务的判定表".
type TaskCell struct {
	Input TableInput
	State flow.TaskState
}

// TaskRules holds the registration rules of the cells of the table of inputs
// in design-flow "任务的判定表", with the zero value and concurrency of
// UnitRules.
type TaskRules struct{ r cellRules[TaskCell] }

// Add registers rule for the cell (input, state) and returns the errors of
// UnitRules.Add.
func (t *TaskRules) Add(input TableInput, state flow.TaskState, where Where, row string, rule RegisterRule) error {
	name, err := cellName(input, state, state.Valid())
	if err != nil {
		return err
	}
	return t.r.add(TaskCell{input, state}, name, where, row, rule)
}

// Lookup returns the entry of the cell (input, state) and whether it has one.
func (t *TaskRules) Lookup(input TableInput, state flow.TaskState) (RuleEntry, bool) {
	return t.r.lookup(TaskCell{input, state})
}

// Cells returns the cells that have an entry, in the order they were added.
func (t *TaskRules) Cells() []TaskCell { return t.r.list() }

// ReportCell is a cell of the table in design-flow "跨项目的报告的判定表".
type ReportCell struct {
	Input    TableInput
	Progress flow.ReportProgress
}

// ReportRules holds the registration rules of the cells of the table in
// design-flow "跨项目的报告的判定表", with the zero value and concurrency of
// UnitRules.
type ReportRules struct{ r cellRules[ReportCell] }

// Add registers rule for the cell (input, progress) and returns the errors of
// UnitRules.Add.
func (p *ReportRules) Add(input TableInput, progress flow.ReportProgress, where Where, row string, rule RegisterRule) error {
	name, err := cellName(input, progress, progress.Valid())
	if err != nil {
		return err
	}
	return p.r.add(ReportCell{input, progress}, name, where, row, rule)
}

// Lookup returns the entry of the cell (input, progress) and whether it has
// one.
func (p *ReportRules) Lookup(input TableInput, progress flow.ReportProgress) (RuleEntry, bool) {
	return p.r.lookup(ReportCell{input, progress})
}

// Cells returns the cells that have an entry, in the order they were added.
func (p *ReportRules) Cells() []ReportCell { return p.r.list() }

// FaultCell is a cell of the table of steps in design-flow "目标分支故障".
type FaultCell struct {
	Input TableInput
	Step  FaultStep
}

// FaultRules holds the registration rules of the cells of the table of steps
// in design-flow "目标分支故障", with the zero value and concurrency of
// UnitRules.
type FaultRules struct{ r cellRules[FaultCell] }

// Add registers rule for the cell (input, step) and returns the errors of
// UnitRules.Add.
func (f *FaultRules) Add(input TableInput, step FaultStep, where Where, row string, rule RegisterRule) error {
	name, err := cellName(input, step, step.Valid())
	if err != nil {
		return err
	}
	return f.r.add(FaultCell{input, step}, name, where, row, rule)
}

// Lookup returns the entry of the cell (input, step) and whether it has one.
func (f *FaultRules) Lookup(input TableInput, step FaultStep) (RuleEntry, bool) {
	return f.r.lookup(FaultCell{input, step})
}

// Cells returns the cells that have an entry, in the order they were added.
func (f *FaultRules) Cells() []FaultCell { return f.r.list() }

// DispatcherRules holds the registration rules of the rows of the table of
// the dispatcher queue in design-flow "任务的判定表", one cell per row, with
// the zero value and concurrency of UnitRules.
type DispatcherRules struct{ r cellRules[TableInput] }

// Add registers rule for the row input and returns the errors of
// UnitRules.Add.
func (d *DispatcherRules) Add(input TableInput, where Where, row string, rule RegisterRule) error {
	name, err := cellName(input, nil, true)
	if err != nil {
		return err
	}
	return d.r.add(input, name, where, row, rule)
}

// Lookup returns the entry of the row input and whether it has one.
func (d *DispatcherRules) Lookup(input TableInput) (RuleEntry, bool) {
	return d.r.lookup(input)
}

// Cells returns the rows that have an entry, in the order they were added.
func (d *DispatcherRules) Cells() []TableInput { return d.r.list() }

// OtherRules holds the registration rules of the inputs outside the decision
// tables, one per input named in the text after the table of design-flow
// "输入的清单", with the zero value and concurrency of UnitRules. Every
// entry is WhereOwn.
type OtherRules struct{ r cellRules[TableInput] }

// Add registers rule for the input named input with the row that holds its
// handling. It returns ErrInvalid when input is empty, has surrounding spaces
// or contains "|", when row is not written like Plan.Row, or when rule is
// nil; and ErrDuplicate when the input already has a rule.
func (o *OtherRules) Add(input TableInput, row string, rule RegisterRule) error {
	name, err := cellName(input, nil, true)
	if err != nil {
		return err
	}
	return o.r.add(input, name, WhereOwn, row, rule)
}

// Lookup returns the entry of the input named input and whether it has one.
func (o *OtherRules) Lookup(input TableInput) (RuleEntry, bool) {
	return o.r.lookup(input)
}

// Cells returns the inputs that have an entry, in the order they were added.
func (o *OtherRules) Cells() []TableInput { return o.r.list() }

// NextRule is one row of a next-step table for object on s: the step and
// true when the row's condition holds, false when the line goes on to the
// next row. It is pure.
type NextRule func(s *Snapshot, object ObjectRef) (Next, bool)

// NextRowEntry is a row of a next-step table registered for one state.
type NextRowEntry struct {
	// Position is the row's place in the design's table, counted from 1.
	Position int
	// Row is the design row, written like Plan.Row.
	Row  string
	Rule NextRule
}

// NextState is the state a next-step table is keyed by: flow.UnitState for
// design-flow "单元的下一步", flow.TaskState for the table of states in
// "任务的判定表".
type NextState interface {
	flow.UnitState | flow.TaskState
	Valid() bool
}

// NextRows holds the rows of one next-step table by state. The zero value is
// empty and ready to use. Add is not safe for concurrent use; once the rows
// are added, Rows is.
type NextRows[S NextState] struct {
	byState map[S][]NextRowEntry
}

// Add registers rule as the row at position for state; a design row that
// names several states is added once for each. It returns ErrInvalid when
// state is not valid, position is below 1, row is not written like Plan.Row
// or rule is nil, and ErrDuplicate when state already has a row at position.
func (n *NextRows[S]) Add(state S, position int, row string, rule NextRule) error {
	switch {
	case !state.Valid():
		return invalid("next-step state %q", state)
	case position < 1:
		return invalid("position %d of a next-step row for %s", position, state)
	case rule == nil:
		return invalid("nil next-step rule at %s/%d", state, position)
	}
	if err := validRow(row); err != nil {
		return err
	}
	rows := n.byState[state]
	i, found := slices.BinarySearchFunc(rows, position, func(e NextRowEntry, p int) int { return cmp.Compare(e.Position, p) })
	if found {
		return duplicate("next-step row at %s/%d", state, position)
	}
	if n.byState == nil {
		n.byState = make(map[S][]NextRowEntry)
	}
	n.byState[state] = slices.Insert(rows, i, NextRowEntry{Position: position, Row: row, Rule: rule})
	return nil
}

// Rows returns the rows of state in position order.
func (n *NextRows[S]) Rows(state S) []NextRowEntry { return slices.Clone(n.byState[state]) }

// Precondition reports whether the general preconditions let the advancing
// action of kind k about object go ahead on s (design-flow "单元的下一步",
// "任务的判定表"). The line applies it to advancing actions only, and applies
// of a step what Next.Applied returns for its answer. It is pure.
type Precondition func(s *Snapshot, object ObjectRef, k ActionKind) bool

// Rules gathers the registries the decision units fill and the line reads,
// and the one precondition. The zero value is empty and ready to use.
// Registration is not safe for concurrent use; once it is over, the reads
// are.
type Rules struct {
	Units      UnitRules
	Tasks      TaskRules
	Reports    ReportRules
	Dispatcher DispatcherRules
	Faults     FaultRules
	Other      OtherRules
	Matters    MatterRules
	UnitNext   NextRows[flow.UnitState]
	TaskNext   NextRows[flow.TaskState]

	precondition   Precondition
	proposals      ProposalFunc
	dispatcherNext ProjectNextRule
}

// SetPrecondition registers p. It returns ErrInvalid for a nil p and
// ErrDuplicate when a precondition is already registered.
func (r *Rules) SetPrecondition(p Precondition) error {
	if p == nil {
		return invalid("nil precondition")
	}
	if r.precondition != nil {
		return duplicate("precondition")
	}
	r.precondition = p
	return nil
}

// Precondition returns the registered precondition and whether there is one.
func (r *Rules) Precondition() (Precondition, bool) { return r.precondition, r.precondition != nil }

// SetProposals registers f. It returns ErrInvalid for a nil f and
// ErrDuplicate when a proposal function is already registered.
func (r *Rules) SetProposals(f ProposalFunc) error {
	if f == nil {
		return invalid("nil proposal function")
	}
	if r.proposals != nil {
		return duplicate("proposal function")
	}
	r.proposals = f
	return nil
}

// Proposals returns the registered proposal function and whether there is
// one.
func (r *Rules) Proposals() (ProposalFunc, bool) { return r.proposals, r.proposals != nil }

// SetDispatcherNext registers n. It returns ErrInvalid for a nil n and
// ErrDuplicate when a rule is already registered.
func (r *Rules) SetDispatcherNext(n ProjectNextRule) error {
	if n == nil {
		return invalid("nil dispatcher next rule")
	}
	if r.dispatcherNext != nil {
		return duplicate("dispatcher next rule")
	}
	r.dispatcherNext = n
	return nil
}

// DispatcherNext returns the registered rule and whether there is one.
func (r *Rules) DispatcherNext() (ProjectNextRule, bool) {
	return r.dispatcherNext, r.dispatcherNext != nil
}

// StartOrderFunc returns the units of s that may start, in the order they
// start (design-flow "单元从开工到批准").
type StartOrderFunc func(s *Snapshot) []ids.ItemID

// BranchStartFunc returns the work branch start of unit on s, and false when
// s gives unit no start (design-flow "工作分支的起点").
type BranchStartFunc func(s *Snapshot, unit ids.ItemID) (BranchStart, bool)

// UrgentWaitsFunc returns the urgent units of s that wait for an ordinary
// unit under the conditions of design-flow "目标分支故障".
type UrgentWaitsFunc func(s *Snapshot) []UrgentWait

// UrgentWait is an urgent unit and what it waits for during its target
// branch's fault.
type UrgentWait struct {
	Unit ids.ItemID
	// Paths are the chains of dependencies and waits from Unit to each
	// ordinary unit it waits for, each listing the items in order with both
	// ends included.
	Paths [][]ids.ItemID
}
