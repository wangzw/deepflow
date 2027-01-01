package core

import "slices"

// Table is where the registration stage looks up the rule of a route.
type Table string

// The tables: the total table of design-flow "单元的判定表"; the table of
// inputs of "任务的判定表"; the table of "跨项目的报告的判定表"; the table of
// the dispatcher queue of "任务的判定表"; the table of steps of "目标分支故障";
// the inputs outside the decision tables, named as the text after the table
// of "输入的清单" names them; and no table, for an input that only makes
// the engine decide its object again.
const (
	TableUnits      Table = "units"
	TableTasks      Table = "tasks"
	TableReports    Table = "reports"
	TableDispatcher Table = "dispatcher"
	TableFaults     Table = "faults"
	TableOther      Table = "other"
	TableTrigger    Table = "trigger"
)

var tables = []Table{TableUnits, TableTasks, TableReports, TableDispatcher, TableFaults, TableOther, TableTrigger}

// Valid reports whether t is one of the constants.
func (t Table) Valid() bool { return slices.Contains(tables, t) }

// String returns the text of t.
func (t Table) String() string { return string(t) }

// Values returns every table in declaration order.
func (Table) Values() []Table { return slices.Clone(tables) }

// ParseTable accepts exactly the texts of the constants; any other text is
// ErrInvalid.
func ParseTable(s string) (Table, error) { return parseEnum("table", tables, s) }

// Route is one registration of an input: the table and row that handle it
// and the object it is about.
type Route struct {
	Table Table
	// Input is the row's first cell, for TableOther the input's name. It is
	// empty exactly for TableTrigger, which has no row: registration does
	// nothing and the object is decided again.
	Input TableInput
	// Object is the object the rule decides about.
	Object ObjectRef
	// Item is the index of the result item the route came from, 0 for an
	// input of one item.
	Item int
}

// Validate returns ErrInvalid, naming the field, when Table is not valid;
// when Input is set for TableTrigger, or for another table is empty, has
// surrounding spaces or contains "|"; when Object fails ObjectRef.Validate
// or, for the unit, task, report and fault tables, is not a unit, task,
// report or target branch; or when Item is negative.
func (r Route) Validate() error {
	if !r.Table.Valid() {
		return invalid("table %q", r.Table)
	}
	if r.Table == TableTrigger {
		if r.Input != "" {
			return invalid("table input %q on a trigger route", r.Input)
		}
	} else if _, err := cellName(r.Input, nil, true); err != nil {
		return err
	}
	if err := r.Object.Validate(); err != nil {
		return err
	}
	if want, ok := tableObjects[r.Table]; ok && r.Object.Kind != want {
		return invalid("object kind %q for table %s, want %q", r.Object.Kind, r.Table, want)
	}
	if r.Item < 0 {
		return invalid("item %d", r.Item)
	}
	return nil
}

var tableObjects = map[Table]ObjectKind{
	TableUnits:   ObjectUnit,
	TableTasks:   ObjectTask,
	TableReports: ObjectReport,
	TableFaults:  ObjectTargetBranch,
}
