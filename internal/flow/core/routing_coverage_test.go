package core_test

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/tablecheck"
)

type designRow struct {
	table core.Table
	input core.TableInput
}

// unroutedRows are the first cells of design-flow's tables that no input
// routes to, each with the reason.
var unroutedRows = map[designRow]string{
	{core.TableUnits, "新版本成为当前版本"}: "the rules applying a batch's validation or the dispatcher's plan check (计划的生效) make a version current; no input is this",
	{core.TableUnits, "新版本没有通过"}:   "the rules applying a batch's validation or the dispatcher's plan check (计划的生效) find a version failed; no input is this",
	{core.TableTasks, "迭代到上限"}:     "the engine's own round count reaches the limit as the rules register 验收不通过; no input is this",
}

func stateRowInputs[S comparable](rows []tablecheck.StateRow[S]) []core.TableInput {
	out := make([]core.TableInput, len(rows))
	for i, r := range rows {
		out[i] = r.Input
	}
	return out
}

// TestRoutesReachDesignRows checks, over the inputs of TestRouteInputs and
// TestRouteUnitWorkResults and every action result, that each route to a
// table names a first cell of that design-flow table, that each route
// outside the tables names an input of "输入的清单", and that every first
// cell is reached unless unroutedRows lists it.
func TestRoutesReachDesignRows(t *testing.T) {
	data, err := os.ReadFile(designFlow)
	if err != nil {
		t.Fatalf("read the design: %v", err)
	}
	tables, err := tablecheck.Parse(data)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	first := map[core.Table][]core.TableInput{
		core.TableUnits:   tables.Unit.Inputs,
		core.TableTasks:   stateRowInputs(tables.Task.Rows),
		core.TableReports: stateRowInputs(tables.Report.Rows),
		core.TableFaults:  stateRowInputs(tables.Fault.Rows),
	}
	for _, r := range tables.Dispatcher.Rows {
		first[core.TableDispatcher] = append(first[core.TableDispatcher], r.Input)
	}
	names := make(map[core.TableInput]bool)
	for _, s := range tables.Sections {
		if s.Title != "输入的清单" || len(s.Tables) == 0 {
			continue
		}
		for _, r := range s.Tables[0].Rows {
			for _, n := range strings.Split(r.Cells[1], "；") {
				names[core.TableInput(n)] = true
			}
		}
	}
	if len(names) == 0 {
		t.Fatal(`no inputs read under "输入的清单"`)
	}
	inputs := everyActionResult()
	for _, c := range slices.Concat(controlCases(), eventCases(), laterCases(), resultCases(), actionCases(), unitWorkCases()) {
		inputs = append(inputs, c.in)
	}
	reached := make(map[designRow]bool)
	for _, in := range inputs {
		routes, err := core.RouteInput(in, routingProject())
		if err != nil {
			t.Errorf("%s: %v", in.Kind, err)
		}
		for _, r := range routes {
			switch {
			case r.Table == core.TableTrigger:
			case r.Table == core.TableOther && !names[r.Input]:
				t.Errorf("%s: %q is not an input of 输入的清单", in.Kind, r.Input)
			case r.Table != core.TableOther && !slices.Contains(first[r.Table], r.Input):
				t.Errorf("%s: %q is not a first cell of the %s table", in.Kind, r.Input, r.Table)
			default:
				reached[designRow{r.Table, r.Input}] = true
			}
		}
	}
	for table, cells := range first {
		for _, c := range cells {
			if _, listed := unroutedRows[designRow{table, c}]; listed == reached[designRow{table, c}] {
				t.Errorf("%s %q: reached %v, listed as unrouted %v", table, c, reached[designRow{table, c}], listed)
			}
		}
	}
	for row := range unroutedRows {
		if !slices.Contains(first[row.table], row.input) {
			t.Errorf("unrouted row %s %q is not a first cell", row.table, row.input)
		}
	}
}
