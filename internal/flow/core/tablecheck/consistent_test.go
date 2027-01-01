package tablecheck_test

import (
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/tablecheck"
)

const designFlow = "../../../../docs/design/modules/design-flow.md"

func parseDesign(t *testing.T, edits ...edit) *tablecheck.Tables {
	t.Helper()
	data, err := os.ReadFile(designFlow)
	if err != nil {
		t.Fatalf("read design-flow: %v", err)
	}
	doc := string(data)
	for _, e := range edits {
		doc = e(t, doc)
	}
	tables, err := tablecheck.Parse([]byte(doc))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	return tables
}

// TestDesignTablesConsistent checks that design-flow's decision tables are
// read whole and agree with each other.
func TestDesignTablesConsistent(t *testing.T) {
	tables := parseDesign(t)
	for _, p := range tables.Consistent() {
		t.Errorf("%+v", p)
	}

	u := tables.Unit
	if len(u.Inputs) == 0 || len(u.Cells) != len(u.Inputs)*len(u.States) {
		t.Errorf("total table: %d inputs, %d states, %d cells", len(u.Inputs), len(u.States), len(u.Cells))
	}
	for _, v := range []struct {
		name string
		n    int
	}{
		{"own tables", len(u.Own)},
		{"general rows", len(u.General.Rows)},
		{"late rows", len(u.Late.Rows)},
		{"impossible rows", len(u.Impossible.Rows)},
		{"train events", len(u.Train.Events)},
		{"train operations", len(u.Train.Operations)},
		{"task rows", len(tables.Task.Rows)},
		{"dispatcher rows", len(tables.Dispatcher.Rows)},
		{"report rows", len(tables.Report.Rows)},
		{"fault rows", len(tables.Fault.Rows)},
		{"unit next rows", len(tables.UnitNext.Rows)},
		{"task next rows", len(tables.TaskNext.Rows)},
	} {
		if v.n == 0 {
			t.Errorf("%s: none read", v.name)
		}
		t.Logf("%s: %d", v.name, v.n)
	}

	for _, c := range []struct {
		name      string
		got, want any
	}{
		{"unit states", u.States, []flow.UnitState{
			flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart,
			flow.UnitImplementing, flow.UnitInReview, flow.UnitApproved,
			flow.UnitOnTrain, flow.UnitHandlingTrainReport, flow.UnitEnded,
		}},
		{"task states", tables.Task.States, []flow.TaskState{
			flow.TaskDecomposing, flow.TaskAwaitingUnits, flow.TaskVerifying,
			flow.TaskWithdrawing, flow.TaskEnded,
		}},
		{"report progress", tables.Report.States, []flow.ReportProgress{
			flow.ReportTriaging, flow.ReportAwaitingUser, flow.ReportAccepted,
			flow.ReportExistingItem, flow.ReportDeclined, flow.ReportCompleted,
			flow.ReportWithdrawn,
		}},
		{"fault steps", tables.Fault.States, []core.FaultStep{
			core.FaultNone, core.FaultInvestigating, core.FaultAwaitingRepair,
			core.FaultRepairing, core.FaultAwaitingExternal,
		}},
	} {
		if !reflect.DeepEqual(c.got, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, c.got, c.want)
		}
	}
}

// TestConsistencyFindsPlantedErrors checks that each kind of defect planted in
// design-flow is reported with its table, row and cell.
func TestConsistencyFindsPlantedErrors(t *testing.T) {
	const (
		late       = "迟到或重复的输入"
		impossible = "不会出现的输入"
		general    = "各状态通用的规定"
		train      = "与合并列车交界的判定表"
		task       = "任务的判定表"
	)
	for _, tc := range []struct {
		name string
		edit edit
		want []tablecheck.Problem
	}{{
		name: "late cell missing from the late table",
		edit: setCell("| 到点恢复 | 评审中、", 1, "已批准、在合并列车上、处理上车问题、已结束"),
		want: []tablecheck.Problem{{Table: late, Cell: "到点恢复/评审中"}},
	}, {
		name: "impossible cell missing from the impossible table",
		edit: setCell("| 评审的结论 | 待计划、", 1, "待计划、计划待生效"),
		want: []tablecheck.Problem{{Table: impossible, Cell: "评审的结论/待开工"}},
	}, {
		name: "row listed twice",
		edit: addRow("| 撤销单元 | 已结束 |", "| 撤销单元 | 已结束 | 再一次 |"),
		want: []tablecheck.Problem{{Table: late, Row: "撤销单元", Cell: "撤销单元/已结束"}},
	}, {
		name: "late row naming a cell of another designation",
		edit: setCell("| 评审的结论 | 实施中", 1, "实施中、评审中、已批准、在合并列车上、处理上车问题、已结束"),
		want: []tablecheck.Problem{{Table: late, Row: "评审的结论", Cell: "评审的结论/评审中"}},
	}, {
		name: "own row whose cell says general",
		edit: addRow("| 做不下去 | 一条等 architect 处理的搁置；", "| 等答复 | 无 | 无 | 不变 |"),
		want: []tablecheck.Problem{{Table: "实施中", Row: "等答复", Cell: "等答复/实施中"}},
	}, {
		name: "own cell without a row",
		edit: setCell("| 到点再看 | 否", 5, "本"),
		want: []tablecheck.Problem{
			{Table: "评审中", Cell: "到点再看/评审中"},
			{Table: impossible, Row: "可以送审或报告、需要 worktree、到点再看", Cell: "到点再看/评审中"},
		},
	}, {
		name: "general row without a general cell",
		edit: addRow("| 名额或策略参数变化 | 无，只影响以后的判断 |", "| 可以送审或报告 | 无 | 无 | 不变 |"),
		want: []tablecheck.Problem{{Table: general, Row: "可以送审或报告", Cell: "可以送审或报告"}},
	}, {
		name: "event text disagreeing with the total table",
		edit: setCell("| 上车 | 转为在合并列车上", 4, "登记上车"),
		want: []tablecheck.Problem{{Table: train, Row: "上车", Cell: "上车/实施中"}},
	}, {
		name: "train cell without a train row",
		edit: setCell("| 作废 | 转为在合并列车上", 0, "作废了"),
		want: []tablecheck.Problem{
			{Table: train, Row: "作废了"},
			{Table: train, Cell: "作废/已批准"},
			{Table: train, Cell: "作废/在合并列车上"},
			{Table: train, Cell: "作废/处理上车问题"},
		},
	}, {
		name: "unknown state header",
		edit: setCell("| 输入 | 拆解中 |", 4, "撤销中"),
		want: []tablecheck.Problem{{Table: task, Cell: "撤销中"}, {Table: task, Cell: "撤回中"}},
	}, {
		name: "header missing a progress value",
		edit: setCell("| 输入 | 评估中 |", 5, "未受理"),
		want: []tablecheck.Problem{{Table: "跨项目的报告的判定表", Cell: "已完成"}},
	}, {
		name: "reference to an unknown column",
		edit: setCell("| 登记任务 | 登记新任务", 2, "与拆解相同"),
		want: []tablecheck.Problem{{Table: task, Row: "登记任务", Cell: "等单元"}},
	}, {
		name: "unsplittable input list",
		edit: setCell("| 叫停单元、", 0, "叫停单元、让单元下车、搁置条目、一条搁置撤除"),
		want: []tablecheck.Problem{
			{Table: late, Row: "叫停单元、让单元下车、搁置条目、一条搁置撤除"},
			{Table: late, Cell: "叫停单元/已结束"},
			{Table: late, Cell: "让单元下车/已结束"},
			{Table: late, Cell: "搁置条目/已结束"},
			{Table: late, Cell: "一条搁置解除/已结束"},
		},
	}, {
		name: "next-step row with an unknown state",
		edit: setCell("| 待开工 | 开工的条件不齐", 0, "待开始"),
		want: []tablecheck.Problem{{Table: "单元的下一步", Row: "待开始", Cell: "待开始"}},
	}, {
		name: "task row listed twice",
		edit: repeatRow("| 登记任务 |"),
		want: []tablecheck.Problem{{Table: task, Row: "登记任务", Line: designLine(t, "| 登记任务 |") + 1}},
	}, {
		name: "dispatcher row listed twice",
		edit: repeatRow("| 目标分支故障的起因 |"),
		want: []tablecheck.Problem{{Table: task, Row: "目标分支故障的起因", Line: designLine(t, "| 目标分支故障的起因 |") + 1}},
	}, {
		name: "report row listed twice",
		edit: repeatRow("| 报告到达 |"),
		want: []tablecheck.Problem{{Table: "跨项目的报告的判定表", Row: "报告到达", Line: designLine(t, "| 报告到达 |") + 1}},
	}, {
		name: "fault row listed twice",
		edit: repeatRow("| 目标分支恢复 |"),
		want: []tablecheck.Problem{{Table: "目标分支故障", Row: "目标分支恢复", Line: designLine(t, "| 目标分支恢复 |") + 1}},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			got := parseDesign(t, tc.edit).Consistent()
			if !slices.Equal(keys(got), keys(tc.want)) {
				t.Errorf("problems\n got %q\nwant %q", keys(got), keys(tc.want))
				for _, p := range got {
					t.Logf("%+v", p)
				}
			}
			for _, w := range tc.want {
				if w.Line != 0 && !slices.ContainsFunc(got, func(p tablecheck.Problem) bool { return key(p) == key(w) && p.Line == w.Line }) {
					t.Errorf("no problem %q at line %d among %+v", key(w), w.Line, got)
				}
			}
		})
	}
}

// key names a problem by its table, row and cell.
func key(p tablecheck.Problem) string { return p.Table + " | " + p.Row + " | " + p.Cell }

// keys names each problem by its table, row and cell, sorted.
func keys(ps []tablecheck.Problem) []string {
	out := make([]string, 0, len(ps))
	for _, p := range ps {
		out = append(out, key(p))
	}
	slices.Sort(out)
	return out
}

type edit func(t *testing.T, doc string) string

// setCell replaces cell col of the one line of the document that starts with
// prefix.
func setCell(prefix string, col int, text string) edit {
	return func(t *testing.T, doc string) string {
		t.Helper()
		line := uniqueLine(t, doc, prefix)
		cells := strings.Split(strings.Trim(line, "|"), "|")
		if col >= len(cells) {
			t.Fatalf("line %q has no cell %d", line, col)
		}
		cells[col] = " " + text + " "
		return strings.Replace(doc, line, "|"+strings.Join(cells, "|")+"|", 1)
	}
}

// addRow adds row after the one line of the document that starts with prefix.
func addRow(prefix, row string) edit {
	return func(t *testing.T, doc string) string {
		t.Helper()
		line := uniqueLine(t, doc, prefix)
		return strings.Replace(doc, line, line+"\n"+row, 1)
	}
}

// repeatRow adds a copy of the one line of the document that starts with
// prefix right after it.
func repeatRow(prefix string) edit {
	return func(t *testing.T, doc string) string {
		t.Helper()
		line := uniqueLine(t, doc, prefix)
		return strings.Replace(doc, line, line+"\n"+line, 1)
	}
}

// designLine returns the number, counted from 1, of the one line of
// design-flow that starts with prefix.
func designLine(t *testing.T, prefix string) int {
	t.Helper()
	data, err := os.ReadFile(designFlow)
	if err != nil {
		t.Fatalf("read design-flow: %v", err)
	}
	line := uniqueLine(t, string(data), prefix)
	n := 1
	for l := range strings.Lines(string(data)) {
		if strings.TrimSuffix(l, "\n") == line {
			return n
		}
		n++
	}
	t.Fatalf("line %q not found", line)
	return 0
}

func uniqueLine(t *testing.T, doc, prefix string) string {
	t.Helper()
	var found []string
	for l := range strings.Lines(doc) {
		if strings.HasPrefix(l, prefix) {
			found = append(found, strings.TrimSuffix(l, "\n"))
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d lines start with %q, want 1", len(found), prefix)
	}
	return found[0]
}
