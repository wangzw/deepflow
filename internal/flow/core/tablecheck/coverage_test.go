package tablecheck_test

import (
	"cmp"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/tablecheck"
)

const (
	totalTable      = "单元的判定表"
	generalTable    = "各状态通用的规定"
	lateTable       = "迟到或重复的输入"
	impossibleTable = "不会出现的输入"
	trainTable      = "与合并列车交界的判定表"
	taskTable       = "任务的判定表"
	reportTable     = "跨项目的报告的判定表"
	faultTable      = "目标分支故障"
	unitNextTable   = "单元的下一步"

	lateStop        = "叫停单元、让单元下车、搁置条目、一条搁置解除"
	newVersion      = "新版本成为当前版本、新版本没有通过"
	shortImpossible = "可以送审或报告、需要 worktree、到点再看"
	longImpossible  = "可以送审或报告、需要 worktree、到点再看、到点恢复、做不下去、等答复、已经停下、没有合法的结果、凭证取不到而没有启动、engineer 的提问、对 engineer 提问的答复、engineer 的待定事项和用户的答复、运行没有输出或不肯停下"
)

func ref(heading, row string) string { return "design-flow#" + heading + "|" + row }

func rule(*core.Snapshot, core.Input, core.ObjectRef) core.Plan { return core.Plan{} }

func nextRule(*core.Snapshot, core.ObjectRef) (core.Next, bool) { return core.Next{}, false }

func ruleFor(w core.Where) core.RegisterRule {
	if w == core.WhereImpossible {
		return nil
	}
	return rule
}

// fixture registers rules for rows of design-flow.
type fixture struct {
	t      *testing.T
	tables *tablecheck.Tables
	r      *core.Rules
}

func (f *fixture) must(err error) {
	f.t.Helper()
	if err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) designated(heading string) ([]tablecheck.InputRow, core.Where) {
	f.t.Helper()
	u := &f.tables.Unit
	switch heading {
	case generalTable:
		return u.General.Rows, core.WhereGeneral
	case lateTable:
		return u.Late.Rows, core.WhereLate
	case impossibleTable:
		return u.Impossible.Rows, core.WhereImpossible
	case trainTable:
		rows := slices.Clone(u.Train.Operations)
		for _, e := range u.Train.Events {
			rows = append(rows, e.InputRow)
		}
		return rows, core.WhereTrain
	}
	for _, own := range u.Own {
		if own.Heading == heading {
			return own.Rows, core.WhereOwn
		}
	}
	f.t.Fatalf("no table %q is designated", heading)
	return nil, ""
}

// unitRow registers a rule naming the row text of the table under heading
// for each cell of the total table the row holds that has no rule yet.
func (f *fixture) unitRow(heading, text string) {
	f.t.Helper()
	rows, where := f.designated(heading)
	i := slices.IndexFunc(rows, func(r tablecheck.InputRow) bool { return r.Text == text })
	if i < 0 {
		f.t.Fatalf("%s has no row %q", heading, text)
	}
	u := &f.tables.Unit
	for _, in := range rows[i].Inputs {
		for _, s := range u.States {
			if u.Cells[core.UnitCell{Input: in, State: s}] != where || rows[i].States != nil && !slices.Contains(rows[i].States, s) {
				continue
			}
			if _, ok := f.r.Units.Lookup(in, s); !ok {
				f.must(f.r.Units.Add(in, s, where, ref(heading, text), ruleFor(where)))
			}
		}
	}
}

// stateRow registers a rule for each cell of the row of input that has no
// rule yet.
func stateRow[S comparable](f *fixture, st *tablecheck.StateTable[S], input core.TableInput,
	lookup func(core.TableInput, S) (core.RuleEntry, bool), add func(core.TableInput, S, core.Where, string, core.RegisterRule) error,
) {
	f.t.Helper()
	i := slices.IndexFunc(st.Rows, func(r tablecheck.StateRow[S]) bool { return r.Input == input })
	if i < 0 {
		f.t.Fatalf("%s has no row %q", st.Heading, input)
	}
	for _, s := range st.States {
		if _, ok := lookup(input, s); !ok {
			w := st.Rows[i].Cells[s]
			f.must(add(input, s, w, ref(st.Heading, string(input)), ruleFor(w)))
		}
	}
}

func (f *fixture) taskRow(input core.TableInput) {
	f.t.Helper()
	stateRow(f, &f.tables.Task, input, f.r.Tasks.Lookup, f.r.Tasks.Add)
}

func (f *fixture) faultRow(input core.TableInput) {
	f.t.Helper()
	stateRow(f, &f.tables.Fault, input, f.r.Faults.Lookup, f.r.Faults.Add)
}

// position returns the position of the first row of nt whose first cell is
// text.
func position[S comparable](t *testing.T, nt *tablecheck.NextTable[S], text string) int {
	t.Helper()
	i := slices.IndexFunc(nt.Rows, func(r tablecheck.NextRow[S]) bool { return r.Text == text })
	if i < 0 {
		t.Fatalf("%s has no row %q", nt.Heading, text)
	}
	return nt.Rows[i].Position
}

// nextRow registers the row at pos of nt for each state it names.
func nextRow[S core.NextState](f *fixture, nt *tablecheck.NextTable[S], rows *core.NextRows[S], pos int) {
	f.t.Helper()
	row := nt.Rows[pos-1]
	for _, s := range row.States {
		f.must(rows.Add(s, pos, ref(nt.Heading, row.Text), nextRule))
	}
}

// TestCoverageReportsMismatches checks that each kind of disagreement between
// registered rules and design-flow is reported with its table, row and cell.
func TestCoverageReportsMismatches(t *testing.T) {
	tables := parseDesign(t)
	others := func(in string) []tablecheck.Problem {
		var out []tablecheck.Problem
		for _, s := range []string{"拆解中", "等单元", "撤回中", "已结束"} {
			out = append(out, tablecheck.Problem{Table: taskTable, Row: in, Cell: s})
		}
		return out
	}
	for _, tc := range []struct {
		name     string
		detail   string
		register func(f *fixture)
		complete []string
		want     []tablecheck.Problem
	}{{
		name:   "wrong designation",
		detail: "the rule is",
		register: func(f *fixture) {
			f.must(f.r.Units.Add("评审的结论", flow.UnitInReview, core.WhereGeneral, ref("评审中", "评审的结论"), rule))
		},
		want: []tablecheck.Problem{{Table: totalTable, Row: "评审的结论", Cell: "评审的结论/评审中"}},
	}, {
		name:   "unit rule outside the design",
		detail: "no such cell",
		register: func(f *fixture) {
			f.must(f.r.Units.Add("没有这个输入", flow.UnitImplementing, core.WhereOwn, ref("实施中", "没有这个输入"), rule))
		},
		want: []tablecheck.Problem{{Table: totalTable, Row: "没有这个输入", Cell: "没有这个输入/实施中"}},
	}, {
		name:   "task rule outside the design",
		detail: "no row for the input",
		register: func(f *fixture) {
			f.must(f.r.Tasks.Add("没有这个输入", flow.TaskDecomposing, core.WhereOwn, ref(taskTable, "没有这个输入"), rule))
		},
		want: []tablecheck.Problem{{Table: taskTable, Row: "没有这个输入", Cell: "拆解中"}},
	}, {
		name:   "row under another heading",
		detail: "handling is under",
		register: func(f *fixture) {
			f.must(f.r.Units.Add("新版本成为当前版本", flow.UnitAwaitingPlan, core.WhereImpossible, ref(lateTable, newVersion), nil))
			f.unitRow(impossibleTable, newVersion)
		},
		want: []tablecheck.Problem{{Table: totalTable, Row: "新版本成为当前版本", Cell: "新版本成为当前版本/待计划"}},
	}, {
		name:   "row without the input",
		detail: "no such row",
		register: func(f *fixture) {
			f.must(f.r.Units.Add("可以送审或报告", flow.UnitImplementing, core.WhereOwn, ref("实施中", "需要 worktree"), rule))
		},
		want: []tablecheck.Problem{{Table: totalTable, Row: "可以送审或报告", Cell: "可以送审或报告/实施中"}},
	}, {
		name:   "row holding the input in other states",
		detail: "no such row",
		register: func(f *fixture) {
			f.must(f.r.Units.Add("可以送审或报告", flow.UnitAwaitingPlan, core.WhereImpossible, ref(impossibleTable, shortImpossible), nil))
			f.unitRow(impossibleTable, longImpossible)
		},
		want: []tablecheck.Problem{{Table: totalTable, Row: "可以送审或报告", Cell: "可以送审或报告/待计划"}},
	}, {
		name:   "train row of another input",
		detail: "no such row",
		register: func(f *fixture) {
			f.must(f.r.Units.Add("已让出", flow.UnitImplementing, core.WhereTrain, ref(trainTable, "交来单元"), rule))
			f.unitRow(trainTable, "已让出，因为下车")
		},
		want: []tablecheck.Problem{{Table: totalTable, Row: "已让出", Cell: "已让出/实施中"}},
	}, {
		name:   "partial unit row",
		detail: "rules for other cells",
		register: func(f *fixture) {
			f.must(f.r.Units.Add("叫停单元", flow.UnitEnded, core.WhereLate, ref(lateTable, lateStop), rule))
		},
		want: []tablecheck.Problem{
			{Table: lateTable, Row: lateStop, Cell: "让单元下车/已结束"},
			{Table: lateTable, Row: lateStop, Cell: "搁置条目/已结束"},
			{Table: lateTable, Row: lateStop, Cell: "一条搁置解除/已结束"},
		},
	}, {
		name:   "partial task row",
		detail: "rules for other cells",
		register: func(f *fixture) {
			f.must(f.r.Tasks.Add("验收通过", flow.TaskVerifying, core.WhereOwn, ref(taskTable, "验收通过"), rule))
		},
		want: others("验收通过"),
	}, {
		name:   "partial next-step row",
		detail: "rules for other cells",
		register: func(f *fixture) {
			p := position(t, &f.tables.UnitNext, "在合并列车上、处理上车问题")
			f.must(f.r.UnitNext.Add(flow.UnitOnTrain, p, ref(unitNextTable, "在合并列车上、处理上车问题"), nextRule))
		},
		want: []tablecheck.Problem{{Table: unitNextTable, Row: "在合并列车上、处理上车问题", Cell: "处理上车问题"}},
	}, {
		name:   "missing row of a complete table",
		detail: "is complete",
		register: func(f *fixture) {
			f.unitRow("计划待生效", "新版本成为当前版本")
		},
		complete: []string{"计划待生效"},
		want:     []tablecheck.Problem{{Table: "计划待生效", Row: "新版本没有通过", Cell: "新版本没有通过/计划待生效"}},
	}, {
		name:     "complete heading over no decision table",
		detail:   "no decision table",
		complete: []string{"没有这张表"},
		want:     []tablecheck.Problem{{Table: "没有这张表"}},
	}, {
		name:   "next-step rule at a position the state lacks",
		detail: "does not name the state",
		register: func(f *fixture) {
			f.must(f.r.UnitNext.Add(flow.UnitAwaitingPlan, 3, ref(unitNextTable, "待计划"), nextRule))
		},
		want: []tablecheck.Problem{{Table: unitNextTable, Row: "计划待生效", Cell: "待计划"}},
	}, {
		name:   "next-step rule past the table",
		detail: "no row at position",
		register: func(f *fixture) {
			f.must(f.r.UnitNext.Add(flow.UnitAwaitingPlan, 99, ref(unitNextTable, "待计划"), nextRule))
		},
		want: []tablecheck.Problem{{Table: unitNextTable, Cell: "待计划"}},
	}, {
		name:   "next-step rule under another heading",
		detail: "not under the table's heading",
		register: func(f *fixture) {
			p := position(t, &f.tables.TaskNext, "拆解中")
			f.must(f.r.TaskNext.Add(flow.TaskDecomposing, p, ref(unitNextTable, "拆解中"), nextRule))
		},
		want: []tablecheck.Problem{{Table: taskTable, Row: "拆解中", Cell: "拆解中"}},
	}, {
		name:   "rule on a 不会出现 task cell",
		detail: "the rule is",
		register: func(f *fixture) {
			f.must(f.r.Tasks.Add("验收通过", flow.TaskDecomposing, core.WhereOwn, ref(taskTable, "验收通过"), rule))
			f.taskRow("验收通过")
		},
		want: []tablecheck.Problem{{Table: taskTable, Row: "验收通过", Cell: "拆解中"}},
	}, {
		name:   "impossible rule on a task cell handled in place",
		detail: "the rule is",
		register: func(f *fixture) {
			f.must(f.r.Tasks.Add("验收通过", flow.TaskVerifying, core.WhereImpossible, ref(taskTable, "验收通过"), nil))
			f.taskRow("验收通过")
		},
		want: []tablecheck.Problem{{Table: taskTable, Row: "验收通过", Cell: "验收中"}},
	}, {
		name:   "task rule naming another row",
		detail: "the rule names",
		register: func(f *fixture) {
			f.must(f.r.Tasks.Add("验收通过", flow.TaskVerifying, core.WhereOwn, ref(taskTable, "验收不通过"), rule))
			f.taskRow("验收通过")
		},
		want: []tablecheck.Problem{{Table: taskTable, Row: "验收通过", Cell: "验收中"}},
	}, {
		name:   "dispatcher rule of another designation",
		detail: "the rule is",
		register: func(f *fixture) {
			f.must(f.r.Dispatcher.Add("对照计划的结论", core.WhereGeneral, ref(taskTable, "对照计划的结论"), rule))
		},
		want: []tablecheck.Problem{{Table: taskTable, Row: "对照计划的结论"}},
	}, {
		name:   "fault rule under another heading",
		detail: "the rule names",
		register: func(f *fixture) {
			f.must(f.r.Faults.Add("目标分支恢复", core.FaultNone, core.WhereOwn, ref(taskTable, "目标分支恢复"), rule))
			f.faultRow("目标分支恢复")
		},
		want: []tablecheck.Problem{{Table: faultTable, Row: "目标分支恢复", Cell: "没有故障"}},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fixture{t: t, tables: tables, r: &core.Rules{}}
			if tc.register != nil {
				tc.register(f)
			}
			got := tablecheck.Coverage(tables, f.r, tc.complete).Problems
			if !slices.Equal(keys(got), keys(tc.want)) {
				t.Errorf("problems\n got %q\nwant %q", keys(got), keys(tc.want))
				for _, p := range got {
					t.Logf("%+v", p)
				}
			}
			for _, p := range got {
				if !strings.Contains(p.Detail, tc.detail) {
					t.Errorf("detail %q does not say %q", p.Detail, tc.detail)
				}
			}
		})
	}

	t.Run("complete total table", func(t *testing.T) {
		got := tablecheck.Coverage(tables, &core.Rules{}, []string{totalTable}).Problems
		u := tables.Unit
		if len(got) != len(u.Inputs)*len(u.States) || slices.ContainsFunc(got, func(p tablecheck.Problem) bool { return p.Table != totalTable }) {
			t.Errorf("%d problems, want one under %s for each of the %d cells", len(got), totalTable, len(u.Inputs)*len(u.States))
		}
	})
}

// TestCoverageAcceptsCompleteRows checks that fully registered design rows and
// complete tables pass and leave the pending rows, and that with no rule every
// design row is pending.
func TestCoverageAcceptsCompleteRows(t *testing.T) {
	tables := parseDesign(t)
	none := tablecheck.Coverage(tables, &core.Rules{}, nil)
	t.Run("nothing registered", func(t *testing.T) {
		for _, p := range none.Problems {
			t.Errorf("%+v", p)
		}
		u := tables.Unit
		want := len(u.General.Rows) + len(u.Late.Rows) + len(u.Impossible.Rows) + len(u.Train.Events) +
			len(tables.Task.Rows) + len(tables.Dispatcher.Rows) + len(tables.Report.Rows) + len(tables.Fault.Rows) +
			len(tables.UnitNext.Rows) + len(tables.TaskNext.Rows)
		for _, own := range u.Own {
			want += len(own.Rows)
		}
		for _, op := range u.Train.Operations {
			if op.Inputs != nil {
				want++
			}
		}
		if len(none.Pending) != want {
			t.Errorf("%d pending rows, want %d", len(none.Pending), want)
		}
		if !slices.IsSortedFunc(none.Pending, func(a, b tablecheck.DesignRow) int { return cmp.Compare(a.Line, b.Line) }) {
			t.Error("pending rows are not in document order")
		}
	})

	t.Run("complete rows and tables", func(t *testing.T) {
		f := &fixture{t: t, tables: tables, r: &core.Rules{}}
		f.unitRow("评审中", "评审的结论")
		f.unitRow(generalTable, "叫停单元")
		f.unitRow(lateTable, lateStop)
		f.unitRow(impossibleTable, newVersion)
		f.unitRow(trainTable, "交来单元")
		f.unitRow(trainTable, "已让出，因为搁置")
		f.taskRow("验收通过")
		f.must(f.r.Dispatcher.Add("对照计划的结论", core.WhereOwn, ref(taskTable, "对照计划的结论"), rule))
		stateRow(f, &tables.Report, "受理", f.r.Reports.Lookup, f.r.Reports.Add)
		for _, r := range tables.Fault.Rows {
			f.faultRow(r.Input)
		}
		nextRow(f, &tables.UnitNext, &f.r.UnitNext, 1)
		nextRow(f, &tables.UnitNext, &f.r.UnitNext, position(t, &tables.UnitNext, "在合并列车上、处理上车问题"))
		nextRow(f, &tables.TaskNext, &f.r.TaskNext, position(t, &tables.TaskNext, "拆解中、等单元、验收中"))

		got := tablecheck.Coverage(tables, f.r, []string{faultTable, "评审中"})
		for _, p := range got.Problems {
			t.Errorf("%+v", p)
		}
		covered := []string{
			"评审中|评审的结论", generalTable + "|叫停单元", lateTable + "|" + lateStop, impossibleTable + "|" + newVersion,
			trainTable + "|交来单元", trainTable + "|更新单元", trainTable + "|已让出，因为搁置", trainTable + "|已让出，因为下车",
			taskTable + "|验收通过", taskTable + "|对照计划的结论", reportTable + "|受理",
			unitNextTable + "|待计划", unitNextTable + "|在合并列车上、处理上车问题", taskTable + "|拆解中、等单元、验收中",
		}
		for _, r := range tables.Fault.Rows {
			covered = append(covered, faultTable+"|"+string(r.Input))
		}
		var left []string
		for _, p := range none.Pending {
			if !slices.Contains(got.Pending, p) {
				left = append(left, p.Table+"|"+p.Row)
			}
		}
		slices.Sort(left)
		slices.Sort(covered)
		if !slices.Equal(left, covered) {
			t.Errorf("rows no longer pending\n got %q\nwant %q", left, covered)
		}
	})
}
