//go:build browser

package webtest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
)

const usageView = "views/usage.js"

var usageCategoryKeys = []string{"implementation", "review", "architect", "coordination"}

func openUsage(t *testing.T, fixture, lang string) *Page {
	t.Helper()
	return Open(t, Options{View: usageView, Fixture: fixture, Lang: lang})
}

// usageCalls returns the arguments of every ctx call named name, each as a
// compact JSON array.
func usageCalls(t *testing.T, p *Page, name string) []string {
	t.Helper()
	var out []string
	for _, c := range p.Calls() {
		if c.Name != name {
			continue
		}
		parts := make([]string, len(c.Args))
		for i, a := range c.Args {
			var b bytes.Buffer
			if err := json.Compact(&b, a); err != nil {
				t.Fatalf("argument %s of %s: %v", a, name, err)
			}
			parts[i] = b.String()
		}
		out = append(out, "["+strings.Join(parts, ",")+"]")
	}
	return out
}

func usageHasCall(t *testing.T, p *Page, name, args string) {
	t.Helper()
	if calls := usageCalls(t, p, name); !slices.Contains(calls, args) {
		t.Errorf("%s calls = %q, want one with %s", name, calls, args)
	}
}

func usageText(t *testing.T, p *Page, selector, want string) {
	t.Helper()
	if got := p.Text(selector); got != want {
		t.Errorf("%s = %q, want %q", selector, got, want)
	}
}

func usageCount(t *testing.T, p *Page, selector string, want int) {
	t.Helper()
	if got := p.Count(selector); got != want {
		t.Errorf("elements matching %s = %d, want %d", selector, got, want)
	}
}

func usagePanels(t *testing.T, p *Page, shown []string) {
	t.Helper()
	for _, key := range []string{"range", "totals", "categories", "empty"} {
		want := 0
		if slices.Contains(shown, key) {
			want = 1
		}
		usageCount(t, p, fmt.Sprintf(`section[data-key=%q]`, key), want)
	}
}

// usagePressed checks which button of a segmented control is pressed.
func usagePressed(t *testing.T, p *Page, prefix string, values []string, chosen string) {
	t.Helper()
	for _, v := range values {
		state := "false"
		if v == chosen {
			state = "true"
		}
		usageCount(t, p, fmt.Sprintf(`button[data-focus-key="%s.%s"][aria-pressed=%q]`, prefix, v, state), 1)
	}
}

type usageTotals struct {
	headline, exact, input, output, cacheRead, cacheWrite, cost, runs, duration string
}

func usageCheckTotals(t *testing.T, p *Page, want usageTotals) {
	t.Helper()
	usageText(t, p, ".usage-headline", want.headline)
	usageCount(t, p, fmt.Sprintf(`.usage-headline[title=%q]`, want.exact), 1)
	for key, value := range map[string]string{
		"input": want.input, "output": want.output, "cache_read": want.cacheRead, "cache_write": want.cacheWrite,
		"cost": want.cost, "runs": want.runs, "duration": want.duration,
	} {
		usageText(t, p, fmt.Sprintf(`.usage-figures [data-key=%q] dd`, key), value)
	}
}

// usageCheckCategories checks the category rows, in order, with their names,
// the shares as text and the progress values.
func usageCheckCategories(t *testing.T, p *Page, names, shares, values []string) {
	t.Helper()
	usageCount(t, p, `section[data-key="categories"] tbody tr`, len(usageCategoryKeys))
	for i, key := range usageCategoryKeys {
		row := fmt.Sprintf(`section[data-key="categories"] tbody tr[data-key=%q]`, key)
		usageCount(t, p, fmt.Sprintf(`section[data-key="categories"] tbody tr:nth-child(%d)[data-key=%q]`, i+1, key), 1)
		usageText(t, p, row+" th", names[i])
		usageText(t, p, row+" .usage-share", shares[i])
		usageCount(t, p, fmt.Sprintf(`%s progress.progress[value=%q][max="1"]`, row, values[i]), 1)
	}
}

func usageNoViolations(t *testing.T, p *Page) {
	t.Helper()
	if v := p.Violations(); len(v) != 0 {
		t.Errorf("violations = %q, want none", v)
	}
}

// TestBrowserUsageTotalsAndCategories checks the range, totals and
// categories panels and that the chosen days and measure hold across an
// update, in English and Chinese.
func TestBrowserUsageTotalsAndCategories(t *testing.T) {
	names := []string{"Implementation", "Review", "Architect", "Coordination"}
	shares := []string{"50%", "25%", "16.7%", "8.3%"}
	values := []string{"0.5", "0.25", "0.1667", "0.0833"}
	days := []string{"1", "7", "30"}
	metrics := []string{"tokens", "cost"}

	t.Run("en", func(t *testing.T) {
		p := openUsage(t, "snapshot.json", "en")
		usagePanels(t, p, []string{"range", "totals", "categories"})
		usagePressed(t, p, "usage.days", days, "1")
		usagePressed(t, p, "usage.metric", metrics, "tokens")
		usageText(t, p, ".usage-period", "2027-01-01")
		usageText(t, p, ".usage-estimate", "Estimated at public prices, not a bill")
		usageText(t, p, ".usage-project", "Project A")
		usageCheckTotals(t, p, usageTotals{
			headline: "135.6K tokens", exact: "135,600", input: "14.4K", output: "3.6K", cacheRead: "108K",
			cacheWrite: "9.6K", cost: "$0.49", runs: "12", duration: "18m",
		})
		usageText(t, p, ".usage-provisional .tag", "Provisional")
		usageText(t, p, ".usage-provisional > span:last-child",
			"Runs still going: 1, so far 11.3K tokens and $0.04, not included in the total")
		usageText(t, p, ".usage-without", "Finished runs without usage: 1")
		usageCount(t, p, ".usage-backfilled", 0)
		usageText(t, p, ".usage-share-head", "Share of tokens")
		usageCheckCategories(t, p, names, shares, values)

		p.Click(`button[data-focus-key="usage.days.7"]`)
		usageHasCall(t, p, "ui.set", `["usage.days",7]`)
		usagePressed(t, p, "usage.days", days, "7")
		usageText(t, p, ".usage-period", "2026-12-26 to 2027-01-01")
		week := usageTotals{
			headline: "542.4K tokens", exact: "542,400", input: "57.6K", output: "14.4K", cacheRead: "432K",
			cacheWrite: "38.4K", cost: "$1.97", runs: "48", duration: "1h 12m",
		}
		usageCheckTotals(t, p, week)

		// In every committed fixture the cost shares equal the token shares, so
		// the rows keep their numbers and the column head names the measure.
		p.Click(`button[data-focus-key="usage.metric.cost"]`)
		usageHasCall(t, p, "ui.set", `["usage.metric","cost"]`)
		usagePressed(t, p, "usage.metric", metrics, "cost")
		usageText(t, p, ".usage-share-head", "Share of estimated cost")
		usageCount(t, p, `section[data-key="categories"] progress[aria-label="Implementation: share of estimated cost"]`, 1)
		usageCheckCategories(t, p, names, shares, values)

		p.Apply("update.json")
		usagePressed(t, p, "usage.days", days, "7")
		usagePressed(t, p, "usage.metric", metrics, "cost")
		usageText(t, p, ".usage-period", "2026-12-26 to 2027-01-01")
		usageCheckTotals(t, p, week)
		usageText(t, p, ".usage-share-head", "Share of estimated cost")

		p.Click(`button[data-focus-key="usage.all-projects"]`)
		usageHasCall(t, p, "navigate", `[{"project":null}]`)

		p.Apply("snapshot-all.json")
		usagePanels(t, p, []string{"range", "totals", "categories"})
		usageCount(t, p, ".usage-project", 0)
		usageCount(t, p, `button[data-focus-key="usage.all-projects"]`, 0)
		usageText(t, p, ".usage-headline", "587.6K tokens")
		usageNoViolations(t, p)
	})

	t.Run("zh", func(t *testing.T) {
		p := openUsage(t, "snapshot.json", "zh")
		usageCheckCategories(t, p, []string{"实施", "评审", "architect", "协调"}, shares, values)
		usageText(t, p, ".usage-estimate", "按公开价格折算的估计，不是账单")
		usageText(t, p, ".usage-provisional .tag", "暂计")
		usageText(t, p, `button[data-focus-key="usage.metric.cost"]`, "折算的费用")
		p.Click(`button[data-focus-key="usage.days.7"]`)
		p.Click(`button[data-focus-key="usage.metric.cost"]`)
		usageText(t, p, ".usage-period", "2026-12-26 至 2027-01-01")
		usageText(t, p, ".usage-share-head", "折算的费用占比")
		usageNoViolations(t, p)
	})
}

// TestBrowserUsageEmpty checks that a period without usage shows the empty
// panel after the range and builds neither the totals nor the categories.
func TestBrowserUsageEmpty(t *testing.T) {
	for _, c := range []struct{ lang, text string }{
		{"en", "No usage in this period"},
		{"zh", "这段时间没有用量"},
	} {
		t.Run(c.lang, func(t *testing.T) {
			p := openUsage(t, "snapshot-empty.json", c.lang)
			usagePanels(t, p, []string{"range", "empty"})
			for _, key := range []string{"projects", "parts", "tasks", "chart"} {
				usageCount(t, p, fmt.Sprintf(`section[data-key=%q]`, key), 0)
			}
			usageText(t, p, `section[data-key="empty"] .empty`, c.text)
			usageNoViolations(t, p)
		})
	}
}

// usageRow checks the name and the four figures of a row of the projects
// table.
func usageRow(t *testing.T, p *Page, key, name string, figures [4]string) {
	t.Helper()
	row := fmt.Sprintf(`section[data-key="projects"] tr[data-key=%q]`, key)
	usageText(t, p, row+" th", name)
	for i, want := range figures {
		usageText(t, p, fmt.Sprintf("%s td:nth-child(%d)", row, i+2), want)
	}
}

// TestBrowserUsageProjectsTable checks the all-projects table with the
// global assistant line and the total, and that it is absent for one
// project, in English and Chinese.
func TestBrowserUsageProjectsTable(t *testing.T) {
	t.Run("en", func(t *testing.T) {
		p := openUsage(t, "snapshot-all.json", "en")
		usageCount(t, p, `section[data-key="projects"]`, 1)
		usageCount(t, p, `section[data-key="parts"], section[data-key="tasks"]`, 0)
		p.Click(`button[data-focus-key="usage.days.7"]`)
		usageCount(t, p, `section[data-key="projects"] caption`, 1)
		usageCount(t, p, `section[data-key="projects"] th[scope="col"]`, 5)
		usageCount(t, p, `section[data-key="projects"] tr[data-key]`, 4)
		usageCount(t, p, `tr[data-key="project-b"] button[data-focus-key="usage.project.project-b"]`, 1)
		usageRow(t, p, "project-a", "Project A", [4]string{"542.4K", "$1.97", "48", "1h 12m"})
		usageRow(t, p, "project-b", "Project B", [4]string{"22.6K", "$0.08", "2", "3m"})
		usageRow(t, p, "global", "Global assistant sessions", [4]string{"22.6K", "$0.08", "2", "3m"})
		usageRow(t, p, "total", "Total", [4]string{"587.6K", "$2.13", "52", "1h 18m"})
		usageCount(t, p, `tbody.usage-projects tr[data-key="global"]`, 0)
		usageCount(t, p, `tbody.usage-global tr[data-key="global"]`, 1)
		usageCount(t, p, `tr[data-key="global"] button`, 0)
		usageCount(t, p, `tr[data-key="total"] button`, 0)

		p.Click(`tr[data-key="project-b"] button`)
		if calls := usageCalls(t, p, "navigate"); !slices.Equal(calls, []string{`[{"project":"project-b"}]`}) {
			t.Errorf("navigate calls = %q, want one for project-b", calls)
		}
		usageNoViolations(t, p)

		one := openUsage(t, "snapshot.json", "en")
		usageCount(t, one, `section[data-key="projects"]`, 0)
		one.Click(`button[data-focus-key="usage.all-projects"]`)
		usageHasCall(t, one, "navigate", `[{"project":null}]`)
		usageNoViolations(t, one)
	})

	t.Run("zh", func(t *testing.T) {
		p := openUsage(t, "snapshot-all.json", "zh")
		usageText(t, p, `tr[data-key="global"] th`, "全局的助理会话")
		usageText(t, p, `tr[data-key="total"] th`, "合计")
		usageNoViolations(t, p)
	})
}

// usageListRow checks the name and the four figures of a row of the parts
// table.
func usageListRow(t *testing.T, p *Page, key, name string, figures [4]string) {
	t.Helper()
	row := fmt.Sprintf(`section[data-key="parts"] tr[data-key=%q]`, key)
	usageText(t, p, row+" th", name)
	for i, want := range figures {
		usageText(t, p, fmt.Sprintf("%s td:nth-child(%d)", row, i+2), want)
	}
}

// usageTaskRow checks the cells of a task or unit row: the title, the issue
// reference, the status, the tokens, the cost and the units ended.
func usageTaskRow(t *testing.T, p *Page, key string, cells [6]string) {
	t.Helper()
	row := fmt.Sprintf(`section[data-key="tasks"] tr[data-key=%q]`, key)
	usageText(t, p, row+" th", cells[0])
	for i, want := range cells[1:] {
		usageText(t, p, fmt.Sprintf("%s td:nth-child(%d)", row, i+2), want)
	}
}

// TestBrowserUsagePartsAndTasks checks the parts and the task list of one
// project: the part rows and the facts of the period, the task toggles and
// their units, the list limit, and that references and titles from the
// block are never turned into markup, in English and Chinese.
func TestBrowserUsagePartsAndTasks(t *testing.T) {
	const issue = "https://github.com/example/project-a/issues/"

	t.Run("en", func(t *testing.T) {
		all := openUsage(t, "snapshot-all.json", "en")
		usageCount(t, all, `section[data-key="parts"], section[data-key="tasks"]`, 0)

		p := openUsage(t, "snapshot.json", "en")
		p.Click(`button[data-focus-key="usage.days.7"]`)
		usageCount(t, p, `section[data-key="projects"]`, 0)
		usageCount(t, p, `section[data-key="parts"] tr[data-key]`, 4)
		usageListRow(t, p, "tasks", "Tasks", [4]string{"226K", "$0.82", "20", "30m"})
		usageListRow(t, p, "judgement", "Judgement sessions", [4]string{"90.4K", "$0.33", "8", "12m"})
		usageListRow(t, p, "assistant", "Assistant sessions", [4]string{"45.2K", "$0.16", "4", "6m"})
		usageListRow(t, p, "total", "Total", [4]string{"542.4K", "$1.97", "48", "1h 12m"})
		usageCount(t, p, `section[data-key="parts"] tfoot tr[data-key="total"]`, 1)
		usageText(t, p, `section[data-key="parts"] [data-key="tasks_ended"] dd`, "1")
		usageText(t, p, `section[data-key="parts"] [data-key="units_ended"] dd`, "1")
		usageText(t, p, ".usage-average", "Average per ended unit: 45.2K tokens and $0.16")

		usageCount(t, p, `section[data-key="tasks"] tr.usage-task`, 2)
		usageText(t, p, `section[data-key="tasks"] thead th:nth-child(2)`, "Issue")
		usageCount(t, p, `section[data-key="tasks"] tbody tr:nth-child(1)[data-key="10"]`, 1)
		usageCount(t, p, `section[data-key="tasks"] tr[data-key="9"]`, 1)
		usageTaskRow(t, p, "10", [6]string{"Export the audit log", "#10", "Open", "180.8K", "$0.66", "0 of 3"})
		usageTaskRow(t, p, "9", [6]string{"Repair the date filter", "#9", "Ended", "45.2K", "$0.16", "1 of 1"})
		usageCount(t, p, `tr[data-key="10"] a[href="`+issue+`10"][rel="noopener noreferrer"]`, 1)
		usageCount(t, p, `section[data-key="tasks"] tr.usage-unit`, 0)
		usageCount(t, p, `tr[data-key="10"] button[aria-expanded="false"]`, 1)

		p.Click(`tr[data-key="10"] button`)
		usageHasCall(t, p, "ui.set", `["usage.open.10",true]`)
		usageCount(t, p, `tr[data-key="10"] button[aria-expanded="true"]`, 1)
		usageCount(t, p, `section[data-key="tasks"] tr.usage-unit`, 2)
		usageTaskRow(t, p, "12", [6]string{"Write the export endpoint", "#12", "On the train", "90.4K", "$0.33", ""})
		usageText(t, p, `tr[data-key="13"] .tag`, "Implementing")

		p.Apply("usage/tasks-many.json")
		usagePressed(t, p, "usage.days", []string{"1", "7", "30"}, "7")
		usageCount(t, p, `section[data-key="tasks"] tr.usage-task`, 8)
		usageText(t, p, `section[data-key="tasks"] button.more`, "Show 2 more")
		usageCount(t, p, `section[data-key="tasks"] tr[data-key="29"]`, 0)
		usageCount(t, p, `tr[data-key="25"] a`, 0)
		usageText(t, p, `tr[data-key="25"] td:nth-child(2)`, "#25")
		usageText(t, p, `tr[data-key="23"] th button`, "<img src=x onerror=alert(1)>")
		usageCount(t, p, "img", 0)
		usageText(t, p, ".usage-average", "No unit ended in this period")
		usageCount(t, p, `section[data-key="tasks"] a`, 7)
		usageCount(t, p, `section[data-key="tasks"] a:not([rel="noopener noreferrer"])`, 0)

		// The harness replaces the panels without restoring focus, so the test
		// records where the focus is each time it does; the skeleton restores it
		// by key.
		p.eval(`(() => {
  const box = document.getElementById("harness-view");
  const replace = box.replaceChildren.bind(box);
  window.__focusAtRebuild = [];
  box.replaceChildren = (...nodes) => {
    window.__focusAtRebuild.push(document.activeElement.getAttribute("data-focus-key") ?? "");
    replace(...nodes);
  };
})()`, nil)
		p.Click(`section[data-key="tasks"] button.more`)
		usageHasCall(t, p, "ui.set", `["usage.tasks.limit",10]`)
		usageCount(t, p, `section[data-key="tasks"] tr.usage-task`, 10)
		usageCount(t, p, `section[data-key="tasks"] button.more`, 0)
		var focused []string
		p.eval(`window.__focusAtRebuild`, &focused)
		if len(focused) == 0 || focused[len(focused)-1] != "usage.tasks.list" {
			t.Errorf("focus keys when the panels were rebuilt = %q, want the last to be usage.tasks.list", focused)
		}

		p.Click(`tr[data-key="26"] button`)
		usageText(t, p, `tr[data-key="46"] .tag`, "paused")
		usageNoViolations(t, p)
	})

	t.Run("zh", func(t *testing.T) {
		p := openUsage(t, "snapshot.json", "zh")
		p.Click(`button[data-focus-key="usage.days.7"]`)
		usageListRow(t, p, "tasks", "任务", [4]string{"22.6万", "US$0.82", "20", "30m"})
		usageText(t, p, `section[data-key="parts"] tr[data-key="judgement"] th`, "判断会话")
		usageText(t, p, `section[data-key="parts"] tr[data-key="assistant"] th`, "助理会话")
		usageText(t, p, `section[data-key="parts"] tr[data-key="total"] th`, "合计")
		usageText(t, p, `tr[data-key="10"] td:nth-child(3)`, "进行中")
		usageText(t, p, `tr[data-key="9"] td:nth-child(3)`, "已结束")
		p.Click(`tr[data-key="10"] button`)
		usageText(t, p, `tr[data-key="12"] .tag`, "在合并列车上")
		usageText(t, p, `tr[data-key="13"] .tag`, "实施中")
		p.Apply("usage/tasks-many.json")
		usageText(t, p, ".usage-average", "这段时间没有结束的单元")
		usageText(t, p, `section[data-key="tasks"] thead th:nth-child(2)`, "Issue")
		usageText(t, p, `section[data-key="tasks"] button.more`, "再显示 2 条")
		p.Click(`section[data-key="tasks"] button.more`)
		p.Click(`tr[data-key="26"] button`)
		usageText(t, p, `tr[data-key="46"] .tag`, "paused")
		usageNoViolations(t, p)
	})
}

// usageChartPoints returns the number of points of each polyline in the
// chart, in document order.
func usageChartPoints(t *testing.T, p *Page) []int {
	t.Helper()
	var got []int
	p.eval(`[...document.querySelectorAll('section[data-key="chart"] svg.usage-chart polyline')].map((e) => e.getAttribute("points").split(" ").length)`, &got)
	return got
}

func usageChartShape(t *testing.T, p *Page, days int) {
	t.Helper()
	usageCount(t, p, `section[data-key="chart"] svg.usage-chart[role="img"][viewBox]`, 1)
	usageCount(t, p, `svg.usage-chart polyline`, 4)
	usageCount(t, p, `svg.usage-chart circle`, 4)
	usageCount(t, p, `svg.usage-chart rect.usage-hit`, days)
	usageCount(t, p, `svg.usage-chart rect.usage-hit > title`, days)
	usageCount(t, p, `svg.usage-chart path.usage-area`, 4)
	usageCount(t, p, `ul.usage-legend li`, 4)
	for i, n := range usageChartPoints(t, p) {
		if n != days {
			t.Errorf("polyline %d has %d points, want %d", i, n, days)
		}
	}
}

// TestBrowserUsageChart checks the daily chart: it exists only for 7 and 30
// days, draws one point per calendar day and series, and keeps its data
// table out of the document until asked for, in English and Chinese.
func TestBrowserUsageChart(t *testing.T) {
	t.Run("en", func(t *testing.T) {
		p := openUsage(t, "snapshot.json", "en")
		usageCount(t, p, `section[data-key="chart"]`, 0)
		p.Click(`button[data-focus-key="usage.days.7"]`)
		usagePanels(t, p, []string{"range", "totals", "categories", "chart"})
		usageChartShape(t, p, 7)
		usageCount(t, p, `section[data-key="chart"] table`, 0)
		usageCount(t, p, `button[data-focus-key="usage.chart-table"][aria-expanded="false"]`, 1)
		usageCount(t, p, `svg.usage-chart[aria-label="Daily tokens by category, 2026-12-26 to 2027-01-01"]`, 1)

		p.Click(`button[data-focus-key="usage.chart-table"]`)
		usageHasCall(t, p, "ui.set", `["usage.chartTable",true]`)
		usageCount(t, p, `button[data-focus-key="usage.chart-table"][aria-expanded="true"]`, 1)
		usageCount(t, p, `section[data-key="chart"] tbody tr`, 7)
		usageText(t, p, `section[data-key="chart"] tr[data-key="2026-12-26"] td:nth-child(2)`, "0")
		usageText(t, p, `section[data-key="chart"] tr[data-key="2027-01-01"] td:nth-child(2)`, "67.8K")
		usageText(t, p, `section[data-key="chart"] tr[data-key="2027-01-01"] td:nth-child(5)`, "11.3K")

		p.Click(`button[data-focus-key="usage.metric.cost"]`)
		usageCount(t, p, `svg.usage-chart[aria-label="Daily estimated cost by category, 2026-12-26 to 2027-01-01"]`, 1)
		usageText(t, p, `section[data-key="chart"] tr[data-key="2026-12-26"] td:nth-child(2)`, "$0.00")
		usageText(t, p, `section[data-key="chart"] tr[data-key="2027-01-01"] td:nth-child(2)`, "$0.25")
		usageCount(t, p, `section[data-key="chart"] tbody tr`, 7)

		p.Click(`button[data-focus-key="usage.days.30"]`)
		usageChartShape(t, p, 30)
		usageCount(t, p, `section[data-key="chart"] tbody tr`, 30)

		e := openUsage(t, "snapshot-empty.json", "en")
		e.Click(`button[data-focus-key="usage.days.7"]`)
		usageCount(t, e, `section[data-key="chart"]`, 0)
		usageNoViolations(t, p)
		usageNoViolations(t, e)
	})

	t.Run("zh", func(t *testing.T) {
		p := openUsage(t, "snapshot.json", "zh")
		p.Click(`button[data-focus-key="usage.days.7"]`)
		usageChartShape(t, p, 7)
		usageText(t, p, `ul.usage-legend li:nth-child(1)`, "实施")
		usageText(t, p, `ul.usage-legend li:nth-child(4)`, "协调")
		usageCount(t, p, `svg.usage-chart[aria-label="按类别分的每日 token，2026-12-26 至 2027-01-01"]`, 1)
		usageText(t, p, `button[data-focus-key="usage.chart-table"]`, "显示数据表")
		usageNoViolations(t, p)
	})
}

// TestBrowserUsageKeepsChoicesAcrossUpdates checks that the chosen days and
// measure, an expanded task and the shown chart table all survive an update,
// and that the focus control is still in the document.
func TestBrowserUsageKeepsChoicesAcrossUpdates(t *testing.T) {
	p := openUsage(t, "snapshot.json", "en")
	p.Click(`button[data-focus-key="usage.days.7"]`)
	p.Click(`button[data-focus-key="usage.metric.cost"]`)
	p.Click(`tr[data-key="10"] button`)
	p.Click(`button[data-focus-key="usage.chart-table"]`)

	p.Apply("update.json")
	usagePressed(t, p, "usage.days", []string{"1", "7", "30"}, "7")
	usagePressed(t, p, "usage.metric", []string{"tokens", "cost"}, "cost")
	usageCount(t, p, `tr[data-key="10"] button[aria-expanded="true"]`, 1)
	usageCount(t, p, `button[data-focus-key="usage.chart-table"][aria-expanded="true"]`, 1)
	usageCount(t, p, `section[data-key="chart"] tbody tr`, 7)
	usageNoViolations(t, p)
}

// TestBrowserUsageNoIssueAndBackFilled checks a task and a unit without an
// issue (a row without a link, not a failed view), the back-filled line, and
// that the progress bars follow the chosen measure when the cost shares
// differ from the token shares, in English and Chinese.
func TestBrowserUsageNoIssueAndBackFilled(t *testing.T) {
	const fixture = "usage/no-issue-back-filled.json"

	t.Run("en", func(t *testing.T) {
		p := openUsage(t, "snapshot.json", "en")
		p.Click(`button[data-focus-key="usage.days.7"]`)
		p.Apply(fixture)
		usageCount(t, p, `section[data-key="tasks"] tr.usage-task`, 1)
		usageCount(t, p, `tr[data-key="60"] a`, 0)
		usageText(t, p, `tr[data-key="60"] td:nth-child(2)`, "")
		usageText(t, p, `tr[data-key="60"] th button`, "Task without an issue")
		p.Click(`tr[data-key="60"] button`)
		usageCount(t, p, `tr[data-key="61"] a`, 0)
		usageText(t, p, `tr[data-key="61"] td:nth-child(2)`, "")
		usageText(t, p, `tr[data-key="61"] .tag`, "Planning")
		usageText(t, p, ".usage-backfilled", "Runs with back-filled usage, possibly too small: 3")

		names := []string{"Implementation", "Review", "Architect", "Coordination"}
		usageCheckCategories(t, p, names, []string{"50%", "25%", "16.7%", "8.3%"}, []string{"0.5", "0.25", "0.1667", "0.0833"})
		p.Click(`button[data-focus-key="usage.metric.cost"]`)
		usageCheckCategories(t, p, names, []string{"10%", "20%", "30%", "40%"}, []string{"0.1", "0.2", "0.3", "0.4"})
		p.Click(`button[data-focus-key="usage.metric.tokens"]`)
		usageCheckCategories(t, p, names, []string{"50%", "25%", "16.7%", "8.3%"}, []string{"0.5", "0.25", "0.1667", "0.0833"})
		usageNoViolations(t, p)
	})

	t.Run("zh", func(t *testing.T) {
		p := openUsage(t, "snapshot.json", "zh")
		p.Click(`button[data-focus-key="usage.days.7"]`)
		p.Apply(fixture)
		usageText(t, p, ".usage-backfilled", "用量为补记、可能偏小的运行：3 个")
		usageCount(t, p, `tr[data-key="60"] a`, 0)
		usageNoViolations(t, p)
	})
}

// TestBrowserUsageNarrowTables checks that the task table and the chart
// table scroll sideways inside their panel when the container is narrow.
func TestBrowserUsageNarrowTables(t *testing.T) {
	p := openUsage(t, "snapshot.json", "en")
	p.Click(`button[data-focus-key="usage.days.7"]`)
	p.Click(`button[data-focus-key="usage.chart-table"]`)
	var got []string
	p.eval(`["tasks", "chart"].map((key) => {
  const section = document.querySelector('section[data-key="' + key + '"]');
  section.style.inlineSize = "240px";
  const box = section.querySelector("table").parentElement;
  return getComputedStyle(box).overflowX + " " + (box.scrollWidth > box.clientWidth);
})`, &got)
	want := []string{"auto true", "auto true"}
	if !slices.Equal(got, want) {
		t.Errorf("overflow and scrolling of the table boxes = %q, want %q", got, want)
	}
	usageNoViolations(t, p)
}
