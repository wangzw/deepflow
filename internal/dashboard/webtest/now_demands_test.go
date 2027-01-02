//go:build browser

package webtest

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const nowDemandRows = `[data-key="now-demands"] .now-demand`

func nowDemand(key string) string {
	return fmt.Sprintf(`[data-key="demand.%s"]`, key)
}

// nowSegments returns the class and the x and width percentages of the
// segments of the first bar under selector.
func nowSegments(p *Page, selector string) (classes []string, xs, widths []float64) {
	p.t.Helper()
	var segs []struct{ Class, X, Width string }
	p.eval(fmt.Sprintf(`[...document.querySelector(%s).querySelectorAll("rect.progress-segment")].map((r) => ({Class: r.getAttribute("class"), X: r.getAttribute("x"), Width: r.getAttribute("width")}))`,
		jsString(selector)), &segs)
	for _, s := range segs {
		x, errX := strconv.ParseFloat(strings.TrimSuffix(s.X, "%"), 64)
		w, errW := strconv.ParseFloat(strings.TrimSuffix(s.Width, "%"), 64)
		if errX != nil || errW != nil || !strings.HasSuffix(s.X, "%") || !strings.HasSuffix(s.Width, "%") {
			p.t.Errorf("segment x=%q width=%q, want percentages", s.X, s.Width)
		}
		classes = append(classes, s.Class)
		xs = append(xs, x)
		widths = append(widths, w)
	}
	return classes, xs, widths
}

func nowSum(v []float64) float64 {
	var s float64
	for _, f := range v {
		s += f
	}
	return s
}

// TestNowDemandsPanel checks the order and paging of the demand rows, the
// tags of done and withdrawn ones, expanding a demand and a task, a unit
// that is not in the units block, the bars and the empty panel.
func TestNowDemandsPanel(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			en := lang == "en"
			p := openNowPanel(t, Options{Fixture: "now/snapshot-busy.json", Lang: lang}, "demands")

			want := []string{
				"demand.project-a.REQ-5", "demand.project-a.REQ-6", "demand.project-b.REP-3",
				"demand.project-a.REQ-9", "demand.project-a.REP-2", "demand.project-b.REQ-8",
			}
			if got := nowRowKeys(p, nowDemandRows); !slices.Equal(got, want) {
				t.Errorf("rows = %q, want %q", got, want)
			}
			if en {
				checkContains(t, "more button", p.Text(`[data-key="now-demands"] .more`), "Show 1 more")
			}
			p.Click(`[data-key="now-demands"] .more`)
			want = append(want, "demand.project-b.REQ-7")
			if got := nowRowKeys(p, nowDemandRows); !slices.Equal(got, want) {
				t.Errorf("rows after more = %q, want %q", got, want)
			}
			if p.Count(`[data-key="now-demands"] .more`) != 0 {
				t.Error("the panel still has a more button")
			}

			kind := map[string][2]string{"requirement": {"Requirement", "需求"}, "report": {"Report", "报告"}}
			pick := func(k string) string { return kind[k][map[bool]int{true: 0, false: 1}[en]] }
			if got := p.Text(nowDemand("project-a.REQ-5") + " .now-demand-head > .tag"); got != pick("requirement") {
				t.Errorf("kind tag of a requirement = %q, want %q", got, pick("requirement"))
			}
			if got := p.Text(nowDemand("project-b.REP-3") + " .now-demand-head > .tag"); got != pick("report") {
				t.Errorf("kind tag of a report = %q, want %q", got, pick("report"))
			}

			for _, c := range []struct{ key, tag, year string }{
				{"project-a.REP-2", map[bool]string{true: "Done", false: "已做完"}[en], "2027"},
				{"project-b.REQ-8", map[bool]string{true: "Withdrawn", false: "已撤回"}[en], "2026"},
				{"project-b.REQ-7", map[bool]string{true: "Done", false: "已做完"}[en], "2026"},
			} {
				sel := nowDemand(c.key) + " .now-demand-state"
				if got := p.Text(sel + " .tag"); got != c.tag {
					t.Errorf("%s state tag = %q, want %q", c.key, got, c.tag)
				}
				checkContains(t, c.key+" state", p.Text(sel), c.year)
			}
			if p.Count(nowDemand("project-a.REQ-5")+" .now-demand-state") != 0 {
				t.Error("an open demand has a state mark")
			}

			open := nowDemand("project-a.REQ-5")
			if en {
				checkContains(t, "progress text", p.Text(open+" .now-demand-head > .now-progress-text"), "0 / 9 ended")
			} else {
				checkContains(t, "progress text", p.Text(open+" .now-demand-head > .now-progress-text"), "0 / 9 已结束")
			}
			label := ""
			p.eval(fmt.Sprintf(`document.querySelector(%s).getAttribute("aria-label")`, jsString(open+" .now-demand-head > svg")), &label)
			if en {
				if want := "Stages: Queued 3, In progress 2, In review 1, Ready to land 3, Ended 0"; label != want {
					t.Errorf("aria-label = %q, want %q", label, want)
				}
			} else {
				checkContains(t, "aria-label", label, "阶段：", "排队 3", "已结束 0")
			}
			classes, xs, widths := nowSegments(p, open+" .now-demand-head")
			if len(classes) != 4 {
				t.Fatalf("segments = %q, want four (the stage with no unit has none)", classes)
			}
			for i, s := range []string{"stage-queued", "stage-in-progress", "stage-in-review", "stage-ready"} {
				if !strings.Contains(classes[i], s) {
					t.Errorf("segment %d class = %q, want %q", i, classes[i], s)
				}
			}
			if math.Abs(nowSum(widths)-100) > 0.05 || xs[0] != 0 {
				t.Errorf("widths %v sum to %v from x=%v, want 100 from 0", widths, nowSum(widths), xs[0])
			}
			for i := 1; i < len(xs); i++ {
				if math.Abs(xs[i]-(xs[i-1]+widths[i-1])) > 0.05 {
					t.Errorf("segment %d starts at %v, want %v", i, xs[i], xs[i-1]+widths[i-1])
				}
			}
			if classes, _, _ := nowSegments(p, nowDemand("project-a.REQ-9")+" .now-demand-head"); len(classes) != 0 {
				t.Errorf("a demand without units has segments %q", classes)
			}

			if p.Count(open+" .now-tasks") != 0 {
				t.Error("a demand is expanded before a click")
			}
			p.Click(open + " .now-demand-head > .now-expander")
			if p.Count(open+` .now-demand-head > .now-expander[aria-expanded="true"]`) != 1 || p.Count(open+" .now-task") != 1 {
				t.Fatal("expanding the demand does not list its one task")
			}
			checkContains(t, "task", p.Text(open+" .now-task-title"), "#20 Export the audit log")
			if p.Count(open+" .now-task-units") != 0 {
				t.Error("a task is expanded before a click")
			}
			p.Click(open + " .now-task-head .now-expander")
			if got := p.Count(open + " .now-task-unit"); got != 9 {
				t.Fatalf("units of the task = %d, want 9", got)
			}
			checkContains(t, "unit from the block", p.Text(open+" .now-task-unit"), "#40 Add the export endpoint")
			if p.Count(open+" .now-task-unit .pill") != 8 {
				t.Errorf("status pills = %d, want 8 (the unit that is not in the block has none)", p.Count(open+" .now-task-unit .pill"))
			}
			var texts []string
			p.eval(fmt.Sprintf(`[...document.querySelectorAll(%s)].map((e) => e.textContent)`, jsString(open+" .now-task-unit")), &texts)
			if !slices.Contains(texts, "#99") {
				t.Errorf("units = %q, want the missing one as its number only", texts)
			}

			two := nowDemand("project-b.REP-3")
			p.Click(two + " .now-demand-head > .now-expander")
			if got := p.Count(two + " .now-task"); got != 2 {
				t.Errorf("tasks of the report = %d, want 2", got)
			}
			if want := map[bool]string{true: "Ended", false: "已结束"}[en]; p.Text(nowDemand("project-a.REP-2")+" .now-demand-head > .tag") == want {
				t.Errorf("a demand carries the task's ended mark %q", want)
			}
			checkNoViolations(t, p)

			q := openNowPanel(t, Options{Fixture: "snapshot-empty.json", Lang: lang}, "demands")
			if got := q.Text(`[data-key="now-demands"] .empty`); got != map[bool]string{true: "No requirements or reports", false: "没有需求和报告"}[en] {
				t.Errorf("empty panel text = %q", got)
			}
			if q.Count(nowDemandRows) != 0 {
				t.Error("the empty panel has rows")
			}
			checkNoViolations(t, q)
		})
	}
}

// TestNowProgressBarWidths checks that the segment widths of a bar sum to
// 100% however many stages are empty, and that a bar with no unit has none.
func TestNowProgressBarWidths(t *testing.T) {
	p := openHarnessView(t, Options{Fixture: "snapshot.json"}, "sample-view.js")
	var bars []struct {
		Widths []string
		Track  int
	}
	nowEval(p, "en", `
const { progressBar } = await import("/web/views/now/progress.js");
ctx.fmt = { number: (n) => String(n) };
const cases = [
  [1, 1, 1, 1, 1], [0, 0, 0, 0, 7], [3, 0, 0, 0, 0], [0, 2, 0, 1, 0], [1, 1, 1, 0, 0], [0, 0, 0, 0, 0], [7, 5, 3, 11, 13],
];
return cases.map(([queued, in_progress, in_review, ready, done]) => {
  const bar = progressBar(ctx, { queued, in_progress, in_review, ready, done });
  return {
    Widths: [...bar.querySelectorAll("rect.progress-segment")].map((r) => r.getAttribute("width")),
    Track: bar.querySelectorAll("rect.progress-track").length,
  };
});`, &bars)
	if len(bars) != 7 {
		t.Fatalf("%d bars, want 7", len(bars))
	}
	for i, b := range bars {
		if b.Track != 1 {
			t.Errorf("bar %d has %d tracks, want 1", i, b.Track)
		}
		var total float64
		for _, w := range b.Widths {
			f, err := strconv.ParseFloat(strings.TrimSuffix(w, "%"), 64)
			if err != nil || !strings.HasSuffix(w, "%") || f <= 0 {
				t.Errorf("bar %d width %q, want a positive percentage", i, w)
			}
			total += f
		}
		if len(b.Widths) == 0 {
			if i != 5 {
				t.Errorf("bar %d has no segment", i)
			}
			continue
		}
		if i == 5 {
			t.Errorf("the bar without units has segments %q", b.Widths)
		}
		if math.Abs(total-100) > 0.05 {
			t.Errorf("bar %d widths %q sum to %v, want 100", i, b.Widths, total)
		}
	}
	wantCount := []int{5, 1, 1, 2, 3, 0, 5}
	for i, b := range bars {
		if len(b.Widths) != wantCount[i] {
			t.Errorf("bar %d has %d segments, want %d", i, len(b.Widths), wantCount[i])
		}
	}
}
