//go:build browser

package webtest

import (
	"fmt"
	"maps"
	"slices"
	"testing"
)

// relationMarks returns, for every unit card on the page, the relation
// classes of the dependency layout it carries, joined by a space.
func relationMarks(p *Page) map[string]string {
	p.t.Helper()
	var marks map[string]string
	p.eval(`Object.fromEntries([...document.querySelectorAll(".work-card")].map((n) => [n.getAttribute("data-key"),
		["work-selected", "work-related-up", "work-related-down", "work-dimmed"].filter((c) => n.classList.contains(c)).join(" ")]))`, &marks)
	return marks
}

// unmarked reports whether no card carries a relation class.
func unmarked(marks map[string]string) bool {
	return !slices.ContainsFunc(slices.Collect(maps.Values(marks)), func(m string) bool { return m != "" })
}

// dimmedExcept returns the marks of the cards ids: every one dimmed unless
// marked otherwise.
func dimmedExcept(ids []string, marked map[string]string) map[string]string {
	want := map[string]string{}
	for _, id := range ids {
		want[id] = "work-dimmed"
	}
	maps.Copy(want, marked)
	return want
}

// TestBrowserWorkDependencies checks the dependency layout: the task rows in
// order, the columns by steps to start, the progress text, the relations of
// the selected unit, and the relations again after an update.
func TestBrowserWorkDependencies(t *testing.T) {
	progress := map[string]string{"en": "1 / 4 ended", "zh": "1 / 4 已结束"}
	before := []string{"201", "202", "203", "204", "205", "206", "207", "209", "210"}
	after := []string{"201", "202", "203", "205", "206", "207", "209", "210"}
	for _, lang := range workLangs {
		t.Run(lang, func(t *testing.T) {
			p := openWork(t, "work/deps.js", "", Options{Fixture: "work/snapshot-deps.json", Lang: lang})
			if got := workAttrs(p, ".work-deps-task", "data-key"); !slices.Equal(got, []string{"20", "21", "22"}) {
				t.Fatalf("task rows = %q, want 20, 21, 22", got)
			}
			steps := []string{"active", "0", "1", "2"}
			if got := workAttrs(p, `.work-deps-task[data-key="21"] .work-deps-column`, "data-steps"); !slices.Equal(got, steps) {
				t.Errorf("columns of task 21 = %q, want %q", got, steps)
			}
			columns := func(want map[string][]string) {
				t.Helper()
				for _, s := range steps {
					got := workAttrs(p, fmt.Sprintf(`.work-deps-column[data-steps=%q] .work-card`, s), "data-key")
					if !slices.Equal(got, want[s]) {
						t.Errorf("cards in the %s columns = %q, want %q", s, got, want[s])
					}
				}
			}
			columns(map[string][]string{"active": {"201", "206"}, "0": {"202", "209"}, "1": {"203", "207", "210"}, "2": {"204", "205"}})
			if got := p.Count(`.work-card[data-key="208"]`); got != 0 {
				t.Errorf("cards of the ended unit 208 = %d, want none", got)
			}
			if got := p.Text(`.work-deps-task[data-key="21"] .work-deps-progress`); got != progress[lang] {
				t.Errorf("progress of task 21 = %q, want %q", got, progress[lang])
			}
			if got := relationMarks(p); len(got) != len(before) || !unmarked(got) {
				t.Errorf("marks before a selection = %q, want %d cards without marks", got, len(before))
			}

			expand := `.work-card[data-key="205"] .work-expand`
			p.Click(expand)
			if got := workAttrs(p, expand, "aria-expanded"); !slices.Equal(got, []string{"true"}) {
				t.Errorf("aria-expanded of 205 after the click = %q, want true", got)
			}
			if got := uiSets(p, "work.open"); !slices.Equal(got, []string{`["205"]`}) {
				t.Errorf("work.open writes = %q, want [205]", got)
			}

			selected := map[string]string{"202": "work-related-up", "203": "work-selected", "204": "work-related-down"}
			toggle := `.work-card[data-key="203"] .work-select`
			p.Click(toggle)
			if got := relationMarks(p); !maps.Equal(got, dimmedExcept(before, selected)) {
				t.Errorf("marks with 203 selected = %q, want %q", got, dimmedExcept(before, selected))
			}
			if got := workAttrs(p, `.work-select[aria-pressed="true"]`, "data-focus-key"); !slices.Equal(got, []string{"unit:203:select"}) {
				t.Errorf("pressed select controls = %q, want only 203's", got)
			}
			if got := uiSets(p, "work.selected"); !slices.Equal(got, []string{`"203"`}) {
				t.Errorf("work.selected writes = %q, want one write of 203", got)
			}

			p.Click(toggle)
			if got := relationMarks(p); !unmarked(got) {
				t.Errorf("marks after the second click = %q, want none", got)
			}
			if got := uiSets(p, "work.selected"); !slices.Equal(got, []string{`"203"`, "null"}) {
				t.Errorf("work.selected writes = %q, want 203 then null", got)
			}

			p.Click(toggle)
			p.Apply("work/update-deps.json")
			columns(map[string][]string{"active": {"201", "202", "206"}, "0": {"203", "205", "209"}, "1": {"207", "210"}, "2": nil})
			if got := relationMarks(p); !maps.Equal(got, dimmedExcept(after, map[string]string{"202": "work-related-up", "203": "work-selected"})) {
				t.Errorf("marks after the update = %q, want 202 up, 203 selected, the others dimmed", got)
			}
			if got := workAttrs(p, expand, "aria-expanded"); !slices.Equal(got, []string{"true"}) {
				t.Errorf("aria-expanded of 205 after the update = %q, want true", got)
			}

			p.Apply("work/snapshot-deps.json")
			p.Click(`.work-card[data-key="204"] .work-select`)
			if got := relationMarks(p); !maps.Equal(got, dimmedExcept(before, map[string]string{"203": "work-related-up", "204": "work-selected", "205": "work-related-down"})) {
				t.Errorf("marks with 204 selected = %q, want 203 up, 204 selected, 205 down", got)
			}
			p.Apply("work/update-deps.json")
			if got := relationMarks(p); !unmarked(got) {
				t.Errorf("marks with the ended 204 selected = %q, want none", got)
			}
			if got := uiSets(p, "work.selected"); !slices.Equal(got, []string{`"203"`, "null", `"203"`, `"204"`}) {
				t.Errorf("work.selected writes = %q, want only the four clicks", got)
			}
			noViolations(t, p)
		})

		t.Run(lang+"/empty", func(t *testing.T) {
			p := openWork(t, "work/deps.js", "", Options{Fixture: "snapshot-empty.json", Lang: lang})
			if got := p.Count(".work-deps-task"); got != 0 {
				t.Errorf("task rows = %d, want none", got)
			}
			if got := p.Count(".empty"); got != 1 {
				t.Errorf("empty texts = %d, want 1", got)
			}
			noViolations(t, p)
		})
	}
}
