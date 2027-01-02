//go:build browser

package webtest

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// TestBrowserWorkNullIssues checks every place the work view reads an issue
// that the server may leave null: a unit, a task, a dependency, the unit
// behind which another waits, a train item, and an ended unit without a time.
func TestBrowserWorkNullIssues(t *testing.T) {
	for _, lang := range workLangs {
		t.Run(lang, func(t *testing.T) {
			p := openWork(t, "work/board.js", "", Options{Fixture: "work/snapshot-null.json", Lang: lang})

			unit := `.work-card[data-key="201"]`
			if got := p.Count(unit + " a.work-issue"); got != 0 {
				t.Errorf("issue links of a unit without an issue = %d, want plain text", got)
			}
			if got := p.Text(unit + " .work-issue"); got != "#201" {
				t.Errorf("issue text of a unit without an issue = %q, want #201", got)
			}
			p.Click(unit + " .work-expand")
			for _, label := range workTexts(p, unit+" .work-fields dt") {
				if strings.EqualFold(label, "issue") {
					t.Errorf("fields of a unit without an issue include %q, want no issue row", label)
				}
			}

			task := `.work-card[data-key="205"]`
			p.Click(task + " .work-expand")
			first := task + " .work-fields dd:nth-of-type(1)"
			if got := p.Text(first); got != "#21 Add the export button" {
				t.Errorf("task row = %q, want the id and the title", got)
			}
			if got := p.Count(first + " a"); got != 0 {
				t.Errorf("task links of a task without an issue = %d, want plain text", got)
			}

			if got := p.Text(`.work-card[data-key="202"] .work-waitline`); !strings.Contains(got, "#201 Start the export job") {
				t.Errorf("behind line = %q, want the unit without an issue by its id", got)
			}
			dep := `.work-card[data-key="210"]`
			p.Click(dep + " .work-expand")
			if got := strings.Join(workTexts(p, dep+" .work-dep"), "|"); !strings.Contains(got, "#201 Start the export job") {
				t.Errorf("dependencies = %q, want the dependency without an issue by its id", got)
			}

			ended := `.work-column[data-stage="done"] .work-card[data-key="208"]`
			if got := p.Count(ended); got != 1 {
				t.Fatalf("ended unit without an end time = %d cards, want 1", got)
			}
			if got := p.Count(ended + " .work-time"); got != 0 {
				t.Errorf("time marks of an ended unit without a time = %d, want none", got)
			}
			noViolations(t, p)

			tr := openWork(t, "work/train.js", "", Options{Fixture: "work/snapshot-null.json", Lang: lang})
			item := `.work-train-item[data-key="201"]`
			if got := tr.Count(item + " a.work-issue"); got != 0 {
				t.Errorf("issue links of a train item without an issue = %d, want plain text", got)
			}
			if got := tr.Text(item + " .work-issue"); got != "#201" {
				t.Errorf("issue text of a train item = %q, want #201", got)
			}
			noViolations(t, tr)

			d := openWork(t, "work/deps.js", "", Options{Fixture: "work/snapshot-null.json", Lang: lang})
			head := `.work-deps-task[data-key="21"] .panel-head h2`
			if got := d.Text(head); !strings.HasPrefix(got, "#21 ") {
				t.Errorf("task heading = %q, want the id first", got)
			}
			if got := d.Count(head + " a"); got != 0 {
				t.Errorf("task heading links without an issue = %d, want plain text", got)
			}
			noViolations(t, d)
		})
	}
}

// TestBrowserWorkFocus checks that the controls of panels that rebuild on
// pushes keep their focus: links carry focus keys, and the focus of a show
// more button that disappears moves to a control that stays. The focus is
// kept by the page's patch, so the show more part runs on the real page.
func TestBrowserWorkFocus(t *testing.T) {
	for _, lang := range workLangs {
		t.Run(lang, func(t *testing.T) {
			s := OpenSkeleton(t, SkeletonOptions{Views: sampleViews, Query: "view=work", Lang: lang})
			s.Resize(1400, 900)
			s.Stream.Send("work/snapshot-board.json")
			const more = `.work-column[data-stage="queued"] .work-more`
			active := func() []string {
				var got []string
				s.Eval(`(() => { const a = document.activeElement; return [a.getAttribute("data-focus-key") ?? "", a.closest(".work-column")?.getAttribute("data-stage") ?? ""]; })()`, &got)
				return got
			}
			cards := func(n int) {
				s.Wait(fmt.Sprintf(`document.querySelectorAll('.work-column[data-stage="queued"] .work-card').length === %d`, n))
			}
			s.Wait(`document.querySelector(".work-more") !== null`)
			s.Click(more)
			cards(32)
			if got := active(); !slices.Equal(got, []string{"more:queued", "queued"}) {
				t.Errorf("focus after a show more that leaves a button = %q, want the button", got)
			}
			s.Click(more)
			cards(35)
			if got := s.Count(more); got != 0 {
				t.Fatalf("show more buttons = %d, want none", got)
			}
			got := active()
			if len(got) != 2 || !strings.HasPrefix(got[0], "unit:") || !strings.HasSuffix(got[0], ":expand") || got[1] != "queued" {
				t.Errorf("focus after the last show more = %q, want a control of the column", got)
			}
			if got := s.Count("a.work-issue:not([data-focus-key])"); got != 0 {
				t.Errorf("issue links without a focus key on the board = %d, want none", got)
			}

			tr := openWork(t, "work/train.js", "", Options{Fixture: "work/snapshot-board.json", Lang: lang})
			keys := workAttrs(tr, "[data-focus-key]", "data-focus-key")
			if got := tr.Count("a:not([data-focus-key])"); got != 0 {
				t.Errorf("links without a focus key in the train panel = %d, want none", got)
			}
			if len(keys) == 0 {
				t.Fatal("no focus keys in the train panel")
			}
			if seen := map[string]bool{}; true {
				for _, k := range keys {
					if seen[k] {
						t.Errorf("focus key %q appears twice in the train panel", k)
					}
					seen[k] = true
				}
			}
			noViolations(t, tr)

			d := openWork(t, "work/deps.js", "", Options{Fixture: "work/snapshot-deps.json", Lang: lang})
			if got := d.Count("a:not([data-focus-key])"); got != 0 {
				t.Errorf("links without a focus key in the dependency layout = %d, want none", got)
			}
			noViolations(t, d)
		})
	}
}

// TestBrowserWorkTexts checks the texts the design fixes: the button of a
// column that has more, the day choices, and the train headings against the
// unit status of the same words.
func TestBrowserWorkTexts(t *testing.T) {
	more := map[string]string{"en": "Show 27 more", "zh": "再显示 27 条"}
	days := map[string]string{"en": "1 day", "zh": "1 天"}
	segments := map[string]string{"en": "Segments on the train", "zh": "车上的合并段"}
	for _, lang := range workLangs {
		t.Run(lang, func(t *testing.T) {
			p := openWork(t, "work/board.js", "", Options{Fixture: "work/snapshot-board.json", Lang: lang})
			if got := p.Text(`.work-column[data-stage="queued"] .work-more`); got != more[lang] {
				t.Errorf("show more = %q, want %q", got, more[lang])
			}
			if got := p.Text(`.work-days button[data-days="1"]`); got != days[lang] {
				t.Errorf("one day choice = %q, want %q", got, days[lang])
			}
			noViolations(t, p)

			tr := openWork(t, "work/train.js", "", Options{Fixture: "work/snapshot-board.json", Lang: lang})
			if got := workTexts(tr, `.work-train-branch[data-key="project-a/main"] .work-train-segments h4`); !slices.Equal(got, []string{segments[lang]}) {
				t.Errorf("segment heading = %q, want %q", got, segments[lang])
			}
			noViolations(t, tr)
		})
	}
}

// TestBrowserWorkBadgeMatchesBoard checks that a unit whose stage is not one
// of the board's columns is not counted by the tab badge, which counts the
// unfinished units the board shows.
func TestBrowserWorkBadgeMatchesBoard(t *testing.T) {
	p := Open(t, Options{View: "views/work.js", Fixture: "snapshot-empty.json", Lang: "en"})
	var count int
	p.eval(`import("/web/views/work.js").then((m) => m.default.badge({blocks: {units: {units: [
  {id: "1", stage: "queued", ended: null},
  {id: "2", stage: "archived", ended: null},
  {id: "3", stage: "done", ended: "landed"},
]}}}).count)`, &count)
	if count != 1 {
		t.Errorf("badge count = %d, want 1: the unit of an unknown stage is not on the board", count)
	}
}
