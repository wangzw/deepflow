//go:build browser

package webtest

import (
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"testing"
)

var workLangs = []string{"en", "zh"}

// openWork mounts the part module (a path under web/views/) of the work view
// through the probe; layout, when not empty, overrides state.params.layout.
func openWork(t *testing.T, part, layout string, o Options) *Page {
	t.Helper()
	q := url.Values{"part": {part}}
	if layout != "" {
		q.Set("layout", layout)
	}
	return open(t, sourceRoots(), o, "/harness/work-probe.js?"+q.Encode())
}

func evalStrings(p *Page, expr string) []string {
	p.t.Helper()
	var out []string
	p.eval(expr, &out)
	return out
}

func workTexts(p *Page, selector string) []string {
	p.t.Helper()
	return evalStrings(p, fmt.Sprintf(`[...document.querySelectorAll(%s)].map((n) => n.textContent)`, jsString(selector)))
}

func workAttrs(p *Page, selector, attr string) []string {
	p.t.Helper()
	return evalStrings(p, fmt.Sprintf(`[...document.querySelectorAll(%s)].map((n) => n.getAttribute(%s) ?? "")`, jsString(selector), jsString(attr)))
}

// uiSets returns the arguments of the ui.set calls that wrote key.
func uiSets(p *Page, key string) []string {
	p.t.Helper()
	var values []string
	for _, c := range p.Calls() {
		var k string
		if c.Name == "ui.set" && len(c.Args) == 2 && json.Unmarshal(c.Args[0], &k) == nil && k == key {
			values = append(values, string(c.Args[1]))
		}
	}
	return values
}

func noViolations(t *testing.T, p *Page) {
	t.Helper()
	if v := p.Violations(); len(v) != 0 {
		t.Errorf("violations = %q, want none", v)
	}
}

func cardKeys(p *Page, stage string) []string {
	p.t.Helper()
	return workAttrs(p, fmt.Sprintf(`.work-column[data-stage=%q] .work-card`, stage), "data-key")
}

// TestBrowserWorkBoardColumns checks the five columns, their counts, the order
// inside a column, the 8 plus 24 cards of a column, the ended column's days
// and the project tags.
func TestBrowserWorkBoardColumns(t *testing.T) {
	for _, lang := range workLangs {
		t.Run(lang, func(t *testing.T) {
			p := openWork(t, "work/board.js", "", Options{Fixture: "work/snapshot-board.json", Lang: lang})
			stages := []string{"queued", "in-progress", "in-review", "ready", "done"}
			if got := workAttrs(p, ".work-column", "data-stage"); !slices.Equal(got, stages) {
				t.Fatalf("columns = %q, want %q", got, stages)
			}
			wantCounts := []string{"35", "4", "3", "3", "2"}
			if got := workTexts(p, ".work-column-count"); !slices.Equal(got, wantCounts) {
				t.Errorf("column counts = %q, want %q", got, wantCounts)
			}

			more := `.work-column[data-stage="queued"] .work-more`
			if got := len(cardKeys(p, "queued")); got != 8 {
				t.Fatalf("queued cards = %d, want 8", got)
			}
			if got := p.Text(more); !strings.Contains(got, "27") {
				t.Errorf("more button = %q, want 27", got)
			}
			first := cardKeys(p, "queued")[:3]
			if want := []string{"135", "134", "120"}; !slices.Equal(first, want) {
				t.Errorf("first queued cards = %q, want held units before the high priority one: %q", first, want)
			}
			p.Click(more)
			if got := len(cardKeys(p, "queued")); got != 32 {
				t.Errorf("queued cards after one click = %d, want 32", got)
			}
			if got := p.Text(more); !strings.Contains(got, "3") {
				t.Errorf("more button = %q, want 3", got)
			}
			p.Click(more)
			if got := len(cardKeys(p, "queued")); got != 35 {
				t.Errorf("queued cards after two clicks = %d, want 35", got)
			}
			if got := p.Count(more); got != 0 {
				t.Errorf("more buttons = %d, want none", got)
			}
			if got := uiSets(p, "work.limit.queued"); !slices.Equal(got, []string{"32", "56"}) {
				t.Errorf("work.limit.queued writes = %q, want 32 then 56", got)
			}

			if got := cardKeys(p, "done"); !slices.Equal(got, []string{"171", "172"}) {
				t.Errorf("done cards = %q, want the two of today, newest first", got)
			}
			for _, step := range []struct {
				days string
				want []string
			}{
				{"3", []string{"171", "172", "173"}},
				{"7", []string{"171", "172", "173", "174"}},
			} {
				p.Click(`.work-days button[data-days="` + step.days + `"]`)
				if got := cardKeys(p, "done"); !slices.Equal(got, step.want) {
					t.Errorf("done cards after %s days = %q, want %q", step.days, got, step.want)
				}
				if got := workAttrs(p, `.work-days button[aria-pressed="true"]`, "data-days"); !slices.Equal(got, []string{step.days}) {
					t.Errorf("pressed day choice = %q, want %s", got, step.days)
				}
			}
			if got := uiSets(p, "work.done-days"); !slices.Equal(got, []string{"3", "7"}) {
				t.Errorf("work.done-days writes = %q, want 3 then 7", got)
			}
			if got := p.Count(".work-card .work-project"); got == 0 {
				t.Errorf("project tags on the cards of two projects = 0, want some")
			}
			noViolations(t, p)
		})
		t.Run(lang+"/narrowed", func(t *testing.T) {
			p := openWork(t, "work/board.js", "", Options{Fixture: "snapshot.json", Lang: lang})
			if p.Count(".work-card") == 0 {
				t.Fatal("no cards on snapshot.json")
			}
			if got := p.Count(".work-project"); got != 0 {
				t.Errorf("project tags on a narrowed stream = %d, want 0", got)
			}
			noViolations(t, p)
		})
	}
}

// TestBrowserWorkUnitDetails checks that the expand button shows every section
// of a unit, the talk button and the live time marks.
func TestBrowserWorkUnitDetails(t *testing.T) {
	for _, lang := range workLangs {
		t.Run(lang, func(t *testing.T) {
			p := openWork(t, "work/board.js", "", Options{Fixture: "work/snapshot-board.json", Lang: lang})
			card := `.work-card[data-key="120"]`
			expand := card + ` .work-expand`
			if got := workAttrs(p, expand, "aria-expanded"); !slices.Equal(got, []string{"false"}) {
				t.Fatalf("aria-expanded before the click = %q, want false", got)
			}
			if got := p.Count(card + " .work-detail"); got != 0 {
				t.Errorf("details of a collapsed card = %d, want 0", got)
			}
			p.Click(expand)
			if got := workAttrs(p, expand, "aria-expanded"); !slices.Equal(got, []string{"true"}) {
				t.Fatalf("aria-expanded after the click = %q, want true", got)
			}
			for _, c := range []struct {
				selector string
				want     int
			}{
				{".work-wait", 16},
				{".work-hold", 8},
				{".work-dep", 3},
				{".work-question", 2},
				{".work-blocked", 2},
				{".work-tokens li", 4},
				{`progress[value="2"][max="5"]`, 1},
			} {
				if got := p.Count(card + " " + c.selector); got != c.want {
					t.Errorf("%s in the expanded card = %d, want %d", c.selector, got, c.want)
				}
			}
			waits := workTexts(p, card+" .work-detail .work-wait")
			if seen := map[string]bool{}; len(waits) != 16 {
				t.Errorf("wait texts = %d, want 16", len(waits))
			} else {
				for _, w := range waits {
					seen[w] = true
				}
				if len(seen) != 16 {
					t.Errorf("distinct wait texts = %d, want 16: %q", len(seen), waits)
				}
			}
			if got := p.Text(card + " .work-items"); !strings.Contains(got, "2 / 5") {
				t.Errorf("work items = %q, want 2 / 5", got)
			}
			if got := p.Count(card + ` .work-time[data-time][data-time-format="since"]`); got == 0 {
				t.Errorf("no since time mark on the card")
			}

			p.Click(card + " .work-talk")
			var talks []Call
			for _, c := range p.Calls() {
				if c.Name == "talk" {
					talks = append(talks, c)
				}
			}
			if len(talks) != 1 {
				t.Fatalf("talk calls = %v, want one", talks)
			}
			var text string
			if err := json.Unmarshal(talks[0].Args[0], &text); err != nil || text != "#120 Queued unit 120 with every kind of wait" {
				t.Errorf("talk text = %q (%v), want the issue text and the title", text, err)
			}

			p.Click(expand)
			if got := workAttrs(p, expand, "aria-expanded"); !slices.Equal(got, []string{"false"}) {
				t.Errorf("aria-expanded after the second click = %q, want false", got)
			}
			if got := uiSets(p, "work.open"); !slices.Equal(got, []string{`["120"]`, `[]`}) {
				t.Errorf("work.open writes = %q, want [120] then []", got)
			}
			noViolations(t, p)
		})
	}
}

// TestBrowserWorkExternalText checks that titles, links and server HTML of a
// unit stay inert.
func TestBrowserWorkExternalText(t *testing.T) {
	for _, lang := range workLangs {
		t.Run(lang, func(t *testing.T) {
			p := openWork(t, "work/board.js", "", Options{Fixture: "work/snapshot-board.json", Lang: lang})
			card := `.work-card[data-key="143"]`
			p.Click(card + " .work-expand")
			if got := p.Text(card + " .work-title"); got != "<b>bold</b> & <i>it</i>" {
				t.Errorf("title = %q, want the literal markup", got)
			}
			for _, selector := range []string{card + " .work-title b", card + " .work-title i", card + " script", card + " img", `a[href^="javascript:"]`} {
				if got := p.Count(selector); got != 0 {
					t.Errorf("%s = %d elements, want none", selector, got)
				}
			}
			if got := p.Text(card + " .work-question"); !strings.Contains(got, "Look") {
				t.Errorf("question = %q, want its text", got)
			}
			if got := p.Count(card + " .work-issue a"); got != 0 {
				t.Errorf("issue anchors = %d, want plain text for a javascript: url", got)
			}
			if got := p.Text(card + " .work-issue"); !strings.Contains(got, "#143") {
				t.Errorf("issue text = %q, want #143", got)
			}
			noViolations(t, p)
		})
	}
}
