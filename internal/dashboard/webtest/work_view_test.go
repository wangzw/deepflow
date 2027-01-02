//go:build browser

package webtest

import (
	"encoding/json"
	"slices"
	"testing"
)

// navigations returns the arguments of the navigate calls the view made.
func navigations(p *Page) []string {
	p.t.Helper()
	var args []string
	for _, c := range p.Calls() {
		if c.Name == "navigate" && len(c.Args) == 1 {
			args = append(args, string(c.Args[0]))
		}
	}
	return args
}

// expandAll clicks every collapsed card's expand button.
func expandAll(p *Page) {
	p.t.Helper()
	for range 200 {
		if p.Count(`.work-card .work-expand[aria-expanded="false"]`) == 0 {
			return
		}
		p.Click(`.work-card .work-expand[aria-expanded="false"]`)
	}
	p.t.Fatalf("cards are still collapsed after 200 clicks")
}

func pressedLayout(p *Page) []string {
	p.t.Helper()
	return workAttrs(p, `.work-layout button[aria-pressed="true"]`, "data-layout")
}

func assertBoard(t *testing.T, p *Page) {
	t.Helper()
	if got := p.Count(".work-column"); got != 5 {
		t.Errorf("board columns = %d, want 5", got)
	}
	if got := p.Count(".work-train-branch"); got == 0 {
		t.Errorf("train branches = 0, want the train panel")
	}
	if got := p.Count(".work-deps-task"); got != 0 {
		t.Errorf("task panels = %d, want none on the board", got)
	}
	if got := pressedLayout(p); !slices.Equal(got, []string{"board"}) {
		t.Errorf("pressed layout = %q, want board", got)
	}
}

// TestBrowserWorkLayouts checks the layout switch, the panels of each layout,
// the tab badge and the empty states, in both languages.
func TestBrowserWorkLayouts(t *testing.T) {
	for _, lang := range workLangs {
		t.Run(lang, func(t *testing.T) {
			p := Open(t, Options{View: "views/work.js", Fixture: "work/snapshot-board.json", Lang: lang})
			assertBoard(t, p)
			if got := p.Text("#harness-badge"); got != "45" {
				t.Errorf("badge = %q, want 45 unfinished units", got)
			}
			if got := workAttrs(p, ".work-layout button", "data-layout"); !slices.Equal(got, []string{"board", "dependencies"}) {
				t.Errorf("layout buttons = %q, want board and dependencies", got)
			}
			p.Click(`.work-layout button[data-layout="dependencies"]`)
			if got := navigations(p); !slices.Equal(got, []string{`{"layout":"dependencies"}`}) {
				t.Errorf("navigate calls = %q, want one for dependencies", got)
			}
			expandAll(p)
			noViolations(t, p)

			d := openWork(t, "work.js", "dependencies", Options{Fixture: "work/snapshot-deps.json", Lang: lang})
			if got := workAttrs(d, ".work-deps-task", "data-key"); !slices.Equal(got, []string{"20", "21", "22"}) {
				t.Errorf("task panels = %q, want 20, 21, 22", got)
			}
			if got := d.Count(".work-train, .work-column"); got != 0 {
				t.Errorf("train or board panels in the dependency layout = %d, want none", got)
			}
			if got := pressedLayout(d); !slices.Equal(got, []string{"dependencies"}) {
				t.Errorf("pressed layout = %q, want dependencies", got)
			}
			d.Click(`.work-layout button[data-layout="board"]`)
			if got := navigations(d); !slices.Equal(got, []string{`{"layout":"board"}`}) {
				t.Errorf("navigate calls = %q, want one for board", got)
			}
			expandAll(d)
			noViolations(t, d)

			n := openWork(t, "work.js", "nonsense", Options{Fixture: "work/snapshot-board.json", Lang: lang})
			assertBoard(t, n)
			noViolations(t, n)
		})

		t.Run(lang+"/empty", func(t *testing.T) {
			p := Open(t, Options{View: "views/work.js", Fixture: "snapshot-empty.json", Lang: lang})
			if got := p.Text("#harness-badge"); got != "0" {
				t.Errorf("badge = %q, want 0", got)
			}
			if got := p.Count(".work-card"); got != 0 {
				t.Errorf("cards = %d, want none", got)
			}
			boardEmpties := p.Count(".empty")
			if boardEmpties == 0 {
				t.Errorf("empty texts of the board layout = 0, want some")
			}
			d := openWork(t, "work.js", "dependencies", Options{Fixture: "snapshot-empty.json", Lang: lang})
			if got := d.Count(".empty"); got != 1 {
				t.Errorf("empty texts of the dependency layout = %d, want 1", got)
			}
			noViolations(t, p)
			noViolations(t, d)
		})
	}
}

type signed struct {
	Key       string `json:"key"`
	Signature string `json:"signature"`
}

// renders returns the keys and signatures of every panels() result so far.
func renders(p *Page) [][]signed {
	p.t.Helper()
	var out [][]signed
	p.eval(`globalThis.__workSignatures`, &out)
	return out
}

func last(p *Page) map[string]string {
	p.t.Helper()
	all := renders(p)
	if len(all) == 0 {
		p.t.Fatalf("no render recorded")
	}
	m := map[string]string{}
	for _, s := range all[len(all)-1] {
		m[s.Key] = s.Signature
	}
	return m
}

// TestBrowserWorkUpdates checks which panels an update rebuilds, that the
// expanded and selected units survive it, and that the language is part of
// every signature.
func TestBrowserWorkUpdates(t *testing.T) {
	t.Run("signatures", func(t *testing.T) {
		p := openWork(t, "work.js", "dependencies", Options{Fixture: "work/snapshot-deps.json"})
		before := last(p)
		if len(before) != 4 {
			t.Fatalf("panels = %d, want the layout panel and three tasks", len(before))
		}
		p.Apply("work/update-recent.json")
		if got := last(p); !equalSignatures(got, before) {
			t.Errorf("signatures after a recent update = %q, want %q", got, before)
		}
		p.Apply("work/update-deps.json")
		after := last(p)
		if after["layout"] != before["layout"] {
			t.Errorf("layout signature changed with the units")
		}
		for _, key := range []string{"task:20", "task:21"} {
			if after[key] == before[key] {
				t.Errorf("signature of %s is unchanged, want it to differ (its units changed)", key)
			}
		}
		if after["task:22"] != before["task:22"] {
			t.Errorf("signature of task:22 changed, want it equal (none of its units changed)")
		}
		p.Apply("work/update-deps.json")
		if got := last(p); !equalSignatures(got, after) {
			t.Errorf("signatures after the same update again = %q, want %q", got, after)
		}
		noViolations(t, p)
	})

	t.Run("state", func(t *testing.T) {
		p := openWork(t, "work.js", "dependencies", Options{Fixture: "work/snapshot-deps.json"})
		expand := `.work-card[data-key="205"] .work-expand`
		p.Click(expand)
		p.Click(`.work-card[data-key="203"] .work-select`)
		p.Apply("work/update-deps.json")
		if got := workAttrs(p, expand, "aria-expanded"); !slices.Equal(got, []string{"true"}) {
			t.Errorf("aria-expanded of 205 after the update = %q, want true", got)
		}
		if got := workAttrs(p, `.work-select[aria-pressed="true"]`, "data-focus-key"); !slices.Equal(got, []string{"unit:203:select"}) {
			t.Errorf("pressed select controls = %q, want only 203's", got)
		}
		if got := p.Count(".work-card.work-selected"); got != 1 {
			t.Errorf("selected cards = %d, want 1", got)
		}
		noViolations(t, p)
	})

	t.Run("language", func(t *testing.T) {
		en := last(openWork(t, "work.js", "dependencies", Options{Fixture: "work/snapshot-deps.json", Lang: "en"}))
		zh := last(openWork(t, "work.js", "dependencies", Options{Fixture: "work/snapshot-deps.json", Lang: "zh"}))
		if len(en) != len(zh) || len(en) == 0 {
			t.Fatalf("panels en = %d, zh = %d, want the same number", len(en), len(zh))
		}
		for key, sig := range en {
			if zh[key] == sig {
				t.Errorf("signature of %s is the same in en and zh", key)
			}
		}
	})
}

func equalSignatures(a, b map[string]string) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}
