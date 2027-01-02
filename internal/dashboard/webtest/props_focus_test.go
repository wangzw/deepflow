//go:build browser

package webtest

import (
	"fmt"
	"maps"
	"slices"
	"testing"
)

// propsFocusScan lists, over the whole document, the links and controls
// without a data-focus-key, the keys more than one element carries and the
// controls inside another control, each element as the slot holding it, its
// tag and the first 40 characters of its text.
const propsFocusScan = `(() => {
  const name = (e) => (e.closest("#header, #main, #side")?.id ?? "body") + " " + e.tagName.toLowerCase() + " " +
    JSON.stringify(e.textContent.trim().replace(/\s+/g, " ").slice(0, 40));
  const keyed = new Map();
  const missing = [];
  for (const e of document.querySelectorAll('a[href], button, input, select, textarea, summary, [tabindex]:not([tabindex="-1"])')) {
    const key = e.getAttribute("data-focus-key");
    if (key === null) {
      missing.push(name(e));
    } else {
      keyed.set(key, [...(keyed.get(key) ?? []), name(e)]);
    }
  }
  return {
    missing,
    duplicated: [...keyed].filter(([, list]) => list.length > 1).map(([key, list]) => JSON.stringify(key) + " on " + list.join(", ")),
    nested: [...document.querySelectorAll("button a, button button, a button, a a")].map(name),
  };
})()`

// openBar opens the conversation bar with the header's button when it is
// closed and expands what it shows.
func (r *propsRig) openBar() {
	r.t.Helper()
	var open bool
	if r.s.Eval(`!document.getElementById("side").hidden`, &open); open {
		return
	}
	r.s.Click("body > header > button")
	r.s.Wait(`!document.getElementById("side").hidden`)
	r.expandAll()
}

// TestBrowserPropertyFocusKeys checks that on every view state of the matrix,
// with every snapshot fixture of its stream, fully expanded and with the
// conversation bar open, in both languages, every link and control of the
// page carries a data-focus-key no other element carries and no control sits
// inside another, so the skeleton finds the focus again after an update.
// Each problem is reported once, with the first place it showed and how many
// places showed it.
func TestBrowserPropertyFocusKeys(t *testing.T) {
	fixtures := propsFixtures(t)
	for _, lang := range propsLangs {
		t.Run(lang, func(t *testing.T) {
			r := openProps(t, lang)
			type seen struct {
				first string
				times int
			}
			problems := map[string]*seen{}
			note := func(kind string, list []string) {
				for _, element := range list {
					problem := kind + " " + element
					if p, ok := problems[problem]; ok {
						p.times++
					} else {
						problems[problem] = &seen{first: r.at, times: 1}
					}
				}
			}
			r.walk(fixtures, func(e propsEntry, _ propsFixture) {
				if !e.bar {
					r.openBar()
				}
				r.violations()
				var scan struct {
					Missing    []string `json:"missing"`
					Duplicated []string `json:"duplicated"`
					Nested     []string `json:"nested"`
				}
				r.s.Eval(propsFocusScan, &scan)
				note("no data-focus-key on", scan.Missing)
				note("data-focus-key used more than once:", scan.Duplicated)
				note("control inside another control:", scan.Nested)
			})
			for _, problem := range slices.Sorted(maps.Keys(problems)) {
				p := problems[problem]
				t.Errorf("%s: %s (first with %s, %s)", lang, problem, p.first, propsPlaces(p.times))
			}
		})
	}
}

func propsPlaces(n int) string {
	if n == 1 {
		return "1 place"
	}
	return fmt.Sprintf("%d places", n)
}
