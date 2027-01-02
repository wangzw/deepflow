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
// conversation bar open, in English, every link and control of the page
// carries a data-focus-key no other element carries and no control sits
// inside another, so the skeleton finds the focus again after an update.
// Keys do not depend on the language (TestBrowserPropertyFocusKeysStable), so
// one language is enough. Each problem is reported once, with the first place
// it showed and how many places showed it.
func TestBrowserPropertyFocusKeys(t *testing.T) {
	fixtures := propsFixtures(t)
	r := openProps(t, "en")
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
		t.Errorf("en: %s (first with %s, %s)", problem, p.first, propsPlaces(p.times))
	}
}

// propsUnitLinks lists the text and data-focus-key of each link in the holds
// and questions of unit 120's card and in the holds of unit 134 as a train
// blocker.
const propsUnitLinks = `[...document.querySelectorAll('.work-card[data-key="120"] :is(.work-hold, .work-question) a, .work-train-blocker[data-key="134"] .work-hold a')].map((a) =>
  [a.textContent, a.getAttribute("data-focus-key")])`

// propsNowUnitLinks lists the place and text and the data-focus-key of each
// link in the hold marks and the detail lists of unit 120's row, in the
// affected objects of an anomaly, in the blocked actions of a dispatch stop
// and in the train blockers of the current view; the place is "hold marks",
// the label of the detail's field or the class of the list without "now-".
const propsNowUnitLinks = `[...document.querySelectorAll('.now-unit[data-key="unit.project-a.120"] :is(.now-wait-holds, .now-detail-list) a')].map((a) =>
  [(a.closest(".now-wait-holds") ? "hold marks" : a.closest("dd").previousElementSibling.textContent) + " " + a.textContent,
    a.getAttribute("data-focus-key")]).concat([...document.querySelectorAll("#main :is(.now-anomaly-detail, .now-blocked, .now-blockers) a")].map((a) =>
  [a.closest(".now-anomaly-detail, .now-blocked, .now-blockers").className.replace("now-", "") + " " + a.textContent, a.getAttribute("data-focus-key")]))`

// propsItem is an item label of project-a whose issue links to an address.
func propsItem(id string) map[string]any {
	return map[string]any{
		"id": id, "kind": "unit", "project": "project-a", "title": "Unit " + id,
		"issue": map[string]any{"text": "#" + id, "url": "https://example.com/issues/" + id},
	}
}

// propsAffected is one affected object of kind for each item of ids, each
// object named by its kind and the item.
func propsAffected(kind string, ids ...string) []any {
	var list []any
	for _, id := range ids {
		list = append(list, map[string]any{
			"object":     map[string]any{"kind": kind, "id": kind + "-" + id, "project": "project-a", "item": propsItem(id), "session": nil, "title": ""},
			"since":      "2027-01-01T09:40:00Z",
			"waiting":    []any{},
			"last_error": "",
		})
	}
	return list
}

// propsScrollBoxes lists the data-focus-key and label of each scroll box of
// the main slot.
const propsScrollBoxes = `[...document.querySelectorAll('#main [role="region"][tabindex="0"]')].map((box) =>
  [box.getAttribute("data-focus-key"), box.getAttribute("aria-label")])`

// TestBrowserPropertyFocusKeysStable checks that focus keys name the same
// element across changes, so the focus the skeleton restores after a push is
// where the user left it. On the work board and in the current view, with
// unit 120 holding three holds, three questions, three dependencies and three
// blocked units, the first hold's reason holding three links, the first of
// three train blockers holding three holds, and an open anomaly and one under
// a dispatch stop each affecting three objects, a push without the middle
// hold, question, dependency, blocked unit, link, blocker, blocker's hold and
// affected objects leaves every remaining link with the key it had. On the
// usage view, every scroll box keeps its key when the language changes.
func TestBrowserPropertyFocusKeysStable(t *testing.T) {
	fixtures := propsFixtures(t)
	r := openProps(t, "en")
	board := propsFixtureAt(t, fixtures, "work/snapshot-board.json")
	busy := propsFixtureAt(t, fixtures, "now/snapshot-busy.json")
	link := func(name string) string { return fmt.Sprintf(`<a href="https://example.com/%s">%s</a>`, name, name) }
	keys := func(entry, links string, middle bool) map[string]string {
		t.Helper()
		drop := func(list []any) []any {
			if middle {
				return list
			}
			return slices.Delete(list, 1, 2)
		}
		data := eventData(t, board.path)
		blocks, _ := data["blocks"].(map[string]any)
		var anomalies, stops []any
		busyBlocks, _ := eventData(t, busy.path)["blocks"].(map[string]any)
		for _, a := range busyBlocks["anomalies"].(map[string]any)["anomalies"].([]any) {
			switch a := a.(map[string]any); a["key"] {
			case "run-silent:run-301":
				a["affected"] = drop(propsAffected("run", "46", "47", "48"))
				anomalies = append(anomalies, a)
			case "usage-limit":
				a["affected"] = drop(propsAffected("action", "40", "41", "42"))
				anomalies = append(anomalies, a)
			}
		}
		for _, s := range busyBlocks["dispatch_stop"].(map[string]any)["reasons"].([]any) {
			if s.(map[string]any)["reason"] == "usage-limit" {
				stops = append(stops, s)
			}
		}
		if len(anomalies) != 2 || len(stops) != 1 {
			t.Fatalf("%s: %d of the anomalies run-silent:run-301 and usage-limit and %d usage-limit dispatch stops", busy.path, len(anomalies), len(stops))
		}
		blocks["anomalies"] = map[string]any{"anomalies": anomalies}
		blocks["dispatch_stop"] = map[string]any{"reasons": stops}
		branch := blocks["train"].(map[string]any)["projects"].([]any)[0].(map[string]any)["branches"].([]any)[0].(map[string]any)
		first := branch["blockers"].([]any)[0].(map[string]any)
		if unit := first["unit"].(map[string]any)["id"]; unit != "134" {
			t.Fatalf("%s: the first blocker of the first branch is unit %v, want 134", board.path, unit)
		}
		first["holds"] = drop([]any{
			map[string]any{"kind": "architect", "reason_html": "<p>" + link("t1") + "</p>", "since": "2026-12-31T23:50:00Z", "by_user": false},
			map[string]any{"kind": "conflict", "reason_html": "<p>" + link("t2") + "</p>", "since": "2027-01-01T00:10:00Z", "by_user": false},
			map[string]any{"kind": "halted", "reason_html": "<p>" + link("t3") + "</p>", "since": "2027-01-01T00:20:00Z", "by_user": false},
		})
		blocker := func(id string) map[string]any {
			return map[string]any{
				"unit": propsItem(id), "since": "2027-01-01T00:30:00Z", "segments_waiting": 1,
				"holds": []any{map[string]any{"kind": "conflict", "reason_html": "<p>A conflict.</p>", "since": "2027-01-01T00:30:00Z", "by_user": false}},
			}
		}
		branch["blockers"] = drop([]any{first, blocker("135"), blocker("136")})
		unit := propsUnit(t, data, "120")
		unit["blocks"] = drop([]any{propsItem("123"), propsItem("124"), propsItem("125")})
		holds := []any{
			map[string]any{"kind": "halted", "reason_html": "<p>" + link("h1") + " " + link("h2") + " " + link("h3") + "</p>", "since": "2027-01-01T00:30:00Z", "by_user": false},
			map[string]any{"kind": "re-review", "reason_html": "<p>" + link("h4") + "</p>", "since": "2027-01-01T00:40:00Z", "by_user": false},
			map[string]any{"kind": "user-pause", "reason_html": "<p>" + link("h5") + "</p>", "since": "2027-01-01T00:50:00Z", "by_user": true},
		}
		questions := []any{
			map[string]any{"html": "<p>" + link("q1") + "</p>", "asked_at": "2027-01-01T09:00:00Z", "by": nil},
			map[string]any{"html": "<p>" + link("q2") + "</p>", "asked_at": "2027-01-01T09:10:00Z", "by": nil},
			map[string]any{"html": "<p>" + link("q3") + "</p>", "asked_at": "2027-01-01T09:20:00Z", "by": nil},
		}
		dependencies, _ := unit["dependencies"].([]any)
		if len(dependencies) != 3 {
			t.Fatalf("%s: unit 120 has %d dependencies, want 3", board.path, len(dependencies))
		}
		if !middle {
			holds[0].(map[string]any)["reason_html"] = "<p>" + link("h1") + " " + link("h3") + "</p>"
			holds, questions, dependencies = slices.Delete(holds, 1, 2), slices.Delete(questions, 1, 2), slices.Delete(dependencies, 1, 2)
		}
		unit["holds"], unit["questions"], unit["dependencies"] = holds, questions, dependencies
		r.at = entry + " with unit 120's lists, the train blockers and the affected objects"
		r.follow(board)
		r.s.Eval(`void (__props.sent = __props.blocks)`, nil)
		r.s.Stream.SendEvent("snapshot", data)
		r.settle()
		r.enter(propsEntryNamed(t, entry))
		r.closeBar()
		r.expandAll()
		r.violations()
		var pairs [][2]string
		r.s.Eval(links, &pairs)
		found := map[string]string{}
		for _, p := range pairs {
			found[p[0]] = p[1]
		}
		return found
	}
	for _, view := range []struct {
		entry, links string
		want         []string
	}{
		{"work board", propsUnitLinks, []string{"h1", "h3", "h5", "q1", "q3", "t1", "t3"}},
		{"now", propsNowUnitLinks, []string{
			"hold marks h1", "hold marks h3", "hold marks h5", "Holds h1", "Holds h3", "Holds h5",
			"Dependencies and waits #121", "Dependencies and waits #11", "Unanswered questions q1", "Unanswered questions q3", "Blocks #123", "Blocks #125",
			"anomaly-detail #46", "anomaly-detail #48", "blocked #40", "blocked #42", "blockers #134", "blockers #136",
		}},
	} {
		before := keys(view.entry, view.links, true)
		after := keys(view.entry, view.links, false)
		if got, want := slices.Sorted(maps.Keys(after)), slices.Sorted(slices.Values(view.want)); !slices.Equal(got, want) {
			t.Fatalf("%s: after the push, the page holds the links %q, want %q", view.entry, got, want)
		}
		for _, name := range slices.Sorted(maps.Keys(after)) {
			if after[name] != before[name] {
				t.Errorf("%s: the link %s had the data-focus-key %q, after a push that removed the middle entry of each list it has %q",
					view.entry, name, before[name], after[name])
			}
		}
	}

	usage := propsEntryNamed(t, "usage 7 days cost")
	for _, path := range []string{"snapshot.json", "snapshot-all.json"} {
		r.visit(usage, propsFixtureAt(t, fixtures, path))
		var en, zh [][2]string
		r.s.Eval(propsScrollBoxes, &en)
		r.choose(`body > header [data-focus-key="lang:zh"]`, "aria-pressed", "true")
		r.s.Eval(propsScrollBoxes, &zh)
		r.choose(`body > header [data-focus-key="lang:en"]`, "aria-pressed", "true")
		r.violations()
		if len(en) == 0 || len(zh) != len(en) {
			t.Fatalf("%s: the usage view shows the scroll boxes %v in English and %v in Chinese", r.at, en, zh)
		}
		for i := range en {
			if en[i][1] == zh[i][1] {
				t.Errorf("%s: the scroll box %q keeps its English label in Chinese", r.at, en[i][1])
			}
			if en[i][0] != zh[i][0] {
				t.Errorf("%s: the scroll box %q has the data-focus-key %q in English and %q in Chinese", r.at, en[i][1], en[i][0], zh[i][0])
			}
		}
	}
}

// propsFixtureAt returns the fixture of fixtures at path.
func propsFixtureAt(t *testing.T, fixtures []propsFixture, path string) propsFixture {
	t.Helper()
	i := slices.IndexFunc(fixtures, func(f propsFixture) bool { return f.path == path })
	if i < 0 {
		t.Fatalf("no snapshot fixture %s", path)
	}
	return fixtures[i]
}

// propsEntryNamed returns the entry of propsMatrix named name.
func propsEntryNamed(t *testing.T, name string) propsEntry {
	t.Helper()
	i := slices.IndexFunc(propsMatrix, func(e propsEntry) bool { return e.name == name })
	if i < 0 {
		t.Fatalf("no view state %s in the matrix", name)
	}
	return propsMatrix[i]
}

// propsUnit returns the unit with id in the units block of a snapshot's data.
func propsUnit(t *testing.T, data map[string]any, id string) map[string]any {
	t.Helper()
	blocks, _ := data["blocks"].(map[string]any)
	units, _ := blocks["units"].(map[string]any)
	list, _ := units["units"].([]any)
	for _, u := range list {
		if unit, ok := u.(map[string]any); ok && unit["id"] == id {
			return unit
		}
	}
	t.Fatalf("the snapshot has no unit %s", id)
	return nil
}

func propsPlaces(n int) string {
	if n == 1 {
		return "1 place"
	}
	return fmt.Sprintf("%d places", n)
}
