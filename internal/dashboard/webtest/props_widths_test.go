//go:build browser

package webtest

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// propsWidths are the window widths of the narrow-width check, widest first,
// and propsHeight is the window height at each.
var propsWidths = []int64{1440, 1024, 768, 480, 360}

const propsHeight = 900

// propsWidthScan measures the page at its current size: the page's scroll and
// client widths, the main slot's content width, and in each shown slot, main
// and side, each table whose right edge passes the slot's content edge and
// that no sideways scroll box taking the keyboard focus holds, and each
// element with visible overflow whose content is wider than it, innermost
// only. An element is named by its slot, the key of the panel holding it, its
// tag and its classes. With the side slot shown it also scrolls the page to
// its end and back and reports the header's height and how far its bottom
// edge then passes the side slot's top edge.
const propsWidthScan = `(() => {
  const page = document.scrollingElement;
  const main = document.getElementById("main");
  const side = document.getElementById("side");
  const out = { page: page.scrollWidth, window: page.clientWidth, slot: 0, covered: 0, header: 0, cut: [], spill: [] };
  if (side.getClientRects().length > 0) {
    const top = page.scrollTop;
    page.scrollTop = page.scrollHeight;
    const header = document.getElementById("header").getBoundingClientRect();
    out.covered = header.bottom - side.getBoundingClientRect().top;
    out.header = header.height;
    page.scrollTop = top;
  }
  const box = (e) => ["auto", "scroll"].includes(getComputedStyle(e).overflowX) && e.getAttribute("tabindex") === "0" &&
    e.getAttribute("role") === "region" && (e.getAttribute("aria-label") ?? "").trim() !== "";
  for (const slot of [main, side].filter((s) => s.getClientRects().length > 0)) {
    const style = getComputedStyle(slot);
    const edge = slot.getBoundingClientRect().right - parseFloat(style.borderRightWidth) - parseFloat(style.paddingRight);
    if (slot === main) {
      out.slot = Math.round(main.clientWidth - parseFloat(style.paddingLeft) - parseFloat(style.paddingRight));
    }
    const name = (e) => slot.id + (e === slot ? "" : " " + (e.closest("#" + slot.id + " > *").getAttribute("data-key") ?? "panel") + " " +
      e.tagName.toLowerCase() + [...e.classList].map((c) => "." + c).join(""));
    for (const table of slot.querySelectorAll("table")) {
      let up = table.parentElement;
      while (up !== slot && !box(up)) {
        up = up.parentElement;
      }
      const right = table.getBoundingClientRect().right;
      if (up === slot && right > edge + 1) {
        out.cut.push({ what: name(table), by: Math.round(right - edge) });
      }
    }
    const spilling = [slot, ...slot.querySelectorAll("*")].filter((e) =>
      e.clientWidth > 0 && getComputedStyle(e).overflowX === "visible" && e.scrollWidth > e.clientWidth + 1);
    for (const e of spilling) {
      if (!spilling.some((inner) => inner !== e && e.contains(inner))) {
        out.spill.push({ what: name(e), scroll: e.scrollWidth, client: e.clientWidth });
      }
    }
  }
  return out;
})()`

// propsWidthFound is what propsWidthScan reports.
type propsWidthFound struct {
	Page    int     `json:"page"`
	Window  int     `json:"window"`
	Slot    int     `json:"slot"`
	Covered float64 `json:"covered"`
	Header  float64 `json:"header"`
	Cut     []struct {
		What string `json:"what"`
		By   int    `json:"by"`
	} `json:"cut"`
	Spill []struct {
		What   string `json:"what"`
		Scroll int    `json:"scroll"`
		Client int    `json:"client"`
	} `json:"spill"`
}

// TestBrowserPropertyNarrowWidths checks that at each window width of
// propsWidths, and at the widest once more with the conversation bar open so
// the main slot is narrow while the window is not, every view state of the
// matrix (usage at 7 days only, where the chart and its table show) with every
// snapshot fixture of its stream, fully expanded, in English, needs no
// sideways scrolling of the page, holds every table of the main slot and of
// the conversation bar inside its slot or in a sideways scroll box that takes
// the keyboard focus, has no element in either slot whose content spills out
// of it, and leaves the top of an open conversation bar below the header
// however far the page scrolls. Each problem is reported once, with the
// widths it showed at, the first place and how many places showed it.
func TestBrowserPropertyNarrowWidths(t *testing.T) {
	fixtures := RigFixtures(t)
	r := openProps(t, "en", fixtures)
	type seen struct {
		first  string
		widths []string
		times  int
	}
	problems := map[string]*seen{}
	note := func(problem, width, detail string) {
		p, ok := problems[problem]
		if !ok {
			p = &seen{first: r.at + " " + detail}
			problems[problem] = p
		}
		p.times++
		if !slices.Contains(p.widths, width) {
			p.widths = append(p.widths, width)
		}
	}
	measure := func(width string) {
		var found propsWidthFound
		r.s.Eval(propsWidthScan, &found)
		at := fmt.Sprintf("at %s, the main slot %d wide", width, found.Slot)
		if found.Page > found.Window {
			note("the page scrolls sideways", width, fmt.Sprintf("%s: the page is %d wide in a window of %d", at, found.Page, found.Window))
		}
		// Scroll offsets snap to whole pixels, which moves the sticky bar by
		// less than one.
		if found.Covered >= 1 {
			note("the header covers the top of the conversation bar", width, fmt.Sprintf("%s: %.2f px of it with the page scrolled to its end, the header %.2f px high", at, found.Covered, found.Header))
		}
		for _, c := range found.Cut {
			note("a table passes its slot's edge outside a scroll box: "+c.What, width, fmt.Sprintf("%s: %d px past the edge", at, c.By))
		}
		for _, s := range found.Spill {
			note("content spills out of its element: "+s.What, width, fmt.Sprintf("%s: %d wide in %d", at, s.Scroll, s.Client))
		}
	}
	for _, e := range rigMatrix {
		if e.tab == "usage" && !slices.Contains(e.press, `[data-focus-key="usage.days.7"]`) {
			continue
		}
		for _, f := range fixtures {
			if !e.fits(f) {
				continue
			}
			r.visit(e, f)
			r.Violations()
			for _, w := range propsWidths {
				r.s.Resize(w, propsHeight)
				measure(strconv.FormatInt(w, 10))
			}
			r.s.Resize(propsWidths[0], propsHeight)
			if !e.bar {
				r.openBar()
				measure(fmt.Sprintf("%d with the conversation bar open", propsWidths[0]))
			}
			r.Violations()
		}
	}
	for _, problem := range slices.Sorted(maps.Keys(problems)) {
		p := problems[problem]
		t.Errorf("en: %s, at widths %s (first with %s, %s)", problem, strings.Join(p.widths, "; "), p.first, propsPlaces(p.times))
	}
}

// propsHeaderSpill lists each element in the header with visible overflow
// whose content is wider than it, with the two widths, and each part of the
// header whose right edge passes the header's content edge, with by how much;
// an element is named by its tag and classes.
const propsHeaderSpill = `(() => {
  const header = document.getElementById("header");
  const style = getComputedStyle(header);
  const edge = header.getBoundingClientRect().right - parseFloat(style.borderRightWidth) - parseFloat(style.paddingRight);
  const name = (e) => e.tagName.toLowerCase() + [...e.classList].map((c) => "." + c).join("");
  return [
    ...[...header.querySelectorAll("*")].filter((e) =>
      e.clientWidth > 0 && getComputedStyle(e).overflowX === "visible" && e.scrollWidth > e.clientWidth + 1).map((e) =>
      name(e) + " " + e.scrollWidth + " wide in " + e.clientWidth),
    ...[...header.children].filter((e) => e.getBoundingClientRect().right > edge + 1).map((e) =>
      name(e) + " " + Math.round(e.getBoundingClientRect().right - edge) + " px past the header's content edge"),
  ];
})()`

// propsHeaderCut lists each element of the header that cuts its content and
// carries no title, as its tag and classes.
const propsHeaderCut = `[...document.querySelectorAll("#header *")].filter((e) =>
  e.clientWidth > 0 && getComputedStyle(e).overflowX !== "visible" && e.scrollWidth > e.clientWidth + 1 &&
  (e.getAttribute("title") ?? "") === "").map((e) => e.tagName.toLowerCase() + [...e.classList].map((c) => "." + c).join(""))`

// TestBrowserPropertyHeaderFits checks that at each window width of
// propsWidths, with the conversation bar open on the current view, a long
// project name, as the name of the only project and in the project switch of
// two, then also the notice of a lost connection, and the notice with the
// fixture's own short names, let the page, the header and every part of it
// stay within their width, put a title on every part that cuts its text, and
// leave the top of the bar below the header however far the page scrolls.
func TestBrowserPropertyHeaderFits(t *testing.T) {
	fixtures := RigFixtures(t)
	busy := propsFixtureAt(t, fixtures, "now/snapshot-busy.json")
	now := propsEntryNamed(t, "now")
	long := strings.TrimSpace(strings.Repeat("A project with a long name ", 4))
	measure := func(r *Rig) {
		t.Helper()
		for _, w := range propsWidths {
			r.s.Resize(w, propsHeight)
			var found propsWidthFound
			r.s.Eval(propsWidthScan, &found)
			var spill, cut []string
			r.s.Eval(propsHeaderSpill, &spill)
			r.s.Eval(propsHeaderCut, &cut)
			if found.Page > found.Window {
				t.Errorf("en, %s, at %d: the page is %d wide in a window of %d", r.at, w, found.Page, found.Window)
			}
			if found.Covered >= 1 {
				t.Errorf("en, %s, at %d: the header, %.2f px high, covers %.2f px of the conversation bar with the page scrolled to its end",
					r.at, w, found.Header, found.Covered)
			}
			if len(spill) > 0 {
				t.Errorf("en, %s, at %d: content spills out of the header or its parts: %s", r.at, w, strings.Join(spill, ", "))
			}
			if len(cut) > 0 {
				t.Errorf("en, %s, at %d: the header's %s cut their text and carry no title", r.at, w, strings.Join(cut, ", "))
			}
		}
		r.s.Resize(propsWidths[0], propsHeight)
		r.Violations()
	}
	lose := func(r *Rig) {
		t.Helper()
		r.at += ", the connection lost"
		r.s.Stream.Refuse(1000, 503)
		r.s.Stream.Drop()
		r.s.Wait(`document.querySelector("body > header .pill-warn") !== null`)
		measure(r)
	}
	r := openProps(t, "en", fixtures)
	for _, c := range []struct {
		what  string
		count int
	}{{"the only project", 1}, {"the first of two projects", 2}} {
		data := eventData(t, busy.Path)
		blocks, _ := data["blocks"].(map[string]any)
		projects, _ := blocks["projects"].(map[string]any)
		list, _ := projects["projects"].([]any)
		if len(list) < c.count {
			t.Fatalf("%s: %d projects, want at least %d", busy.Path, len(list), c.count)
		}
		list[0].(map[string]any)["name"] = long
		projects["projects"] = list[:c.count]
		r.at = fmt.Sprintf("now with %s named %q", c.what, long)
		r.follow(busy)
		r.s.Eval(`void (__props.sent = __props.blocks)`, nil)
		r.s.Stream.SendEvent("snapshot", data)
		r.settle()
		r.enter(now)
		r.openBar()
		measure(r)
	}
	lose(r)
	// The page would reconnect only at its next retry, so the notice with
	// the fixture's own names has a page of its own.
	own := openProps(t, "en", fixtures)
	own.at = "now with " + busy.Path
	own.follow(busy)
	own.push(busy)
	own.enter(now)
	own.openBar()
	lose(own)
}
