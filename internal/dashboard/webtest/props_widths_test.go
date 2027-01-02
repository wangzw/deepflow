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
	fixtures := propsFixtures(t)
	r := openProps(t, "en")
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
	for _, e := range propsMatrix {
		if e.tab == "usage" && !slices.Contains(e.press, `[data-focus-key="usage.days.7"]`) {
			continue
		}
		for _, f := range fixtures {
			if !e.fits(f) {
				continue
			}
			r.visit(e, f)
			r.violations()
			for _, w := range propsWidths {
				r.s.Resize(w, propsHeight)
				measure(strconv.FormatInt(w, 10))
			}
			r.s.Resize(propsWidths[0], propsHeight)
			if !e.bar {
				r.openBar()
				measure(fmt.Sprintf("%d with the conversation bar open", propsWidths[0]))
			}
			r.violations()
		}
	}
	for _, problem := range slices.Sorted(maps.Keys(problems)) {
		p := problems[problem]
		t.Errorf("en: %s, at widths %s (first with %s, %s)", problem, strings.Join(p.widths, "; "), p.first, propsPlaces(p.times))
	}
}
