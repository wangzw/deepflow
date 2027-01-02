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
// client widths, the main slot's content width, each table of the main slot
// whose right edge passes the slot's content edge and that no sideways scroll
// box taking the keyboard focus holds, and each element of the main slot with
// visible overflow whose content is wider than it, innermost only. An element
// is named by the key of the panel holding it, its tag and its classes. A
// hidden main slot is not measured.
const propsWidthScan = `(() => {
  const page = document.scrollingElement;
  const main = document.getElementById("main");
  const out = { page: page.scrollWidth, window: page.clientWidth, slot: 0, cut: [], spill: [] };
  if (main.getClientRects().length === 0) {
    return out;
  }
  const style = getComputedStyle(main);
  const edge = main.getBoundingClientRect().right - parseFloat(style.borderRightWidth) - parseFloat(style.paddingRight);
  out.slot = Math.round(main.clientWidth - parseFloat(style.paddingLeft) - parseFloat(style.paddingRight));
  const name = (e) => e === main ? "main" : (e.closest("#main > *").getAttribute("data-key") ?? "panel") + " " +
    e.tagName.toLowerCase() + [...e.classList].map((c) => "." + c).join("");
  const box = (e) => ["auto", "scroll"].includes(getComputedStyle(e).overflowX) && e.getAttribute("tabindex") === "0" &&
    e.getAttribute("role") === "region" && (e.getAttribute("aria-label") ?? "").trim() !== "";
  for (const table of main.querySelectorAll("table")) {
    let up = table.parentElement;
    while (up !== main && !box(up)) {
      up = up.parentElement;
    }
    const right = table.getBoundingClientRect().right;
    if (up === main && right > edge + 1) {
      out.cut.push({ what: name(table), by: Math.round(right - edge) });
    }
  }
  const spilling = [main, ...main.querySelectorAll("*")].filter((e) =>
    e.clientWidth > 0 && getComputedStyle(e).overflowX === "visible" && e.scrollWidth > e.clientWidth + 1);
  for (const e of spilling) {
    if (!spilling.some((inner) => inner !== e && e.contains(inner))) {
      out.spill.push({ what: name(e), scroll: e.scrollWidth, client: e.clientWidth });
    }
  }
  return out;
})()`

// propsWidthFound is what propsWidthScan reports.
type propsWidthFound struct {
	Page   int `json:"page"`
	Window int `json:"window"`
	Slot   int `json:"slot"`
	Cut    []struct {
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
// sideways scrolling of the page, holds every table of the main slot inside
// the slot or in a sideways scroll box that takes the keyboard focus, and has
// no element in the main slot whose content spills out of it. Each problem is
// reported once, with the widths it showed at, the first place and how many
// places showed it.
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
		for _, c := range found.Cut {
			note("a table passes the main slot's edge outside a scroll box: "+c.What, width, fmt.Sprintf("%s: %d px past the edge", at, c.By))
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
