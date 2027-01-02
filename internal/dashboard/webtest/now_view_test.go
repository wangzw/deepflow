//go:build browser

package webtest

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/chromedp/chromedp"
)

const nowView = "views/now.js"

// openNow mounts the current view and waits until its style sheets are
// loaded: the harness builds the panels without waiting for them, and the
// layout moves when they arrive.
func openNow(t testing.TB, fixture, lang string) *Page {
	t.Helper()
	p := Open(t, Options{View: nowView, Fixture: fixture, Lang: lang})
	p.eval(`Promise.all([...document.querySelectorAll('link[rel="stylesheet"]')].map((link) =>
  link.sheet !== null ? null : new Promise((resolve, reject) => {
    link.addEventListener("load", resolve, { once: true });
    link.addEventListener("error", () => reject(new Error("style sheet " + link.href + " failed to load")), { once: true });
  }))).then(() => null)`, nil)
	return p
}

// nowExpandAll presses every expander and every "more" button of the view
// until none is left, and returns how many it pressed.
func nowExpandAll(p *Page) int {
	p.t.Helper()
	var pressed int
	p.eval(`(async () => {
  let n = 0;
  for (;;) {
    const b = document.querySelector('#harness-view button[aria-expanded="false"], #harness-view button.more');
    if (b === null) {
      return n;
    }
    b.click();
    n += 1;
    if (n > 3000) {
      throw new Error("expanding does not end");
    }
    await null;
  }
})()`, &pressed)
	return pressed
}

// nowShowAll presses the "more" buttons of the panel with the given key until
// its list is complete.
func nowShowAll(p *Page, panel string) {
	p.t.Helper()
	p.eval(fmt.Sprintf(`(async () => {
  for (let n = 0; n < 100; n++) {
    const b = document.querySelector(%s);
    if (b === null) {
      return;
    }
    b.click();
    await null;
  }
  throw new Error("showing more does not end");
})()`, jsString(`[data-key="`+panel+`"] button.more`)), nil)
}

func nowPanelKeys(p *Page, parent string) []string {
	p.t.Helper()
	var keys []string
	p.eval(fmt.Sprintf(`[...document.querySelector(%s).children].map((e) => e.getAttribute("data-key"))`, jsString(parent)), &keys)
	return keys
}

func nowBadge(p *Page) (text, tone string) {
	p.t.Helper()
	return p.Text("#harness-badge"), nowAttr(p, "#harness-badge", "data-tone")
}

// TestNowViewMountsAllPanels checks the whole view on the contract fixtures:
// the panel order, the tab badge, the optional panels, the empty sentences,
// and that a banner item moves focus into its panel.
func TestNowViewMountsAllPanels(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			p := openNow(t, "snapshot.json", lang)
			want := []string{"now-banner", "now-dispatch-stop", "now-pending", "now-anomalies", "now-strip", "now-columns"}
			if got := nowPanelKeys(p, "#harness-view"); !slices.Equal(got, want) {
				t.Errorf("panels = %q, want %q", got, want)
			}
			left := []string{"now-demands", "now-started", "now-waiting"}
			if got := nowPanelKeys(p, ".now-column-left"); !slices.Equal(got, left) {
				t.Errorf("left column = %q, want %q", got, left)
			}
			right := []string{"now-train", "now-recent"}
			if got := nowPanelKeys(p, ".now-column-right"); !slices.Equal(got, right) {
				t.Errorf("right column = %q, want %q", got, right)
			}

			label := "Current"
			if lang == "zh" {
				label = "当前"
			}
			if got := p.Text("#harness-label"); got != label {
				t.Errorf("tab label = %q, want %q", got, label)
			}
			text, tone := nowBadge(p)
			total := 0
			for _, c := range nowTexts(p, nowBannerItems+" .now-banner-count") {
				n, err := strconv.Atoi(c)
				if err != nil {
					t.Fatalf("banner count %q: %v", c, err)
				}
				total += n
			}
			if text != "4" || text != strconv.Itoa(total) || tone != "critical" {
				t.Errorf("badge = %q with tone %q, banner total %d, want 4 and critical", text, tone, total)
			}

			targets := map[string]string{
				"now.banner.pending":       "now-pending",
				"now.banner.dispatch-stop": "now-dispatch-stop",
				"now.banner.blockers":      "now-train",
				"now.banner.broken":        "now-train",
			}
			for focusKey, panel := range targets {
				p.Click(fmt.Sprintf(`%s[data-focus-key=%s]`, nowBannerItems, jsString(focusKey)))
				var focused string
				p.eval(`document.activeElement?.closest("[data-key]")?.getAttribute("data-key") ?? ""`, &focused)
				if focused != panel {
					t.Errorf("after the banner item %s focus is in %q, want %q", focusKey, focused, panel)
				}
			}
			nowCheckClearAndEmpty(t, lang)
			checkNoViolations(t, p)
		})
	}
}

// nowCheckClearAndEmpty checks the view on the fixture with nothing to do
// and on the one with no data.
func nowCheckClearAndEmpty(t *testing.T, lang string) {
	t.Helper()
	quiet := openNow(t, "now/snapshot-clear.json", lang)
	if text, tone := nowBadge(quiet); text != "" || tone != "" {
		t.Errorf("clear badge = %q with tone %q, want none", text, tone)
	}
	for _, key := range []string{"now-dispatch-stop", "now-pending"} {
		if n := quiet.Count(fmt.Sprintf(`[data-key=%q]`, key)); n != 0 {
			t.Errorf("clear state: %s shows, want it absent", key)
		}
	}
	// The one anomaly is acknowledged, so the panel holds only the
	// folded section and counts nothing.
	if n := quiet.Count(`[data-key="now-anomalies"] .now-anomaly`); n != 0 {
		t.Errorf("clear state: %d anomaly entries show, want the folded section only", n)
	}
	checkNoViolations(t, quiet)

	empty := openNow(t, "snapshot-empty.json", lang)
	if text, _ := nowBadge(empty); text != "" {
		t.Errorf("empty badge = %q, want none", text)
	}
	for _, key := range []string{"now-dispatch-stop", "now-pending", "now-anomalies"} {
		if n := empty.Count(fmt.Sprintf(`[data-key=%q]`, key)); n != 0 {
			t.Errorf("empty state: %s shows, want it absent", key)
		}
	}
	class := nowAttr(empty, nowBanner, "class")
	if strings.Contains(class, "banner-critical") || strings.Contains(class, "banner-warn") {
		t.Errorf("empty banner class = %q, want a clear banner", class)
	}
	for _, panel := range []string{"now-demands", "now-started", "now-waiting", "now-train", "now-recent"} {
		if n := empty.Count(fmt.Sprintf(`[data-key=%q] p.empty`, panel)); n != 1 {
			t.Errorf("empty state: %s shows %d empty sentences, want 1", panel, n)
		}
	}
	if n := empty.Count(nowStations); n != 5 {
		t.Errorf("empty state: %d stations, want 5", n)
	}
	checkNoViolations(t, empty)
}

// TestNowViewChineseHasNoMissingText opens the fullest fixtures in Chinese,
// expands everything and lets the harness report any text the table lacks.
func TestNowViewChineseHasNoMissingText(t *testing.T) {
	for _, fixture := range []string{"now/snapshot-busy.json", "snapshot-all.json"} {
		t.Run(fixture, func(t *testing.T) {
			p := openNow(t, fixture, "zh")
			if n := nowExpandAll(p); n == 0 {
				t.Error("nothing to expand")
			}
			checkNoViolations(t, p)
		})
	}
}

// TestNowViewChineseHasNoHalfWidthPunctuation expands everything of the
// fullest fixture in Chinese and checks the view's own text, the text nodes
// with a Chinese character and those that only separate parts, for an ASCII
// comma, semicolon, colon or full stop ending a clause. The fixture's own
// texts are English and are not checked, server HTML included.
func TestNowViewChineseHasNoHalfWidthPunctuation(t *testing.T) {
	p := openNow(t, "now/snapshot-busy.json", "zh")
	nowExpandAll(p)
	var bad []string
	p.eval(`[...document.querySelectorAll("#harness-view *:not(.now-html, .now-html *)")].flatMap((e) => [...e.childNodes]
  .filter((n) => n.nodeType === Node.TEXT_NODE && /\p{Script=Han}|^[\s\p{P}]+$/u.test(n.data) && /[,;:.](\s|$)/.test(n.data))
  .map((n) => e.localName + "." + e.getAttribute("class") + " " + JSON.stringify(n.data)))`, &bad)
	if len(bad) != 0 {
		t.Errorf("Chinese text with ASCII punctuation: %q", bad)
	}
	checkNoViolations(t, p)
}

// TestNowViewKeepsUIStateAcrossUpdates expands a pending line, a started
// unit, a demand and the acknowledged section, applies an update and checks
// that all four stay open and that the changed units moved or left.
func TestNowViewKeepsUIStateAcrossUpdates(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			p := openNow(t, "now/snapshot-busy.json", lang)
			nowShowAll(p, "now-started")
			nowShowAll(p, "now-waiting")
			opened := []string{
				`[data-key="pending.pd-24"] .now-expander`,
				nowRow("started", "45") + " .now-expander",
				`.now-demand .now-expander`,
				`[data-key="now-anomalies"] .now-acknowledged > .now-expander`,
			}
			for _, e := range opened {
				p.Click(e)
			}
			check := func(when string) {
				t.Helper()
				for _, e := range opened {
					if got := nowAttr(p, e, "aria-expanded"); got != "true" {
						t.Errorf("%s: %s has aria-expanded %q, want true", when, e, got)
					}
				}
				for _, detail := range []string{`[data-key="pending.pd-24"] .now-pending-detail`, nowRow("started", "45") + " .now-unit-detail", ".now-demand .now-tasks"} {
					if p.Count(detail) != 1 {
						t.Errorf("%s: %s is not shown", when, detail)
					}
				}
				if p.Count(`[data-key="now-anomalies"] .now-acknowledged .now-known`) == 0 {
					t.Errorf("%s: the acknowledged section is folded", when)
				}
			}
			check("before the update")
			if p.Count(nowRow("waiting", "54")) != 1 || p.Count(nowRow("started", "44")) != 1 {
				t.Fatal("unit 54 should wait and unit 44 should be started before the update")
			}

			p.Apply("now/update-busy.json")
			check("after the update")
			if p.Count(nowRow("waiting", "54")) != 0 || p.Count(nowRow("started", "54")) != 1 {
				t.Errorf("unit 54 did not move from the waiting list to the started list")
			}
			running := "Session running"
			if lang == "zh" {
				running = "会话在运行"
			}
			checkContains(t, "unit 54 row", p.Text(nowRow("started", "54")), running)
			if p.Count(nowRow("started", "44")) != 0 {
				t.Error("unit 44 ended but its row stays in the started list")
			}
			checkNoViolations(t, p)
		})
	}
}

// TestNowViewPanelSignatures checks, on the modules in the page, that a panel
// whose inputs did not change keeps its signature across an update, that
// repeating a call and changing only the server time change nothing, and that
// no signature holds the server time.
func TestNowViewPanelSignatures(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			p := nowModelPage(t, lang)
			var got struct {
				Keys      []string          `json:"keys"`
				Same      map[string]bool   `json:"same"`
				Repeat    map[string]bool   `json:"repeat"`
				Time      map[string]bool   `json:"time"`
				HoldsNow  []string          `json:"holdsNow"`
				Demands   []bool            `json:"demands"`
				Signature map[string]string `json:"signature"`
			}
			nowEval(p, lang, `
const now = (await import("/web/views/now.js")).default;
const demands = await import("/web/views/now/demands.js");
const full = {
  ...ctx,
  fmt: { number: (n) => String(n), tokens: (n) => String(n), date: (d) => d },
  ui: { get: (key, fallback) => fallback, set() {} },
  local: { get: () => undefined, set() {} },
  time: (e) => e,
  talk() {},
};
const first = await state("now/snapshot-busy.json");
const second = await state("now/snapshot-busy.json", "now/update-busy.json");
const later = { ...first, now: first.now + 60000 };
const sigs = (s) => Object.fromEntries(now.panels(s, full).map((panel) => [panel.key, panel.signature]));
const a = sigs(first);
const b = sigs(second);
const c = sigs(first);
const d = sigs(later);
const compare = (x, y) => Object.fromEntries(Object.keys(x).map((k) => [k, x[k] === y[k]]));
const demandSig = (s) => demands.panels(s, full)[0].signature;
return {
  keys: Object.keys(a),
  same: compare(a, b),
  repeat: compare(a, c),
  time: compare(a, d),
  holdsNow: Object.keys(a).filter((k) => [first, second, later].some((s) => a[k].includes(String(s.now)) || b[k].includes(String(s.now)))),
  demands: [demandSig(first) === demandSig(second)],
  signature: a,
};`, &got)
			want := []string{"now-banner", "now-dispatch-stop", "now-pending", "now-anomalies", "now-strip", "now-columns"}
			if !slices.Equal(got.Keys, want) {
				t.Fatalf("panel keys = %q, want %q", got.Keys, want)
			}
			for _, k := range []string{"now-banner", "now-dispatch-stop", "now-pending", "now-anomalies"} {
				if !got.Same[k] {
					t.Errorf("%s changed its signature although its inputs did not", k)
				}
			}
			if got.Same["now-columns"] {
				t.Error("now-columns keeps its signature although units changed")
			}
			if len(got.Demands) != 1 || !got.Demands[0] {
				t.Error("the demands panel changed its signature although its inputs did not")
			}
			for k, ok := range got.Repeat {
				if !ok {
					t.Errorf("%s: a repeated call gives another signature", k)
				}
			}
			for k, ok := range got.Time {
				if !ok {
					t.Errorf("%s: the signature follows state.now", k)
				}
			}
			if len(got.HoldsNow) != 0 {
				t.Errorf("signatures of %q hold the server time", got.HoldsNow)
			}
			checkNoViolations(t, p)
		})
	}
}

// TestNowViewExternalTextStaysText expands everything of the fixture with
// hostile text and checks that nothing in the view can run or style itself.
func TestNowViewExternalTextStaysText(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			p := openNow(t, "now/snapshot-busy.json", lang)
			nowExpandAll(p)
			if n := p.Count(`#harness-view :is(script, img, iframe)`); n != 0 {
				t.Errorf("%d script, img or iframe elements in the view, want none", n)
			}
			var attrs []string
			p.eval(`[...document.querySelectorAll("#harness-view *")].flatMap((e) =>
  [...e.attributes].filter((a) => a.name === "style" || a.name.startsWith("on")).map((a) => e.localName + "@" + a.name))`, &attrs)
			if len(attrs) != 0 {
				t.Errorf("elements with style or event handler attributes: %q", attrs)
			}
			var links []struct {
				Href string `json:"href"`
				Rel  string `json:"rel"`
			}
			p.eval(`[...document.querySelectorAll("#harness-view a")].map((a) => ({href: a.getAttribute("href") ?? "", rel: a.getAttribute("rel") ?? ""}))`, &links)
			if len(links) == 0 {
				t.Error("the fixture shows no link")
			}
			for _, l := range links {
				if !strings.HasPrefix(l.Href, "http://") && !strings.HasPrefix(l.Href, "https://") || l.Rel != "noopener noreferrer" {
					t.Errorf("link href %q rel %q, want http or https and noopener noreferrer", l.Href, l.Rel)
				}
			}
			checkNoViolations(t, p)
		})
	}
}

func nowTracks(p *Page) []float64 {
	p.t.Helper()
	var tracks string
	p.eval(`getComputedStyle(document.querySelector(".now-columns")).gridTemplateColumns`, &tracks)
	var sizes []float64
	for _, f := range strings.Fields(tracks) {
		n, err := strconv.ParseFloat(strings.TrimSuffix(f, "px"), 64)
		if err != nil {
			p.t.Fatalf("grid-template-columns %q: %v", tracks, err)
		}
		sizes = append(sizes, n)
	}
	return sizes
}

// TestNowViewLayoutFollowsWidth checks the two columns and the strip at a
// wide and a narrow content width, in a wide window as well as a narrow one,
// and that the style sheet is loaded.
func TestNowViewLayoutFollowsWidth(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			p := openNow(t, "snapshot.json", lang)
			var rules int
			p.eval(`[...document.styleSheets].find((s) => (s.href ?? "").endsWith("/web/views/now.css"))?.cssRules.length ?? 0`, &rules)
			if rules == 0 {
				t.Error("views/now.css is not among the page's style sheets or has no rules")
			}

			p.do(chromedp.EmulateViewport(1400, 900))
			wide := nowTracks(p)
			if len(wide) != 2 || math.Abs(wide[0]/wide[1]-1.9) > 0.05 {
				t.Errorf("wide tracks = %v, want two in the ratio 1.9 to 1", wide)
			}
			var direction string
			p.eval(`getComputedStyle(document.querySelector(".now-strip")).flexDirection`, &direction)
			if direction != "row" {
				t.Errorf("wide strip direction = %q, want row", direction)
			}

			const contentWidth = `(() => { document.getElementById("harness-view").style.inlineSize = %s; return true; })()`
			p.eval(fmt.Sprintf(contentWidth, `"900px"`), new(bool))
			if narrow := nowTracks(p); len(narrow) != 1 {
				t.Errorf("tracks of a 900 px content area in a 1400 px window = %v, want one", narrow)
			}
			p.eval(`getComputedStyle(document.querySelector(".now-strip")).flexDirection`, &direction)
			if direction != "column" {
				t.Errorf("strip direction in a 900 px content area of a 1400 px window = %q, want column", direction)
			}
			p.eval(fmt.Sprintf(contentWidth, `""`), new(bool))

			p.do(chromedp.EmulateViewport(900, 900))
			if narrow := nowTracks(p); len(narrow) != 1 {
				t.Errorf("narrow tracks = %v, want one", narrow)
			}
			p.eval(`getComputedStyle(document.querySelector(".now-strip")).flexDirection`, &direction)
			if direction != "column" {
				t.Errorf("narrow strip direction = %q, want column", direction)
			}
			checkNoViolations(t, p)
		})
	}
}
