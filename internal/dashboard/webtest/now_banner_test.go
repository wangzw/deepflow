//go:build browser

package webtest

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
)

const (
	nowBanner      = `[data-key="now-banner"]`
	nowBannerItems = nowBanner + ` .now-banner-item`
	nowStations    = `[data-key="now-strip"] .now-station`
)

func nowAttr(p *Page, selector, attr string) string {
	p.t.Helper()
	var got *string
	p.eval(fmt.Sprintf(`document.querySelector(%s)?.getAttribute(%s) ?? null`, jsString(selector), jsString(attr)), &got)
	if got == nil {
		return ""
	}
	return *got
}

func nowAttrs(p *Page, selector, attr string) []string {
	p.t.Helper()
	var got []string
	p.eval(fmt.Sprintf(`[...document.querySelectorAll(%s)].map((e) => e.getAttribute(%s))`, jsString(selector), jsString(attr)), &got)
	return got
}

func nowTexts(p *Page, selector string) []string {
	p.t.Helper()
	var got []string
	p.eval(fmt.Sprintf(`[...document.querySelectorAll(%s)].map((e) => e.textContent)`, jsString(selector)), &got)
	return got
}

// TestNowBannerItemsAndJump checks the banner's categories, their order and
// counts, and that an item moves focus to the heading of its panel when the
// panel exists and does nothing when it does not.
func TestNowBannerItemsAndJump(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			p := openNowPanel(t, Options{Fixture: "snapshot.json", Lang: lang}, "banner")
			if class := nowAttr(p, nowBanner, "class"); !strings.Contains(class, "banner-critical") {
				t.Errorf("banner class = %q, want banner-critical", class)
			}
			keys := nowAttrs(p, nowBannerItems, "data-focus-key")
			want := []string{"now.banner.pending", "now.banner.dispatch-stop", "now.banner.blockers", "now.banner.broken"}
			if !slices.Equal(keys, want) {
				t.Errorf("banner items = %q, want %q (the empty anomalies category is left out)", keys, want)
			}
			if got := nowTexts(p, nowBannerItems+" .now-banner-count"); !slices.Equal(got, []string{"1", "1", "1", "1"}) {
				t.Errorf("banner counts = %q, want 1 for each", got)
			}
			if lang == "en" {
				checkContains(t, "first item", p.Text(nowBannerItems), "Pending items")
			} else {
				checkContains(t, "first item", p.Text(nowBannerItems), "待定事项")
			}
			if n := p.Count(nowBanner + ` [role="status"] [data-time]`); n != 0 {
				t.Errorf("the status region holds %d live time marks, want none", n)
			}
			if got := nowAttr(p, nowBanner+" .now-banner-checked time", "data-time"); got != "2027-01-01T10:29:00Z" {
				t.Errorf("last check mark = %q, want the block's checked_at", got)
			}

			p.Click(nowBannerItems)
			if calls := p.Calls(); len(calls) != 0 {
				t.Errorf("ctx calls after a jump = %v, want none", calls)
			}
			checkNoViolations(t, p)

			p.eval(`(() => {
  const section = document.createElement("section");
  section.setAttribute("data-key", "now-pending");
  const h = document.createElement("h2");
  h.setAttribute("tabindex", "-1");
  h.id = "jump-target";
  section.append(h);
  document.body.append(section);
})()`, nil)
			p.Click(nowBannerItems)
			var focused string
			p.eval(`document.activeElement?.id ?? ""`, &focused)
			if focused != "jump-target" {
				t.Errorf("focused element = %q after the jump, want the panel's heading", focused)
			}
			checkNoViolations(t, p)
		})
	}
}

// TestNowBannerClearState checks the banner with nothing to do: its
// sentence, the stage counts, the last landing, the last check, a block
// without a check, and the change to critical on an update.
func TestNowBannerClearState(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			p := openNowPanel(t, Options{Fixture: "now/snapshot-clear.json", Lang: lang}, "banner")
			class := nowAttr(p, nowBanner, "class")
			if strings.Contains(class, "banner-critical") || strings.Contains(class, "banner-warn") {
				t.Errorf("banner class = %q, want neither critical nor warn", class)
			}
			if n := p.Count(nowBannerItems); n != 0 {
				t.Errorf("%d attention items, want none", n)
			}
			stages := nowTexts(p, nowBanner+" .now-banner-stage")
			if lang == "en" {
				checkContains(t, "sentence", p.Text(nowBanner+` [role="status"]`), "Nothing needs you")
				if want := []string{"Queued 1", "In progress 2", "In review 1", "Ready to land 1"}; !slices.Equal(stages, want) {
					t.Errorf("stage counts = %q, want %q", stages, want)
				}
			} else {
				checkContains(t, "sentence", p.Text(nowBanner+` [role="status"]`), "没有要你处理的事")
				if want := []string{"排队 1", "进行中 2", "评审中 1", "待落地 1"}; !slices.Equal(stages, want) {
					t.Errorf("stage counts = %q, want %q", stages, want)
				}
			}
			if got := nowAttr(p, nowBanner+" .now-banner-landing time", "data-time"); got != "2027-01-01T08:50:00Z" {
				t.Errorf("last landing mark = %q, want the latest landing", got)
			}
			if got := nowAttr(p, nowBanner+" .now-banner-checked time", "data-time"); got != "2027-01-01T10:29:00Z" {
				t.Errorf("last check mark = %q, want the block's checked_at", got)
			}
			checkNoViolations(t, p)

			p.Apply("now/update-clear.json")
			if class := nowAttr(p, nowBanner, "class"); !strings.Contains(class, "banner-critical") {
				t.Errorf("banner class after the update = %q, want banner-critical", class)
			}
			if got := p.Text(nowBanner + ` [role="status"]`); strings.Contains(got, nowPick(lang, "Nothing needs you", "没有要你处理的事")) {
				t.Errorf("banner after the update = %q, want no clear sentence", got)
			}
			if n := p.Count(nowBanner + " .now-banner-stage, " + nowBanner + " .now-banner-landing"); n != 0 {
				t.Errorf("%d stage counts and last landing marks after the update, want none", n)
			}
			checkNoViolations(t, p)

			q := nowModelPage(t, lang)
			var got struct {
				Text    string `json:"text"`
				Checked int    `json:"checked"`
			}
			nowEval(q, lang, `
const banner = await import("/web/views/now/banner.js");
const zh = { ...vocab.messages, ...banner.messages };
const view = {
  ...ctx,
  t: (text, params) => (lang === "zh" ? zh[text] : text).replace(/\{(\w+)\}/g, (whole, name) => String(params?.[name] ?? whole)),
  fmt: { number: String, dateTime: (s) => s }, time: (e) => e, ui: { get: (k, f) => f, set() {} }, navigate() {},
};
const s = structuredClone(await state("now/snapshot-clear.json"));
s.blocks.anomalies.checked_at = null;
const root = banner.panels(s, view)[0].build();
return { text: root.textContent, checked: root.querySelectorAll(".now-banner-checked time").length };`, &got)
			want := map[string]string{"en": "No check has finished yet", "zh": "还没有核对成功过"}[lang]
			checkContains(t, "banner without a check", got.Text, want)
			if got.Checked != 0 {
				t.Errorf("the banner without a check has %d check time marks, want none", got.Checked)
			}
			checkNoViolations(t, q)
		})
	}
}

// TestNowBannerSignature checks what the banner's signature covers: the
// language and the counts always, the time of the last check, and the stage
// totals and last landing only while nothing needs the user; it never covers
// state.now.
func TestNowBannerSignature(t *testing.T) {
	p := nowModelPage(t, "en")
	var got map[string]bool
	nowEval(p, "en", `
const banner = await import("/web/views/now/banner.js");
const zh = { ...vocab.messages, ...banner.messages };
const view = {
  ...ctx,
  t: (text, params) => (lang === "zh" ? zh[text] : text).replace(/\{(\w+)\}/g, (whole, name) => String(params?.[name] ?? whole)),
  fmt: { number: String, dateTime: (s) => s }, time: (e) => e, ui: { get: (k, f) => f, set() {} }, navigate() {},
};
const sig = (s, v = view) => banner.panels(s, v)[0].signature;
const changed = async (fixture, edit, v) => {
  const base = await state(fixture);
  const s = structuredClone(base);
  edit(s);
  return sig(base) !== sig(s, v);
};
const clear = "now/snapshot-clear.json";
return {
  now: await changed(clear, (s) => { s.now = "2027-01-01T10:45:00Z"; }),
  language: await changed(clear, () => {}, { ...view, lang: "zh" }),
  checked: await changed(clear, (s) => { s.blocks.anomalies.checked_at = null; }),
  clearStages: await changed(clear, (s) => { s.blocks.units.units[0].stage = "ready"; }),
  clearLanding: await changed(clear, (s) => { s.blocks.train.projects[0].branches[0].last_landed.at = "2027-01-01T09:50:00Z"; }),
  busyStages: await changed("now/snapshot-busy.json", (s) => { s.blocks.units.units.find((u) => u.status !== "ended").stage = "done"; }),
  busyCount: await changed("now/snapshot-busy.json", (s) => { s.blocks.pending.items.pop(); }),
};`, &got)
	want := map[string]bool{
		"now": false, "language": true, "checked": true, "clearStages": true, "clearLanding": true,
		"busyStages": false, "busyCount": true,
	}
	for k, w := range want {
		if got[k] != w {
			t.Errorf("signature changed on %s = %v, want %v", k, got[k], w)
		}
	}
	checkNoViolations(t, p)
}

type nowStation struct {
	Count int
	Class string
}

func nowStationsOf(t *testing.T, p *Page) []nowStation {
	t.Helper()
	var raw []struct {
		Count string `json:"count"`
		Class string `json:"class"`
	}
	p.eval(`[...document.querySelectorAll(`+jsString(nowStations)+`)].map((e) => ({count: e.querySelector(".now-station-count").textContent, class: e.getAttribute("class")}))`, &raw)
	out := make([]nowStation, len(raw))
	for i, r := range raw {
		if _, err := fmt.Sscanf(r.Count, "%d", &out[i].Count); err != nil {
			t.Fatalf("station %d count %q: %v", i, r.Count, err)
		}
		out[i].Class = r.Class
	}
	return out
}

func checkStations(t *testing.T, name string, got []nowStation, counts []int, warn []bool) {
	t.Helper()
	if len(got) != 5 {
		t.Fatalf("%s: %d stations, want 5", name, len(got))
	}
	for i, s := range got {
		if s.Count != counts[i] {
			t.Errorf("%s: station %d count %d, want %d", name, i, s.Count, counts[i])
		}
		if empty := strings.Contains(s.Class, "now-station-empty"); empty != (counts[i] == 0) {
			t.Errorf("%s: station %d class %q, hollow = %v for count %d", name, i, s.Class, empty, counts[i])
		}
		if marked := strings.Contains(s.Class, "now-station-warn"); marked != warn[i] {
			t.Errorf("%s: station %d class %q, warn = %v, want %v", name, i, s.Class, marked, warn[i])
		}
		if end := strings.Contains(s.Class, "now-station-end"); end != (i == 4) {
			t.Errorf("%s: station %d class %q, end ring = %v", name, i, s.Class, end)
		}
	}
}

// TestNowStripStations checks the five stations: their numbers (landed today
// counts only units that ended today), the hollow and attention marks, the
// captions, and that a click goes to the work view.
func TestNowStripStations(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			p := openNowPanel(t, Options{Fixture: "snapshot.json", Lang: lang}, "banner")
			checkStations(t, "snapshot.json", nowStationsOf(t, p), []int{1, 1, 0, 1, 0}, []bool{true, false, false, true, false})
			captions := nowTexts(p, nowStations+" .now-station-caption")
			if lang == "en" {
				if want := []string{"Queued", "In progress", "In review", "Ready to land", "Landed today"}; !slices.Equal(captions, want) {
					t.Errorf("captions = %q, want %q", captions, want)
				}
			} else if want := []string{"排队", "进行中", "评审中", "待落地", "今天落地"}; !slices.Equal(captions, want) {
				t.Errorf("captions = %q, want %q", captions, want)
			}
			checkNoViolations(t, p)

			c := openNowPanel(t, Options{Fixture: "now/snapshot-clear.json", Lang: lang}, "banner")
			checkStations(t, "now/snapshot-clear.json", nowStationsOf(t, c), []int{1, 2, 1, 1, 1}, make([]bool, 5))
			c.Click(nowStations)
			calls := c.Calls()
			if len(calls) != 1 || calls[0].Name != "navigate" || len(calls[0].Args) != 1 {
				t.Fatalf("calls after a click = %v, want one navigate", calls)
			}
			var params map[string]*string
			if err := json.Unmarshal(calls[0].Args[0], &params); err != nil || len(params) != 1 || params["view"] == nil || *params["view"] != "work" {
				t.Errorf("navigate params = %s, want {view: work}", calls[0].Args[0])
			}
			checkNoViolations(t, c)

			b := openNowPanel(t, Options{Fixture: "now/snapshot-busy.json", Lang: lang}, "banner")
			checkStations(t, "now/snapshot-busy.json", nowStationsOf(t, b), []int{6, 8, 5, 8, 2}, []bool{true, true, true, true, false})
			checkNoViolations(t, b)
		})
	}
}
