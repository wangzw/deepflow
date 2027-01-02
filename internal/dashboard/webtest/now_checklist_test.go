//go:build browser

package webtest

import (
	"strings"
	"testing"
)

// nowFocusScript presses the "show more" button of each list until the
// press that removes it, and reports where the focus is at that moment,
// before the panel is rebuilt, and whether the rebuilt panel has that
// control.
const nowFocusScript = `
ctx.fmt = { number: String, dateTime: (s) => s, date: (s) => s, tokens: String };
ctx.time = (e) => e;
const values = new Map();
ctx.ui = { get: (k, d) => (values.has(k) ? values.get(k) : d), set: (k, v) => values.set(k, v) };
ctx.talk = () => {};
const s = await state("now/snapshot-busy.json");
const base = s.blocks.pending.items;
const items = Array.from({ length: 30 }, (_, i) => ({ ...base[i % 5], id: "x" + i }));
const manyPending = { ...s, blocks: { ...s.blocks, pending: { items } } };
const noTasks = { ...s, blocks: { ...s.blocks, demands: { demands: s.blocks.demands.demands.map((d) => ({ ...d, tasks: [] })) } } };
const cases = {
  pending: ["pending", 0, manyPending],
  demands: ["demands", 0, s],
  started: ["units", 0, s],
  waiting: ["units", 1, s],
  alone: ["demands", 0, noTasks],
};
const host = document.body.appendChild(document.createElement("div"));
const out = {};
for (const [name, [module, index, st]] of Object.entries(cases)) {
  values.clear();
  const m = await import("/web/views/now/" + module + ".js");
  out[name] = { last: false, key: null, inPanel: false, survives: false };
  for (let n = 0; n < 20; n++) {
    const panel = m.panels(st, ctx)[index].build();
    host.replaceChildren(panel);
    const more = panel.querySelector(".more");
    if (more === null) {
      break;
    }
    more.click();
    const active = document.activeElement;
    const next = m.panels(st, ctx)[index].build();
    if (next.querySelector(".more") === null) {
      const key = active?.getAttribute("data-focus-key") ?? null;
      out[name] = {
        last: true,
        key,
        inPanel: panel.contains(active),
        survives: key !== null && [...next.querySelectorAll("[data-focus-key]")].some((e) => e.getAttribute("data-focus-key") === key),
      };
      break;
    }
  }
}
host.remove();
return out;
`

type nowFocusHandover struct {
	Last     bool    `json:"last"`
	Key      *string `json:"key"`
	InPanel  bool    `json:"inPanel"`
	Survives bool    `json:"survives"`
}

// TestNowMoreButtonHandsFocusOver checks that the press that removes a
// "show more" button leaves the focus on a control of the same panel that the
// rebuilt panel keeps, so the focus is not lost with the button; in "alone"
// the button is the panel's only control.
func TestNowMoreButtonHandsFocusOver(t *testing.T) {
	p := openNowPanel(t, Options{Fixture: "snapshot.json"}, "units")
	var got map[string]nowFocusHandover
	nowEval(p, "en", nowFocusScript, &got)
	for _, name := range []string{"pending", "demands", "started", "waiting", "alone"} {
		h := got[name]
		switch {
		case !h.Last:
			t.Errorf("%s: no press removed the more button", name)
		case h.Key == nil:
			t.Errorf("%s: focus is on no control with a data-focus-key after the last press", name)
		case !h.InPanel:
			t.Errorf("%s: focus is on %q, outside the panel", name, *h.Key)
		case !h.Survives:
			t.Errorf("%s: the rebuilt panel has no control %q", name, *h.Key)
		}
	}
	checkNoViolations(t, p)
}

const nowControlsScript = `(() => {
  const root = document.getElementById("harness-view");
  const controls = [...root.querySelectorAll("a, button, input, select, textarea, summary, [tabindex]:not([tabindex='-1'])")];
  const count = {};
  for (const e of controls) {
    const k = e.getAttribute("data-focus-key");
    if (k !== null) {
      count[k] = (count[k] ?? 0) + 1;
    }
  }
  return {
    controls: controls.length,
    missing: controls.filter((e) => !e.hasAttribute("data-focus-key")).map((e) => e.tagName + " " + e.textContent.trim().slice(0, 40)),
    duplicated: Object.keys(count).filter((k) => count[k] > 1),
    nested: root.querySelectorAll("button a, button button, a button, a a").length,
  };
})()`

type nowControls struct {
	Controls   int      `json:"controls"`
	Missing    []string `json:"missing"`
	Duplicated []string `json:"duplicated"`
	Nested     int      `json:"nested"`
}

// TestNowControlsCarryFocusKeys checks that, with every row expanded and every
// list complete, each link and control of the view has a data-focus-key that
// no other has, so the skeleton can restore the focus after a push, and that
// no control sits inside another.
func TestNowControlsCarryFocusKeys(t *testing.T) {
	for _, fixture := range []string{"now/snapshot-busy.json", "snapshot.json", "snapshot-all.json"} {
		t.Run(fixture, func(t *testing.T) {
			p := openNow(t, fixture, "en")
			nowExpandAll(p)
			var c nowControls
			p.eval(nowControlsScript, &c)
			if c.Controls == 0 {
				t.Fatal("the view has no control")
			}
			if len(c.Missing) != 0 {
				t.Errorf("controls without data-focus-key: %q", c.Missing)
			}
			if len(c.Duplicated) != 0 {
				t.Errorf("data-focus-key used twice: %q", c.Duplicated)
			}
			if c.Nested != 0 {
				t.Errorf("%d controls sit inside another control", c.Nested)
			}
			checkNoViolations(t, p)
		})
	}
}

// TestNowExpanderOnlyWhereThereIsDetail checks that a demand with no task and
// an anomaly with no affected object have no expander, because pressing it
// would change nothing.
func TestNowExpanderOnlyWhereThereIsDetail(t *testing.T) {
	p := openNowPanel(t, Options{Fixture: "now/snapshot-busy.json"}, "demands")
	nowShowAll(p, "now-demands")
	const empty = `[data-key="demand.project-a.REQ-9"]`
	if p.Count(empty) != 1 {
		t.Fatal("the demand without tasks is not listed")
	}
	if p.Count(empty+" .now-expander") != 0 {
		t.Error("the demand without tasks has an expander")
	}
	checkContains(t, "title", p.Text(empty), "Archive old runs")
	if p.Count(`[data-key="demand.project-a.REQ-5"] .now-expander`) != 1 {
		t.Error("a demand with tasks has no expander")
	}
	var anomalies struct {
		Rows      int `json:"rows"`
		Expanders int `json:"expanders"`
	}
	nowEval(p, "en", `
ctx.fmt = { number: String, dateTime: (s) => s };
ctx.time = (e) => e;
ctx.ui = { get: (k, d) => d, set() {} };
ctx.talk = () => {};
const s = structuredClone(await state("now/snapshot-busy.json"));
for (const a of s.blocks.anomalies.anomalies) { a.affected = []; }
const root = (await import("/web/views/now/anomalies.js")).panels(s, ctx)[0].build();
return { rows: root.querySelectorAll(".now-anomaly").length, expanders: root.querySelectorAll(".now-anomaly .now-expander").length };`, &anomalies)
	if anomalies.Rows == 0 || anomalies.Expanders != 0 {
		t.Errorf("%d anomalies without affected objects have %d expanders, want some rows and no expander", anomalies.Rows, anomalies.Expanders)
	}
	checkNoViolations(t, p)
}

// TestNowClippedTextHasTitle checks, with every row expanded, that each
// element the style sheet clips with an ellipsis carries its whole text in
// its title, and that the values of the unit detail's field table wrap.
func TestNowClippedTextHasTitle(t *testing.T) {
	p := openNow(t, "now/snapshot-busy.json", "en")
	nowExpandAll(p)
	var got struct {
		Clipped   int      `json:"clipped"`
		Untitled  []string `json:"untitled"`
		Values    int      `json:"values"`
		Unwrapped int      `json:"unwrapped"`
	}
	p.eval(`(() => {
  const clipped = [...document.querySelectorAll("#harness-view *")].filter((e) => getComputedStyle(e).textOverflow === "ellipsis");
  const values = [...document.querySelectorAll("#harness-view .now-fields > dd")];
  return {
    clipped: clipped.length,
    untitled: clipped.filter((e) => e.getAttribute("title") !== e.textContent).map((e) => e.getAttribute("class") + " " + e.textContent),
    values: values.length,
    unwrapped: values.filter((e) => getComputedStyle(e).overflowWrap !== "anywhere").length,
  };
})()`, &got)
	if got.Clipped == 0 || got.Values == 0 {
		t.Fatalf("%d clipped texts and %d field values, want some of each", got.Clipped, got.Values)
	}
	if len(got.Untitled) != 0 {
		t.Errorf("clipped texts without their whole text in a title: %q", got.Untitled)
	}
	if got.Unwrapped != 0 {
		t.Errorf("%d of %d field values do not wrap anywhere", got.Unwrapped, got.Values)
	}
	checkNoViolations(t, p)
}

type nowNullRender struct {
	Anchors []string `json:"anchors"`
}

// TestNowNullableFieldsRender checks the records of snapshot-busy.json whose
// nullable fields are null: units, tasks, dependencies, units behind or in a
// chain, blocked units, pending targets and blockers without an issue show as
// #id text and no link; a waiting fact without a time, an ended unit without
// an end time and a question without a session show without error.
func TestNowNullableFieldsRender(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			p := openNow(t, "now/snapshot-busy.json", lang)
			nowExpandAll(p)
			var got nowNullRender
			p.eval(`({anchors: [...document.querySelectorAll("#harness-view a")].map((a) => a.textContent.trim())})`, &got)
			for _, a := range got.Anchors {
				switch a {
				case "#53", "#51", "#70", "#22":
					t.Errorf("issue %s is a link, its issue is null", a)
				}
			}
			if !strings.Contains(p.Text(nowRow("waiting", "53")), "#53") {
				t.Error("the unit without an issue is not shown as #53")
			}
			if p.Count(nowRow("waiting", "53")+" .now-wait-since") != 0 {
				t.Error("a wait without a time has a time mark")
			}
			if p.Count(nowRow("waiting", "53")+" .now-wait-text") != 1 {
				t.Error("a wait without a time has no text")
			}
			if got := p.Text(`[data-key="now-strip"] .now-station-end .now-station-count`); got != "2" {
				t.Errorf("landed today = %q, want 2 with a landed unit that has no end time", got)
			}
			detail := p.Text(nowRow("waiting", "52") + " .now-unit-detail")
			if !strings.Contains(detail, "Is the compression level fixed?") {
				t.Error("the question without a session is missing")
			}
			if n := strings.Count(detail, nowPick(lang, "Asked by", "提出者")); n != 1 {
				t.Errorf("%d questions name a session, want 1", n)
			}
			checkNoViolations(t, p)
		})
	}
}

// TestNowChineseWording checks the Chinese texts that design-dashboard
// words out.
func TestNowChineseWording(t *testing.T) {
	p := openNow(t, "snapshot.json", "zh")
	want := map[string]string{
		"Units blocking the train":      "挡住合并列车的单元",
		"Broken target branches":        "目标分支的故障",
		"Last landing":                  "最近一次落地",
		"Last landed":                   "最近一次落地",
		"Last check":                    "最近一次核对成功",
		"No check has finished yet":     "还没有核对成功过",
		"Broken":                        "有故障",
		"Paused":                        "已暂停",
		"Recent activity":               "最近动态",
		"Nothing has happened recently": "最近没有动态",
		"Cancel":                        "撤销",
		"Cancelled":                     "已撤销",
		"Accepted":                      "已受理",
		"Declined":                      "没有受理",
		"Insufficient":                  "信息不够",
	}
	var got map[string]string
	p.eval(`import("/web/views/now.js").then((m) => m.default.messages.zh)`, &got)
	for key, zh := range want {
		if got[key] != zh {
			t.Errorf("Chinese text of %q = %q, want %q", key, got[key], zh)
		}
	}
}

const nowTalkKeysScript = `
ctx.fmt = { number: String, dateTime: (s) => s, date: (s) => s, tokens: String };
ctx.time = (e) => e;
ctx.ui = { get: (k, d) => d, set: () => {} };
ctx.talk = () => {};
const s = await state("now/snapshot-busy.json");
const twin = { ...s.blocks.units.units[0], project: "project-b" };
const st = { ...s, blocks: { ...s.blocks, units: { units: [...s.blocks.units.units, twin] } } };
const m = await import("/web/views/now/units.js");
const keys = m.panels(st, ctx).flatMap((p) => [...p.build().querySelectorAll(".now-talk")].map((b) => b.getAttribute("data-focus-key")));
return { keys, twins: st.blocks.units.units.filter((u) => u.id === twin.id).length };
`

// TestNowTalkButtonsOfSameIDInTwoProjects checks that the "talk about it"
// buttons of two units with one number in two projects have their own focus
// keys.
func TestNowTalkButtonsOfSameIDInTwoProjects(t *testing.T) {
	p := openNowPanel(t, Options{Fixture: "snapshot.json"}, "units")
	var got struct {
		Keys  []string `json:"keys"`
		Twins int      `json:"twins"`
	}
	nowEval(p, "en", nowTalkKeysScript, &got)
	if got.Twins != 2 {
		t.Fatalf("%d units share the number, want 2", got.Twins)
	}
	seen := map[string]bool{}
	for _, k := range got.Keys {
		if seen[k] {
			t.Errorf("focus key %q is used by two buttons", k)
		}
		seen[k] = true
	}
	checkNoViolations(t, p)
}
