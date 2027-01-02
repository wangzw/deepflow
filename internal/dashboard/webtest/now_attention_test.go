//go:build browser

package webtest

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"
)

func nowTalks(t *testing.T, p *Page) []string {
	t.Helper()
	var talked []string
	for _, c := range p.Calls() {
		if c.Name == "talk" {
			var s string
			if err := json.Unmarshal(c.Args[0], &s); err != nil {
				t.Fatal(err)
			}
			talked = append(talked, s)
		}
	}
	return talked
}

func nowUISets(t *testing.T, p *Page) []string {
	t.Helper()
	var sets []string
	for _, c := range p.Calls() {
		if c.Name == "ui.set" {
			var key string
			if err := json.Unmarshal(c.Args[0], &key); err != nil {
				t.Fatal(err)
			}
			sets = append(sets, key)
		}
	}
	return sets
}

func checkPanelAbsent(t *testing.T, fixture, lang, module, key string) {
	t.Helper()
	p := openNowPanel(t, Options{Fixture: fixture, Lang: lang}, module)
	if p.Count(fmt.Sprintf(`[data-key=%q]`, key)) != 0 {
		t.Errorf("%s: panel %s is shown, want it absent", fixture, key)
	}
	checkNoViolations(t, p)
}

// TestNowDispatchStopPanel checks the entry per reason, its projects, retry
// time and action text, the blocked actions under it, and that the anomaly
// panel does not list them.
func TestNowDispatchStopPanel(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			en := lang == "en"
			t.Run("snapshot", func(t *testing.T) {
				p := openNowPanel(t, Options{Fixture: "snapshot.json", Lang: lang}, "dispatch")
				const panel = `[data-key="now-dispatch-stop"] `
				if p.Count(panel+".now-stop") != 1 || p.Count(panel+".now-stop-project") != 1 {
					t.Fatal("want one reason with one project")
				}
				if p.Count(panel+`.now-stop-project time[data-time="2027-01-01T11:10:00Z"]`) != 1 {
					t.Error("the retry time mark is missing")
				}
				if en {
					checkContains(t, "reason", p.Text(panel+".now-stop"),
						"Rate or usage limit reached", "Project A", "Dispatch resumes by itself at the retry time")
				} else {
					checkContains(t, "reason", p.Text(panel+".now-stop"), "限流或账号额度用完", "到时自动再试")
				}
				if p.Count(panel+".now-blocked li") != 2 {
					t.Errorf("blocked actions = %d, want the two affected objects of the anomaly", p.Count(panel+".now-blocked li"))
				}
				checkContains(t, "blocked actions", p.Text(panel+".now-blocked"), "Project A", "usage limit reached")
				checkNoViolations(t, p)

				a := openNowPanel(t, Options{Fixture: "snapshot.json", Lang: lang}, "anomalies")
				if a.Count(`[data-key="anomaly.usage-limit:project-a"]`) != 0 {
					t.Error("the blocked action is also listed in the anomaly panel")
				}
			})
			t.Run("clear", func(t *testing.T) {
				checkPanelAbsent(t, "now/snapshot-clear.json", lang, "dispatch", "now-dispatch-stop")
			})
			t.Run("busy", func(t *testing.T) {
				p := openNowPanel(t, Options{Fixture: "now/snapshot-busy.json", Lang: lang}, "dispatch")
				const panel = `[data-key="now-dispatch-stop"] `
				if p.Count(panel+".now-stop") != 2 {
					t.Errorf("reasons = %d, want 2", p.Count(panel+".now-stop"))
				}
				limit := panel + `[data-key="stop.usage-limit"] `
				if p.Count(limit+".now-stop-project") != 2 {
					t.Errorf("usage limit projects = %d, want both", p.Count(limit+".now-stop-project"))
				}
				checkContains(t, "usage limit", p.Text(limit), "Project A", "Project B")
				token := p.Text(panel + `[data-key="stop.platform-token"]`)
				if en {
					checkContains(t, "platform token", token, "No retry time", "Log in to the forge again on the host", "authentication failed")
				} else {
					checkContains(t, "platform token", token, "没有重试时间", "在主机上重新登录代码托管平台")
				}
				checkNoViolations(t, p)
			})
			t.Run("empty", func(t *testing.T) {
				checkPanelAbsent(t, "snapshot-empty.json", lang, "dispatch", "now-dispatch-stop")
			})
		})
	}
}

const nowMoreScript = `
ctx.fmt = { number: String, dateTime: (s) => s };
ctx.time = (e) => e;
const values = new Map();
ctx.ui = { get: (k, d) => (values.has(k) ? values.get(k) : d), set: (k, v) => values.set(k, v) };
const pending = await import("/web/views/now/pending.js");
const translate = ctx.t;
ctx.t = (text, params) => (lang === "zh" && Object.hasOwn(pending.messages, text) ? pending.messages[text] : translate(text, params));
const s = await state("now/snapshot-busy.json");
const base = s.blocks.pending.items;
const items = Array.from({ length: 30 }, (_, i) => ({ ...base[i % 5], id: "x" + i }));
const st = { ...s, blocks: { ...s.blocks, pending: { items } } };
let root;
const render = () => { root = pending.panels(st, ctx)[0].build(); };
const snap = () => ({
  full: root.querySelectorAll(".now-pending-item").length,
  lines: root.querySelectorAll(".now-pending-line").length,
  more: root.querySelector(".more")?.textContent ?? null,
});
const out = [];
render(); out.push(snap());
root.querySelector(".more").click(); render(); out.push(snap());
root.querySelector(".more").click(); render(); out.push(snap());
return out;
`

type nowMoreSnap struct {
	Full  int     `json:"full"`
	Lines int     `json:"lines"`
	More  *string `json:"more"`
}

// TestNowPendingPanel checks the full items and the lines, expanding a line,
// the "show more" button, sanitised HTML, links, and the talk button.
func TestNowPendingPanel(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			en := lang == "en"
			p := openNowPanel(t, Options{Fixture: "now/snapshot-busy.json", Lang: lang}, "pending")
			const panel = `[data-key="now-pending"] `
			if p.Count(panel+".now-pending-item") != 3 || p.Count(panel+".now-pending-line") != 2 {
				t.Fatalf("full = %d, lines = %d, want 3 and 2", p.Count(panel+".now-pending-item"), p.Count(panel+".now-pending-line"))
			}
			if p.Count(panel+".more") != 0 {
				t.Error("a more button shows with no line left")
			}
			full := p.Text(panel + `[data-key="pending.pd-21"]`)
			if en {
				checkContains(t, "full item", full, "deploy-key", "The project sandbox needs it", "Add the credential and retry",
					"Build without private modules", "Add the credential.", "The engine", "Project B", "#59 Expire stale cache entries")
			} else {
				checkContains(t, "full item", full, "deploy-key", "引擎", "背景", "选项", "建议", "挡住")
			}
			if p.Count(panel+`[data-key="pending.pd-22"] p`) == 0 {
				t.Error("the question lost its paragraph")
			}
			if p.Count(panel+"script") != 0 || p.Count(panel+"img") != 0 {
				t.Error("the question HTML kept a script or an image")
			}
			var pwned bool
			p.eval(`"__pwned" in globalThis`, &pwned)
			if pwned {
				t.Error("hostile question HTML ran")
			}
			if p.Count(panel+`a[href^="javascript:"]`) != 0 {
				t.Error("a javascript: URL became a link")
			}
			checkContains(t, "blocked units", p.Text(panel+`[data-key="pending.pd-22"]`), "#46 Show login errors inline")

			if p.Count(panel+`[data-key="pending.pd-24"] .now-pending-detail`) != 0 {
				t.Error("a line is expanded before a click")
			}
			p.Click(panel + `[data-key="pending.pd-24"] .now-expander`)
			checkContains(t, "expanded line", p.Text(panel+`[data-key="pending.pd-24"] .now-pending-detail`), "remembered project")
			if got := nowUISets(t, p); !slices.Equal(got, []string{"now.open.pending.pd-24"}) {
				t.Errorf("ui.set keys = %q, want only the line's open state", got)
			}

			p.Click(panel + `[data-key="pending.pd-21"] .now-talk`)
			if got := nowTalks(t, p); !slices.Equal(got, []string{"pd-21 Project B"}) {
				t.Errorf("talk calls = %q, want the item's text", got)
			}
			checkNoViolations(t, p)

			var snaps []nowMoreSnap
			nowEval(p, lang, nowMoreScript, &snaps)
			want := []string{"Show 10 more", "Show 7 more"}
			if !en {
				want = []string{"再显示 10 条", "再显示 7 条"}
			}
			if len(snaps) != 3 {
				t.Fatalf("snapshots = %d, want 3", len(snaps))
			}
			for i, lines := range []int{10, 20, 27} {
				if snaps[i].Full != 3 || snaps[i].Lines != lines {
					t.Errorf("press %d: %d full and %d lines, want 3 and %d", i, snaps[i].Full, snaps[i].Lines, lines)
				}
			}
			for i, w := range want {
				if snaps[i].More == nil || *snaps[i].More != w {
					t.Errorf("press %d: more = %v, want %q", i, snaps[i].More, w)
				}
			}
			if snaps[2].More != nil {
				t.Errorf("more = %q after the last lines, want none", *snaps[2].More)
			}
		})
	}
	for _, lang := range nowLangs {
		t.Run(lang+"/empty", func(t *testing.T) {
			checkPanelAbsent(t, "snapshot-empty.json", lang, "pending", "now-pending")
		})
	}
}

// TestNowAnomaliesPanel checks the open entries, an unknown cause, the
// affected objects, the folded acknowledged section and the dispatch-stop
// anomalies' absence.
func TestNowAnomaliesPanel(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			en := lang == "en"
			t.Run("busy", func(t *testing.T) {
				p := openNowPanel(t, Options{Fixture: "now/snapshot-busy.json", Lang: lang}, "anomalies")
				const panel = `[data-key="now-anomalies"] `
				if p.Count(panel+".now-anomaly-head .now-expander") != 3 {
					t.Fatalf("open entries = %d, want 3", p.Count(panel+".now-anomaly-head .now-expander"))
				}
				if p.Count(panel+`[data-key="anomaly.platform-token"]`) != 0 {
					t.Error("a dispatch-stop anomaly is listed")
				}
				checkContains(t, "unknown cause", p.Text(panel+`[data-key="anomaly.engine-stuck:service"]`), "engine-stuck", "service")
				if en {
					checkContains(t, "labels", p.Text(panel),
						"Segment check takes too long", "seg-77", "Run without output", "Waits for check capacity", "Affected: 1")
				} else {
					checkContains(t, "labels", p.Text(panel), "合并段检查过久", "运行没有输出", "在等检查的容量", "影响 1 个对象")
				}

				stuck := panel + `[data-key="anomaly.engine-stuck:service"] `
				if p.Count(stuck+".now-affected") != 0 {
					t.Error("affected objects show before a click")
				}
				p.Click(stuck + ".now-expander")
				checkContains(t, "affected", p.Text(stuck+".now-affected"), "no valid result three times")
				p.Click(panel + `[data-key="anomaly.segment-check:seg-77"] .now-expander`)
				if got := p.Text(panel + `[data-key="anomaly.segment-check:seg-77"] .now-error`); got != "<b>check</b> timed out after 40m" {
					t.Errorf("last error = %q, want it as text", got)
				}
				if p.Count(panel+".now-error b") != 0 {
					t.Error("a last error became an element")
				}

				p.Click(stuck + ".now-talk")
				if got := nowTalks(t, p); !slices.Equal(got, []string{"engine-stuck:service"}) {
					t.Errorf("talk calls = %q, want the anomaly's key", got)
				}

				if p.Count(panel+".now-known") != 0 {
					t.Error("the acknowledged section is open by default")
				}
				p.Click(panel + ".now-acknowledged .now-expander")
				checkContains(t, "acknowledged", p.Text(panel+".now-known"), "the two units are being merged by hand")
				if got := nowUISets(t, p); !slices.Contains(got, "now.open.acknowledged") {
					t.Errorf("ui.set keys = %q, want the acknowledged section's", got)
				}
				checkNoViolations(t, p)
			})
			t.Run("snapshot", func(t *testing.T) {
				p := openNowPanel(t, Options{Fixture: "snapshot.json", Lang: lang}, "anomalies")
				const panel = `[data-key="now-anomalies"] `
				if p.Count(panel+".now-anomaly-head .now-expander") != 0 {
					t.Error("the snapshot has no open anomaly")
				}
				p.Click(panel + ".now-acknowledged .now-expander")
				if p.Count(panel+`[data-key="anomaly.stalled-run:run-88"]`) != 1 {
					t.Error("the acknowledged anomaly is not listed")
				}
				if p.Count(panel+`[data-key="anomaly.usage-limit:project-a"]`) != 0 {
					t.Error("the dispatch-stop anomaly is listed")
				}
				checkNoViolations(t, p)
			})
			t.Run("empty", func(t *testing.T) {
				checkPanelAbsent(t, "snapshot-empty.json", lang, "anomalies", "now-anomalies")
			})
		})
	}
}
