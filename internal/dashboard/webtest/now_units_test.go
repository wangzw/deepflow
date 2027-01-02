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
	nowStartedRows = `[data-key="now-started"] .now-unit`
	nowWaitingRows = `[data-key="now-waiting"] .now-unit`
)

func nowRowKeys(p *Page, rows string) []string {
	p.t.Helper()
	var keys []string
	p.eval(fmt.Sprintf(`[...document.querySelectorAll(%s)].map((e) => e.getAttribute("data-key"))`, jsString(rows)), &keys)
	return keys
}

func nowRow(panel, id string) string {
	return fmt.Sprintf(`[data-key="now-%s"] [data-key="unit.project-a.%s"]`, panel, id)
}

func checkRows(t *testing.T, name string, p *Page, rows string, want int) []string {
	t.Helper()
	keys := nowRowKeys(p, rows)
	if len(keys) != want {
		t.Errorf("%s: %d rows, want %d", name, len(keys), want)
	}
	return keys
}

func checkContains(t *testing.T, name, got string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(got, w) {
			t.Errorf("%s = %q, want it to contain %q", name, got, w)
		}
	}
}

// TestNowUnitPartitionShown checks that every unit that has not ended is in
// exactly one of the started and waiting panels, the order of each, and the
// "show more" buttons.
func TestNowUnitPartitionShown(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			t.Run("snapshot", func(t *testing.T) {
				p := openNowPanel(t, Options{Fixture: "snapshot.json", Lang: lang}, "units")
				if got := nowRowKeys(p, nowStartedRows); !slices.Equal(got, []string{"unit.project-a.13"}) {
					t.Errorf("started rows = %q, want only unit 13", got)
				}
				waiting := nowRowKeys(p, nowWaitingRows)
				slices.Sort(waiting)
				if want := []string{"unit.project-a.12", "unit.project-a.14"}; !slices.Equal(waiting, want) {
					t.Errorf("waiting rows = %q, want %q", waiting, want)
				}
				if p.Count(nowRow("started", "13")+" .now-running") != 1 {
					t.Error("unit 13 has no running mark")
				}
				if p.Count(nowRow("waiting", "14")+" .now-running") != 0 {
					t.Error("unit 14 has a running mark")
				}
				if p.Count(`[data-key="unit.project-a.15"]`) != 0 {
					t.Error("the ended unit 15 is shown")
				}
				if lang == "en" {
					checkContains(t, "unit 14's wait",
						p.Text(nowRow("waiting", "14")+" .now-wait-text"),
						"Waits for #12 to be landed",
						"#12 Write the export endpoint in turn: Waits for the scheduled resume")
					checkContains(t, "unit 14's place in the queue",
						p.Text(nowRow("waiting", "14")+" .now-wait-behind"), "Behind #12 Write the export endpoint")
				} else {
					checkContains(t, "unit 14's wait",
						p.Text(nowRow("waiting", "14")+" .now-wait-text"), "等 #12 落地", "在等到点恢复")
				}
				checkNoViolations(t, p)
			})
			t.Run("busy", func(t *testing.T) {
				p := openNowPanel(t, Options{Fixture: "now/snapshot-busy.json", Lang: lang}, "units")
				started := checkRows(t, "started", p, nowStartedRows, 15)
				if len(started) >= 3 {
					head := slices.Clone(started[:3])
					slices.Sort(head)
					if want := []string{"unit.project-a.41", "unit.project-a.45", "unit.project-a.49"}; !slices.Equal(head, want) {
						t.Errorf("first started rows = %q, want the rework and boarding problem rows %q", head, want)
					}
				}
				if lang == "en" {
					checkContains(t, "started more button", p.Text(`[data-key="now-started"] .more`), "Show 2 more")
				}
				p.Click(`[data-key="now-started"] .more`)
				checkRows(t, "started after more", p, nowStartedRows, 17)
				if p.Count(`[data-key="now-started"] .more`) != 0 {
					t.Error("the started panel still has a more button")
				}

				waiting := checkRows(t, "waiting", p, nowWaitingRows, 8)
				if len(waiting) > 0 && waiting[0] != "unit.project-a.52" {
					t.Errorf("first waiting row = %q, want the iteration limit unit 52", waiting[0])
				}
				p.Click(`[data-key="now-waiting"] .more`)
				all := checkRows(t, "waiting after more", p, nowWaitingRows, 10)
				if p.Count(`[data-key="now-waiting"] .more`) != 0 {
					t.Error("the waiting panel still has a more button")
				}

				seen := map[string]bool{}
				for _, k := range append(nowRowKeys(p, nowStartedRows), all...) {
					if seen[k] {
						t.Errorf("row %q is in both panels or twice", k)
					}
					seen[k] = true
				}
				if len(seen) != 27 {
					t.Errorf("%d units shown, want the 27 that have not ended", len(seen))
				}
				checkNoViolations(t, p)
			})
		})
	}
}

// TestNowUnitRowsAndDetail checks the texts and tags of the row kinds, the
// detail of an expanded row, hostile text, the talk button, and that an update
// keeps expanded rows open and drops the row of a unit that ended.
func TestNowUnitRowsAndDetail(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			p := openNowPanel(t, Options{Fixture: "now/snapshot-busy.json", Lang: lang}, "units")
			en := lang == "en"
			p.Click(`[data-key="now-started"] .more`)
			p.Click(`[data-key="now-waiting"] .more`)

			chain := nowRow("waiting", "50")
			if en {
				checkContains(t, "chain row", p.Text(chain+" .now-wait-text"),
					"Waits for #53 to be landed", "#53 Split the export into pages in turn: Waits for the pending item Choose the page size")
			} else {
				checkContains(t, "chain row", p.Text(chain+" .now-wait-text"), "等 #53 落地", "在等待定事项 Choose the page size")
			}
			if p.Count(chain+" .now-wait-behind") != 1 || p.Count(chain+" .now-wait-since time[data-time]") != 1 {
				t.Error("the chain row lacks who it is behind or how long")
			}

			held := nowRow("waiting", "51")
			if p.Count(held+" .now-wait-text") != 0 {
				t.Error("the held row without a wait fact has a wait text")
			}
			if want := map[string]string{"en": "User pause", "zh": "用户暂停"}[lang]; p.Text(held+" .now-wait-holds .tag") != want {
				t.Errorf("hold tag = %q, want %q", p.Text(held+" .now-wait-holds .tag"), want)
			}
			if p.Count(held+" .now-wait-holds .now-html") != 1 {
				t.Error("the held row does not show the hold's reason")
			} else {
				checkContains(t, "held row", p.Text(held+" .now-wait-holds .now-html"), "Paused until the signing key is rotated.")
			}
			if got := nowAttr(p, held+" .now-wait-holds time", "data-time"); got != "2027-01-01T08:20:00Z" {
				t.Errorf("held row's time mark = %q, want the hold's since", got)
			}

			limit := nowRow("waiting", "52")
			if p.Count(`.row-attention[data-key="unit.project-a.52"]`) != 1 {
				t.Error("the iteration limit row is not marked for attention")
			}
			if want := map[string]string{"en": "Iteration limit", "zh": "迭代到上限"}[lang]; !strings.Contains(p.Text(limit+" .now-wait-holds .pill-warn"), want) {
				t.Errorf("iteration limit mark = %q, want %q", p.Text(limit+" .now-wait-holds .pill-warn"), want)
			}

			queued := nowRow("waiting", "54")
			if p.Count(queued+" .now-wait") != 0 {
				t.Error("the queued row with neither wait nor hold shows more than its status")
			}
			if want := map[string]string{"en": "To start", "zh": "待开工"}[lang]; p.Text(queued+" .pill") != want {
				t.Errorf("queued status = %q, want %q", p.Text(queued+" .pill"), want)
			}

			hostile := nowRow("started", "45")
			const title = "Keep the <session> & cookies on refresh"
			if got := p.Text(hostile + " .now-expander"); got != title {
				t.Errorf("hostile title button = %q, want the title alone as text", got)
			}
			if got := nowAttr(p, hostile+" .now-unit-title", "title"); got != title {
				t.Errorf("title attribute = %q, want the whole title", got)
			}
			if p.Count(hostile+" .now-expander + a[href] + .pill") != 1 {
				t.Error("the title button is not followed by the issue link and the status pill")
			} else if got := p.Text(hostile + " .now-expander + a"); got != "#45" {
				t.Errorf("issue link = %q, want #45", got)
			}
			if p.Count(`[data-key="now-started"] session`) != 0 {
				t.Error("a title became an element")
			}
			if p.Count(nowRow("started", "41")+" .pill-warn") != 1 {
				t.Error("the rework row has no warning pill")
			}

			if p.Count(limit+" .now-unit-detail") != 0 {
				t.Error("a row is expanded before a click")
			}
			p.Click(limit + " .now-expander")
			if p.Count(limit+` .now-expander[aria-expanded="true"]`) != 1 {
				t.Error("the expander does not say it is expanded")
			}
			detail := p.Text(limit + " .now-unit-detail")
			checkContains(t, "detail", detail, "Export the audit log", "REQ-5", "#52")
			if en {
				checkContains(t, "detail", detail,
					"Normal", "2 of 5 done", "Dependency", "Not met", "Wait", "Met",
					"#40 Add the export endpoint", "Holds back boarding", "Iteration limit",
					"The review returned it five times on the same finding.", "Placed by the engine",
					"May the export drop gzip and use zstd?", "Asked by", "Engineer",
					"#53 Split the export into pages", "794K")
				var title string
				p.eval(fmt.Sprintf(`document.querySelector(%s).title`, jsString(limit+" .now-unit-detail dd span[title]")), &title)
				checkContains(t, "tokens title", title, "Input 88K", "cache write 45K")
			} else {
				checkContains(t, "detail", detail, "完成 2 个，共 5 个", "不满足就不能上车", "未满足", "已满足",
					"引擎搁置的", "提出者", "挡着的单元")
			}
			if got := p.Count(limit + " .now-unit-detail .now-html code"); got != 1 {
				t.Errorf("server HTML in the detail: %d code elements, want the one of the question", got)
			}

			p.Click(hostile + " .now-expander")
			p.Click(nowRow("started", "44") + " .now-expander")

			p.Click(hostile + " .now-talk")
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
			if want := []string{"#45 Keep the <session> & cookies on refresh"}; !slices.Equal(talked, want) {
				t.Errorf("talk calls = %q, want %q", talked, want)
			}

			p.Apply("now/update-busy.json")
			if p.Count(nowRow("started", "44")) != 0 {
				t.Error("the row of the unit that ended is still shown")
			}
			if p.Count(limit+` .now-expander[aria-expanded="true"]`) != 1 || p.Count(limit+" .now-unit-detail") != 1 {
				t.Error("the expanded waiting row did not stay expanded")
			}
			if p.Count(hostile+` .now-expander[aria-expanded="true"]`) != 1 || p.Count(hostile+" .now-unit-detail") != 1 {
				t.Error("the expanded started row did not stay expanded")
			}
			checkRows(t, "started after the update", p, nowStartedRows, 17)
			if p.Count(nowRow("started", "54")) != 1 || p.Count(nowRow("waiting", "54")) != 0 {
				t.Error("the unit that started is not in the started panel only")
			}
			checkRows(t, "waiting after the update", p, nowWaitingRows, 9)
			checkNoViolations(t, p)
		})
	}
}
