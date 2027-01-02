//go:build browser

package webtest

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"
)

const (
	nowTrainPanel  = `[data-key="now-train"]`
	nowRecentPanel = `[data-key="now-recent"]`
)

func nowBranch(project, target string) string {
	return fmt.Sprintf(`%s [data-key="train.%s.%s"]`, nowTrainPanel, project, target)
}

func nowPick(lang, en, zh string) string {
	if lang == "en" {
		return en
	}
	return zh
}

// TestNowTrainPanel checks the branch rows of the merge train summary: state,
// counts, last landing, blockers with their hold and segment count, the
// project headings and the paused mark, and the empty sentence.
func TestNowTrainPanel(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			p := openNowPanel(t, Options{Fixture: "snapshot.json", Lang: lang}, "train")
			rows := nowTrainPanel + " .now-branch"
			want := []string{"train.project-a.main", "train.project-a.release/1.0"}
			if got := nowRowKeys(p, rows); !slices.Equal(got, want) {
				t.Errorf("rows = %q, want %q", got, want)
			}
			if n := p.Count(nowTrainPanel + " .now-train-project-name"); n != 0 {
				t.Errorf("%d project headings with one project, want none", n)
			}

			main := nowBranch("project-a", "main")
			checkContains(t, "normal state", p.Text(main+" .now-branch-state"), nowPick(lang, "Healthy", "正常"))
			checkContains(t, "counts", p.Text(main+" .now-branch-counts"),
				nowPick(lang, "Segments on the train: 1", "车上的合并段：1"),
				nowPick(lang, "Queued entries: 1", "排队的项：1"))
			checkContains(t, "last landing", p.Text(main+" .now-branch-landing"), "#15")
			checkContains(t, "blocker", p.Text(main+" .now-blocker"), "#12",
				nowPick(lang, "User pause", "用户暂停"),
				nowPick(lang, "Segments waiting behind: 2", "后面在等的合并段：2"))
			if n := p.Count(main + " .now-blocker"); n != 1 {
				t.Errorf("%d blockers on main, want 1", n)
			}

			broken := nowBranch("project-a", "release/1.0")
			checkContains(t, "broken state", p.Text(broken+" .now-branch-state"), nowPick(lang, "Broken", "有故障"))
			var at string
			p.eval(fmt.Sprintf(`document.querySelector(%s).getAttribute("data-time")`, jsString(broken+" .now-branch-state time")), &at)
			if at != "2027-01-01T05:30:00Z" {
				t.Errorf("broken since mark = %q, want the time the branch broke", at)
			}
			checkContains(t, "no landing", p.Text(broken+" .now-branch-landing"), nowPick(lang, "No landing yet", "还没有落地"))
			if n := p.Count(broken + " .now-blocker"); n != 0 {
				t.Errorf("%d blockers on the broken branch, want none", n)
			}

			p = openNowPanel(t, Options{Fixture: "now/snapshot-busy.json", Lang: lang}, "train")
			want = []string{"train.project-a.main", "train.project-a.release/2.0", "train.project-b.main"}
			if got := nowRowKeys(p, rows); !slices.Equal(got, want) {
				t.Errorf("busy rows = %q, want %q", got, want)
			}
			if got := p.Count(nowTrainPanel + " .now-train-project-name"); got != 2 {
				t.Errorf("%d project headings with two projects, want 2", got)
			}
			if got := p.Count(nowTrainPanel + " .now-train-paused"); got != 1 {
				t.Errorf("%d paused marks, want 1", got)
			}
			checkContains(t, "paused project", p.Text(nowTrainPanel+" .now-train-paused"), nowPick(lang, "Paused", "暂停"))
			other := nowBranch("project-b", "main")
			checkContains(t, "paused state", p.Text(other+" .now-branch-state"), nowPick(lang, "Paused", "暂停"))
			checkContains(t, "blocker of the other project", p.Text(other+" .now-blocker"), "#56",
				nowPick(lang, "Conflict", "冲突"), nowPick(lang, "Segments waiting behind: 1", "后面在等的合并段：1"))
			checkContains(t, "blocker of the first project", p.Text(nowBranch("project-a", "main")+" .now-blocker"), "#51")

			p = openNowPanel(t, Options{Fixture: "snapshot-empty.json", Lang: lang}, "train")
			if n := p.Count(nowTrainPanel + " .now-branch"); n != 0 {
				t.Errorf("%d branch rows on an empty train, want none", n)
			}
			checkContains(t, "empty sentence", p.Text(nowTrainPanel+" .empty"),
				nowPick(lang, "Nothing on the merge train", "合并列车上没有东西"))
		})
	}
}

func nowSetVisibility(p *Page, state string) {
	p.t.Helper()
	p.eval(fmt.Sprintf(`(() => { Object.defineProperty(document, "visibilityState", { configurable: true, get: () => %s }); document.dispatchEvent(new Event("visibilitychange")); return true; })()`,
		jsString(state)), new(bool))
}

func nowSeenStores(p *Page) [][]string {
	p.t.Helper()
	var stores [][]string
	for _, c := range p.Calls() {
		if c.Name != "local.set" {
			continue
		}
		var key string
		var ids []string
		if err := json.Unmarshal(c.Args[0], &key); err != nil {
			p.t.Fatal(err)
		}
		if key != "now.recent-seen" {
			p.t.Errorf("local.set key = %q, want now.recent-seen", key)
		}
		if err := json.Unmarshal(c.Args[1], &ids); err != nil {
			p.t.Fatal(err)
		}
		stores = append(stores, ids)
	}
	return stores
}

// TestNowRecentPanelAndSeenMarks checks the twelve events, their kind and
// outcome texts, sanitised detail HTML, and the marks of events that are new
// since the page was last left.
func TestNowRecentPanelAndSeenMarks(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			p := openNowPanel(t, Options{Fixture: "now/snapshot-busy.json", Lang: lang}, "recent")
			rows := nowRecentPanel + " .now-event"
			ids := []string{"ev-412", "ev-411", "ev-410", "ev-409", "ev-408", "ev-407", "ev-406", "ev-405", "ev-404", "ev-403", "ev-402", "ev-401"}
			if got := nowRowKeys(p, rows); !slices.Equal(got, ids) {
				t.Errorf("rows = %q, want %q", got, ids)
			}

			var wantKinds, gotKinds []string
			nowEval(p, lang, `const s = await state("now/snapshot-busy.json");
return s.blocks.recent.events.map((e) => ctx.t(vocab.RECENT_KINDS[e.kind]));`, &wantKinds)
			p.eval(fmt.Sprintf(`[...document.querySelectorAll(%s)].map((e) => e.textContent)`, jsString(rows+" .now-event-kind")), &gotKinds)
			if !slices.Equal(gotKinds, wantKinds) {
				t.Errorf("kind texts = %q, want %q", gotKinds, wantKinds)
			}
			if slices.Contains(wantKinds, "") || len(wantKinds) != 12 {
				t.Errorf("expected kind texts = %q, want twelve non-empty", wantKinds)
			}

			for id, want := range map[string]string{
				"ev-408": nowPick(lang, "Completed", "已完成"),
				"ev-404": nowPick(lang, "Accepted", "已受理"),
				"ev-402": nowPick(lang, "Withdrawn", "已撤回"),
				"ev-401": nowPick(lang, "Done", "已做完"),
				"ev-406": nowPick(lang, "Cancel", "撤销"),
				"ev-411": nowPick(lang, "Run without output", "运行没有输出"),
			} {
				if got := p.Text(fmt.Sprintf(`%s [data-key="%s"] .now-event-outcome`, nowRecentPanel, id)); got != want {
					t.Errorf("outcome of %s = %q, want %q", id, got, want)
				}
			}
			checkContains(t, "control not applied", p.Text(nowRecentPanel+` [data-key="ev-406"]`), "Unit #74 had already ended.")
			checkContains(t, "project tag", p.Text(nowRecentPanel+` [data-key="ev-412"]`), "Project B")
			checkContains(t, "demand title", p.Text(nowRecentPanel+` [data-key="ev-404"]`), "Search misses renamed projects")

			hostile := nowRecentPanel + ` [data-key="ev-410"] `
			checkContains(t, "detail", p.Text(hostile+".now-html"), "Landed on main.")
			if n := p.Count(hostile + "script, " + hostile + "[onerror]"); n != 0 {
				t.Errorf("%d script or onerror nodes in the detail, want none", n)
			}
			var pwned bool
			p.eval(`"__pwned" in globalThis`, &pwned)
			if pwned {
				t.Error("hostile detail HTML ran script")
			}

			if n := p.Count(nowRecentPanel + " .now-new"); n != 0 {
				t.Errorf("%d new marks with nothing stored, want none", n)
			}
			if got := nowSeenStores(p); len(got) != 0 {
				t.Errorf("stored %q before the page was left", got)
			}

			nowSetVisibility(p, "visible")
			if got := nowSeenStores(p); len(got) != 0 {
				t.Errorf("stored %q when the page became visible", got)
			}
			nowSetVisibility(p, "hidden")
			if got := nowSeenStores(p); len(got) != 1 || !slices.Equal(got[0], ids) {
				t.Errorf("stores after the first hide = %q, want the twelve ids once", got)
			}

			p.Apply("now/update-busy.json")
			var fresh []string
			p.eval(fmt.Sprintf(`[...document.querySelectorAll(%s)].map((m) => m.closest(".now-event").getAttribute("data-key"))`, jsString(nowRecentPanel+" .now-new")), &fresh)
			if !slices.Equal(fresh, []string{"ev-413"}) {
				t.Errorf("new marks on %q, want only ev-413", fresh)
			}
			checkContains(t, "new mark", p.Text(nowRecentPanel+" .now-new"), nowPick(lang, "New", "新"))

			next := []string{"ev-413", "ev-412", "ev-411", "ev-410", "ev-409", "ev-408", "ev-407", "ev-406", "ev-405", "ev-404", "ev-403", "ev-402"}
			nowSetVisibility(p, "hidden")
			if got := nowSeenStores(p); len(got) != 2 || !slices.Equal(got[1], next) {
				t.Errorf("stores after the second hide = %q, want the new set second", got)
			}
			p.eval(`(() => { globalThis.dispatchEvent(new Event("pagehide")); return true; })()`, new(bool))
			if got := nowSeenStores(p); len(got) != 3 || !slices.Equal(got[2], next) {
				t.Errorf("stores after pagehide = %q, want the new set third", got)
			}
		})
	}
}

// TestNowRecentListenersRegisteredOnce checks that however often panels runs
// the module adds one visibilitychange and one pagehide listener.
func TestNowRecentListenersRegisteredOnce(t *testing.T) {
	p := openNowPanel(t, Options{Fixture: "now/snapshot-busy.json"}, "recent")
	var counts map[string]int
	nowEval(p, "en", `const counts = {};
for (const target of [document, globalThis]) {
  const add = target.addEventListener.bind(target);
  target.addEventListener = (type, ...rest) => { counts[type] = (counts[type] ?? 0) + 1; return add(type, ...rest); };
}
const mod = await import("/web/views/now/recent.js?once");
const s = await state("now/snapshot-busy.json");
const stub = { lang: "en", ui: { get: (k, d) => d, set() {} }, local: { get: () => undefined, set() {} } };
for (let i = 0; i < 3; i++) { mod.panels(s, stub); }
return { visibilitychange: counts.visibilitychange ?? 0, pagehide: counts.pagehide ?? 0 };`, &counts)
	want := map[string]int{"visibilitychange": 1, "pagehide": 1}
	if fmt.Sprint(counts) != fmt.Sprint(want) {
		t.Errorf("registrations = %v, want %v", counts, want)
	}
}
