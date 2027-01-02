//go:build browser

package webtest

import (
	"maps"
	"slices"
	"testing"
)

var nowLangs = []string{"en", "zh"}

// nowModelPage opens the harness only to have a page to evaluate the current
// view's modules in.
func nowModelPage(t *testing.T, lang string) *Page {
	t.Helper()
	return openHarnessView(t, Options{Fixture: "snapshot.json", Lang: lang}, "sample-view.js")
}

func checkNoViolations(t *testing.T, p *Page) {
	t.Helper()
	if v := p.Violations(); len(v) != 0 {
		t.Errorf("violations = %q, want none", v)
	}
}

type nowAttention struct {
	Categories []struct {
		Key   string `json:"key"`
		Count int    `json:"count"`
		Panel string `json:"panel"`
	} `json:"categories"`
	Total int `json:"total"`
}

var (
	nowCategoryKeys   = []string{"pending", "dispatch-stop", "anomalies", "blockers", "broken"}
	nowCategoryPanels = []string{"now-pending", "now-dispatch-stop", "now-anomalies", "now-train", "now-train"}
)

func checkAttention(t *testing.T, name string, a nowAttention, want []int) {
	t.Helper()
	var keys, panels []string
	var counts []int
	sum := 0
	for _, c := range a.Categories {
		keys, panels, counts = append(keys, c.Key), append(panels, c.Panel), append(counts, c.Count)
		sum += c.Count
	}
	if !slices.Equal(keys, nowCategoryKeys) || !slices.Equal(panels, nowCategoryPanels) {
		t.Errorf("%s: categories %q with panels %q, want %q with %q", name, keys, panels, nowCategoryKeys, nowCategoryPanels)
	}
	if !slices.Equal(counts, want) {
		t.Errorf("%s: counts %v, want %v", name, counts, want)
	}
	if a.Total != sum {
		t.Errorf("%s: total %d, want the sum %d", name, a.Total, sum)
	}
}

// TestNowModelAttention checks the banner's attention categories: their
// order, counts and total, an anomaly under a dispatch stop counted only as
// the stop's reason, and an acknowledged anomaly counted nowhere.
func TestNowModelAttention(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			p := nowModelPage(t, lang)
			var got struct {
				Snapshot, Clear, Busy, Unstopped, Unacknowledged nowAttention
			}
			nowEval(p, lang, `
const base = await state("snapshot.json");
const edited = (change) => {
  const s = structuredClone(base);
  change(s);
  return model.attention(s);
};
return {
  snapshot: model.attention(base),
  clear: model.attention(await state("now/snapshot-clear.json")),
  busy: model.attention(await state("now/snapshot-busy.json")),
  unstopped: edited((s) => { s.blocks.anomalies.anomalies[0].dispatch_stop = null; }),
  unacknowledged: edited((s) => { s.blocks.anomalies.anomalies[1].known = null; }),
};`, &got)
			checkAttention(t, "snapshot.json", got.Snapshot, []int{1, 1, 0, 1, 1})
			checkAttention(t, "now/snapshot-clear.json", got.Clear, []int{0, 0, 0, 0, 0})
			checkAttention(t, "now/snapshot-busy.json", got.Busy, []int{5, 2, 3, 2, 1})
			checkAttention(t, "snapshot.json without the dispatch stop mark", got.Unstopped, []int{1, 1, 1, 1, 1})
			checkAttention(t, "snapshot.json without the acknowledged mark", got.Unacknowledged, []int{1, 1, 1, 1, 1})
			checkNoViolations(t, p)
		})
	}
}

type nowPartition struct {
	Started  []string       `json:"started"`
	Waiting  []string       `json:"waiting"`
	Ended    []string       `json:"ended"`
	NonEnded []string       `json:"nonEnded"`
	Stages   map[string]int `json:"stages"`
	Today    []string       `json:"today"`
	Shifted  []string       `json:"shifted"`
	Last     *string        `json:"last"`
}

func checkIDs(t *testing.T, what string, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s = %q, want %q", what, got, want)
	}
}

// TestNowModelPartitionUnits checks that every unit that has not ended is
// started or waiting and never both, the order inside each list, the stage
// totals, the units landed today and the last landing.
func TestNowModelPartitionUnits(t *testing.T) {
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			p := nowModelPage(t, lang)
			var got struct {
				Busy, Snapshot, Empty nowPartition
			}
			nowEval(p, lang, `
const part = (s) => {
  const ids = (units) => units.map((u) => u.id);
  const p = model.partitionUnits(s);
  return {
    started: ids(p.started),
    waiting: ids(p.waiting),
    ended: ids(p.ended),
    nonEnded: ids(s.blocks.units.units.filter((u) => u.status !== "ended")),
    stages: model.stageTotals(s),
    today: ids(model.landedToday(s)),
    shifted: ids(model.landedToday({ ...s, today: "2026-12-31" })),
    last: model.lastLanding(s),
  };
};
return {
  busy: part(await state("now/snapshot-busy.json")),
  snapshot: part(await state("snapshot.json")),
  empty: part(await state("snapshot-empty.json")),
};`, &got)

			b := got.Busy
			checkIDs(t, "busy started", b.Started, []string{
				"49", "41", "45", "60", "46", "61", "42", "66", "40", "62", "44", "43", "48", "65", "64", "47", "63",
			})
			checkIDs(t, "busy waiting", b.Waiting, []string{"52", "51", "56", "55", "57", "58", "59", "53", "50", "54"})
			checkIDs(t, "busy ended", b.Ended, []string{"70", "71", "72", "73", "74"})
			placed := slices.Sorted(slices.Values(slices.Concat(b.Started, b.Waiting)))
			checkIDs(t, "busy started and waiting together", placed, slices.Sorted(slices.Values(b.NonEnded)))
			for _, id := range b.Ended {
				if slices.Contains(b.Started, id) || slices.Contains(b.Waiting, id) {
					t.Errorf("ended unit %s is started or waiting", id)
				}
			}
			for id, why := range map[string]string{"51": "held on the train", "54": "to start with neither wait nor hold"} {
				if !slices.Contains(b.Waiting, id) {
					t.Errorf("unit %s (%s) is not waiting", id, why)
				}
			}
			if want := map[string]int{"queued": 6, "in-progress": 8, "in-review": 5, "ready": 8}; !maps.Equal(b.Stages, want) {
				t.Errorf("busy stage totals = %v, want %v", b.Stages, want)
			}
			checkIDs(t, "busy landed today", b.Today, []string{"70", "71"})
			checkIDs(t, "busy landed on 2026-12-31", b.Shifted, []string{"72"})
			if b.Last == nil || *b.Last != "2027-01-01T09:40:00Z" {
				t.Errorf("busy last landing = %v, want 2027-01-01T09:40:00Z", b.Last)
			}

			s := got.Snapshot
			checkIDs(t, "snapshot started", s.Started, []string{"13"})
			checkIDs(t, "snapshot waiting", s.Waiting, []string{"12", "14"})
			checkIDs(t, "snapshot ended", s.Ended, []string{"15"})
			checkIDs(t, "snapshot landed today", s.Today, []string{})
			if s.Last == nil || *s.Last != "2026-12-31T09:30:00Z" {
				t.Errorf("snapshot last landing = %v, want 2026-12-31T09:30:00Z", s.Last)
			}

			e := got.Empty
			if len(e.Started)+len(e.Waiting)+len(e.Ended) != 0 || e.Last != nil {
				t.Errorf("empty partition = %+v, want no unit and no last landing", e)
			}
			if want := map[string]int{"queued": 0, "in-progress": 0, "in-review": 0, "ready": 0}; !maps.Equal(e.Stages, want) {
				t.Errorf("empty stage totals = %v, want %v", e.Stages, want)
			}
			checkNoViolations(t, p)
		})
	}
}

// TestNowModelLabels checks the texts handed to ctx.talk, the project tag
// rule, project names, wait, hold and cause texts, and that an unknown wait
// kind, cause or hold kind comes back as its own value.
func TestNowModelLabels(t *testing.T) {
	want := map[string]struct{ talk, known []string }{
		"en": {
			talk: []string{
				"#13 Add the export button", "#13 Add the export button", "pd-9 Add the export button",
				"pd-9 Item #13 Add the export button", "stalled-run:run-88",
			},
			known: []string{"Waits for #12 to be landed", "Waits for the scheduled resume", "User pause", "Run without output"},
		},
		"zh": {
			talk: []string{
				"#13 Add the export button", "#13 Add the export button", "pd-9 Add the export button",
				"pd-9 条目 #13 Add the export button", "stalled-run:run-88",
			},
			known: []string{"等 #12 落地", "在等到点恢复", "用户暂停", "运行没有输出"},
		},
	}
	for _, lang := range nowLangs {
		t.Run(lang, func(t *testing.T) {
			p := nowModelPage(t, lang)
			var got struct {
				Talk    []string `json:"talk"`
				Tags    []bool   `json:"tags"`
				Names   []string `json:"names"`
				Known   []string `json:"known"`
				Unknown []string `json:"unknown"`
			}
			nowEval(p, lang, `
const s = await state("snapshot.json");
const busy = await state("now/snapshot-busy.json");
const oneProject = structuredClone(busy);
oneProject.blocks.projects.projects.pop();
const unit = s.blocks.units.units.find((u) => u.id === "13");
const item = s.blocks.pending.items[0];
const waiting = s.blocks.units.units.find((u) => u.id === "14").waiting;
const unknownWait = { kind: "made-up", object: null, step: "", since: null, until: null, detail: "" };
return {
  talk: [
    model.talkText(ctx, "unit", unit),
    model.talkText(ctx, "unit", { ...unit, issue: null }),
    model.talkText(ctx, "pending", item),
    model.talkText(ctx, "pending", { ...item, target: { ...item.target, title: "" } }),
    model.talkText(ctx, "anomaly", s.blocks.anomalies.anomalies[1]),
  ],
  tags: [s, busy, oneProject, await state("snapshot-empty.json")].map((x) => model.projectTagsShown(x)),
  names: [model.projectName(busy, "project-b"), model.projectName(busy, "project-z")],
  known: [
    model.waitText(ctx, waiting.facts[0]),
    model.waitText(ctx, waiting.end),
    vocab.term(ctx, vocab.HOLD_KINDS, "user-pause"),
    vocab.term(ctx, vocab.ANOMALY_CAUSES, "run-silent"),
  ],
  unknown: [
    model.waitText(ctx, unknownWait),
    model.waitText(ctx, { ...unknownWait, object: waiting.end.object }),
    vocab.term(ctx, vocab.ANOMALY_CAUSES, "made-up"),
    vocab.term(ctx, vocab.HOLD_KINDS, "made-up"),
  ],
};`, &got)
			checkIDs(t, "talk texts", got.Talk, want[lang].talk)
			if !slices.Equal(got.Tags, []bool{false, true, false, false}) {
				t.Errorf("project tags shown for narrowed, all, one project, none = %v, want [false true false false]", got.Tags)
			}
			checkIDs(t, "project names", got.Names, []string{"Project B", "project-z"})
			checkIDs(t, "known texts", got.Known, want[lang].known)
			checkIDs(t, "unknown values", got.Unknown, []string{"made-up", "made-up", "made-up", "made-up"})
			checkNoViolations(t, p)
		})
	}
}
