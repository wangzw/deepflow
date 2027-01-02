//go:build browser

package webtest

import (
	"strconv"
	"strings"
	"testing"
)

// propsNullScan reads the blocks the page rendered last and reports, for the
// work view's shown cards and train panel, the places a null member reaches
// and the waits: each wait with its text and whether it has an object, each
// question whose session has no item with its "asked by" text, each train
// item with a null waiting or behind with the wait and behind lines it shows,
// and each project paused without a pause time with the text and time marks
// of its pause mark. It also lists the page text around each null,
// undefined, NaN or [object Object] that is not part of an identifier.
const propsNullScan = `(() => {
  const blocks = globalThis.__props.blocks ?? {};
  const key = (value) => "[data-key=" + JSON.stringify(value) + "]";
  const lead = (node) => node?.firstChild?.textContent ?? null;
  const out = { waits: [], askers: [], items: [], paused: [], stray: [] };
  const wait = (where, w, node) => {
    if (w !== null) {
      out.waits.push({ where, kind: w.kind, object: w.object !== null, text: lead(node) });
    }
  };
  for (const unit of blocks.units?.units ?? []) {
    const card = document.querySelector("#main .work-card" + key(unit.id));
    if (card?.querySelector(".work-detail") == null) {
      continue;
    }
    const where = "unit " + unit.id;
    if (unit.waiting !== null) {
      const facts = card.querySelectorAll(".work-waits > li > .work-wait");
      unit.waiting.facts.forEach((fact, i) => wait(where, fact, facts[i]));
      wait(where + " end", unit.waiting.end, card.querySelector(".work-wait-end"));
    }
    const questions = card.querySelectorAll(".work-questions > li");
    unit.questions.forEach((question, i) => {
      if (question.by !== null && question.by.item === null) {
        out.askers.push({ where: where + " question " + i, kind: question.by.kind, text: lead(questions[i]?.querySelector(".work-meta")) });
      }
    });
  }
  for (const project of blocks.train?.projects ?? []) {
    const block = document.querySelector("#main .work-train-project" + key(project.project));
    if (block !== null && project.paused && project.paused_since === null) {
      const mark = block.querySelector(".work-train-paused");
      out.paused.push({ where: "project " + project.project, text: mark?.textContent.trim() ?? null, times: mark?.querySelectorAll(".work-time").length ?? 0 });
    }
    for (const branch of project.branches) {
      const section = document.querySelector("#main .work-train-branch" + key(project.project + "/" + branch.target));
      if (section === null) {
        continue;
      }
      const where = "branch " + project.project + "/" + branch.target;
      for (const [list, items] of [["segments", branch.segments], ["queue", branch.queue]]) {
        for (const it of items) {
          const node = section.querySelector(".work-train-" + list + " .work-train-item" + key(it.unit.id));
          const at = where + " " + list + " unit " + it.unit.id;
          wait(at, it.waiting, node?.querySelector(".work-wait"));
          if (it.waiting === null || it.behind === null) {
            out.items.push({ where: at, shown: node !== null, waiting: it.waiting !== null, behind: it.behind !== null,
              waits: node?.querySelectorAll(".work-wait").length ?? 0, behinds: node?.querySelectorAll(".work-behind").length ?? 0 });
          }
        }
      }
    }
  }
  const text = document.body.innerText;
  for (const m of text.matchAll(/(?<![\w-])(?:null|undefined|NaN)(?![\w-])|\[object Object\]/g)) {
    out.stray.push(JSON.stringify(text.slice(Math.max(0, m.index - 30), m.index + m[0].length + 30)));
  }
  return out;
})()`

// propsNullFound is what propsNullScan reports; a nil text is an element the
// page does not show.
type propsNullFound struct {
	Waits []struct {
		Where  string  `json:"where"`
		Kind   string  `json:"kind"`
		Object bool    `json:"object"`
		Text   *string `json:"text"`
	} `json:"waits"`
	Askers []struct {
		Where string  `json:"where"`
		Kind  string  `json:"kind"`
		Text  *string `json:"text"`
	} `json:"askers"`
	Items []struct {
		Where   string `json:"where"`
		Shown   bool   `json:"shown"`
		Waiting bool   `json:"waiting"`
		Behind  bool   `json:"behind"`
		Waits   int    `json:"waits"`
		Behinds int    `json:"behinds"`
	} `json:"items"`
	Paused []struct {
		Where string  `json:"where"`
		Text  *string `json:"text"`
		Times int     `json:"times"`
	} `json:"paused"`
	Stray []string `json:"stray"`
}

// propsWaitKinds holds, for each wait kind whose text names an object, the
// English and Chinese text the work view shows when the object is null: the
// kind alone. The text with the object begins with the same word, except for
// item, whose text is the object alone.
var propsWaitKinds = map[string][2]string{
	"action":      {"Action", "动作"},
	"run":         {"Run", "运行"},
	"session":     {"Session", "会话"},
	"item":        {"Item", "条目"},
	"pending":     {"Pending item", "待定事项"},
	"hold":        {"Hold", "搁置"},
	"train-entry": {"Boarding entry", "上车项"},
	"segment":     {"Segment", "合并段"},
}

// propsSessionWord is the work view's English and Chinese word for a session
// kind.
func propsSessionWord(lang, kind string) string {
	switch kind {
	case "assistant":
		return nowPick(lang, "assistant", "助理")
	case "other":
		return nowPick(lang, "session", "会话")
	}
	return kind
}

// TestBrowserPropertyNullsRender checks that every view state of the matrix
// renders every snapshot fixture of its stream, the null fixtures among them,
// fully expanded, in both languages, with no console error, exception or
// policy violation, with every panel its view returned, and with no null,
// undefined, NaN or [object Object] in the page text. In the work view it
// also checks what a null shows: a wait without an object shows no object,
// only its kind, and a wait with one begins with the same word for its kind;
// a question from a session without an item names the session kind alone; a
// train item without a wait or a unit ahead shows no such line; a project
// paused without a time shows as paused with no time. Each of these must be
// met at least once in each language.
func TestBrowserPropertyNullsRender(t *testing.T) {
	fixtures := propsFixtures(t)
	for _, lang := range propsLangs {
		t.Run(lang, func(t *testing.T) {
			r := openProps(t, lang)
			unnamed := nowPick(lang, "Unnamed object", "未命名的对象")
			paused := nowPick(lang, "Paused", "已暂停")
			met := map[string]int{}
			r.walk(fixtures, func(propsEntry, propsFixture) {
				r.violations()
				r.checkPanels()
				var found propsNullFound
				r.s.Eval(propsNullScan, &found)
				for _, s := range found.Stray {
					t.Errorf("%s, %s: the page text holds %s", lang, r.at, s)
				}
				for _, w := range found.Waits {
					want, named := propsWaitKinds[w.Kind]
					if w.Object {
						if named && w.Kind != "item" && w.Text != nil {
							if word := nowPick(lang, want[0], want[1]); !strings.HasPrefix(*w.Text, word) {
								t.Errorf("%s, %s: %s: the wait of kind %s with an object reads %q, want it to begin with the kind %q", lang, r.at, w.Where, w.Kind, *w.Text, word)
							}
							met["a wait of a kind that names an object, with its object"]++
						}
						continue
					}
					switch {
					case w.Text == nil:
						t.Errorf("%s, %s: %s: the wait of kind %s without an object is not shown", lang, r.at, w.Where, w.Kind)
					case strings.Contains(*w.Text, unnamed):
						t.Errorf("%s, %s: %s: the wait of kind %s without an object reads %q, want no object", lang, r.at, w.Where, w.Kind, *w.Text)
					case named && !strings.HasPrefix(*w.Text, nowPick(lang, want[0], want[1])):
						t.Errorf("%s, %s: %s: the wait of kind %s without an object reads %q, want the kind %q", lang, r.at, w.Where, w.Kind, *w.Text, nowPick(lang, want[0], want[1]))
					}
					if named {
						met["a wait of a kind that names an object, without its object"]++
					}
				}
				for _, a := range found.Askers {
					want := nowPick(lang, "Asked by "+propsSessionWord(lang, a.Kind), propsSessionWord(lang, a.Kind)+" 提出")
					if a.Text == nil || *a.Text != want {
						t.Errorf("%s, %s: %s: the question from a session without an item reads %s, want %q", lang, r.at, a.Where, propsText(a.Text), want)
					}
					met["a question from a session without an item"]++
				}
				for _, it := range found.Items {
					if !it.Shown {
						t.Errorf("%s, %s: %s: the train item is not shown", lang, r.at, it.Where)
						continue
					}
					if it.Waits != propsCount(it.Waiting) || it.Behinds != propsCount(it.Behind) {
						t.Errorf("%s, %s: %s: the train item shows %d wait and %d behind lines, want %d and %d",
							lang, r.at, it.Where, it.Waits, it.Behinds, propsCount(it.Waiting), propsCount(it.Behind))
					}
					if !it.Waiting {
						met["a train item without a wait"]++
					}
					if !it.Behind {
						met["a train item without a unit ahead"]++
					}
				}
				for _, p := range found.Paused {
					if p.Text == nil || *p.Text != paused || p.Times != 0 {
						t.Errorf("%s, %s: %s: the pause of a project paused without a time reads %s with %d time marks, want %q and none",
							lang, r.at, p.Where, propsText(p.Text), p.Times, paused)
					}
					met["a project paused without a time"]++
				}
			})
			for _, what := range []string{
				"a wait of a kind that names an object, without its object",
				"a wait of a kind that names an object, with its object",
				"a question from a session without an item",
				"a train item without a wait",
				"a train item without a unit ahead",
				"a project paused without a time",
			} {
				if met[what] == 0 {
					t.Errorf("%s: no fixture shows %s in the work view", lang, what)
				}
			}
		})
	}
}

func propsCount(present bool) int {
	if present {
		return 1
	}
	return 0
}

func propsText(text *string) string {
	if text == nil {
		return "nothing"
	}
	return strconv.Quote(*text)
}
