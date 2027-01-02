//go:build browser

package webtest

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
)

// propsBranchWords lists each branch of the train block the page rendered
// last with its state, whether its project is paused, and the state word the
// shown view writes for it: the current view's state pill, or the work view's
// state text before its time. It also lists each paused project with whether
// it has a pause time, the text of its pause mark and the time marks in it. A
// null word or text is a branch or pause the shown view does not show.
const propsBranchWords = `(() => {
  const key = (value) => "[data-key=" + JSON.stringify(value) + "]";
  const projects = globalThis.__props.blocks.train?.projects ?? [];
  const branches = projects.flatMap((project) => project.branches.map((branch) => {
    const now = document.querySelector("#main .now-branch" + key("train." + project.project + "." + branch.target) + " .now-branch-state > .pill");
    const work = document.querySelector("#main .work-train-branch" + key(project.project + "/" + branch.target) + " .work-train-state");
    const word = now?.textContent ?? work?.firstChild?.textContent ?? null;
    return { branch: project.project + "/" + branch.target, state: branch.state, paused: project.paused, word: word === null ? null : word.trim() };
  }));
  const pauses = projects.filter((project) => project.paused).map((project) => {
    const mark = document.querySelector("#main .now-train-project" + key("train." + project.project) + " .now-train-paused") ??
      document.querySelector("#main .work-train-project" + key(project.project) + " .work-train-paused");
    return { project: project.project, since: project.paused_since !== null, text: mark?.textContent.trim() ?? null, times: mark?.querySelectorAll("[data-time]").length ?? 0 };
  });
  return { branches, pauses };
})()`

// propsTrainWords is what propsBranchWords reports.
type propsTrainWords struct {
	Branches []struct {
		Branch string  `json:"branch"`
		State  string  `json:"state"`
		Paused bool    `json:"paused"`
		Word   *string `json:"word"`
	} `json:"branches"`
	Pauses []struct {
		Project string  `json:"project"`
		Since   bool    `json:"since"`
		Text    *string `json:"text"`
		Times   int     `json:"times"`
	} `json:"pauses"`
}

// TestBrowserPropertyBranchStateWord checks that the current view and the
// work view's train panel write the same word for the state of each target
// branch, in both languages, and that a normal, a broken and a paused branch
// read differently. The state word is the branch's own, also for a broken
// branch of a paused project; both views mark the project's pause on the
// project, with its time when it has one.
func TestBrowserPropertyBranchStateWord(t *testing.T) {
	fixtures := []RigFixture{{Path: "work/snapshot-board.json"}, {Path: "work/snapshot-paused-broken.json"}}
	views := []RigEntry{
		{name: "now", tab: "now"},
		{name: "work board", tab: "work", press: []string{`.work-layout button[data-layout="board"]`}},
	}
	for _, lang := range propsLangs {
		t.Run(lang, func(t *testing.T) {
			r := openProps(t, lang, fixtures)
			paused := nowPick(lang, "Paused", "已暂停")
			held := map[string]bool{}
			for _, fixture := range fixtures {
				r.at = "pushing " + fixture.Path
				r.follow(fixture)
				r.push(fixture)
				words := make([]map[string]string, len(views))
				states := map[string]string{}
				for i, e := range views {
					r.at = e.name + " with " + fixture.Path
					r.enter(e)
					r.Violations()
					var found propsTrainWords
					r.s.Eval(propsBranchWords, &found)
					words[i] = map[string]string{}
					for _, b := range found.Branches {
						states[b.Branch] = b.State
						held[b.State] = true
						if b.Paused && b.State == "broken" {
							held["broken in a paused project"] = true
						}
						if b.Word == nil {
							t.Errorf("%s, %s: branch %s shows no state", lang, r.at, b.Branch)
							continue
						}
						words[i][b.Branch] = *b.Word
					}
					for _, p := range found.Pauses {
						if p.Text == nil || !strings.HasPrefix(*p.Text, paused) || p.Times != propsCount(p.Since) {
							t.Errorf("%s, %s: the pause of project %s reads %s with %d time marks, want %q and %d",
								lang, r.at, p.Project, propsText(p.Text), p.Times, paused, propsCount(p.Since))
						}
					}
				}
				for branch, state := range states {
					if now, work := words[0][branch], words[1][branch]; now != work {
						t.Errorf("%s, %s: branch %s (%s) reads %q in the current view and %q in the work view", lang, fixture.Path, branch, state, now, work)
					}
				}
				for i, e := range views {
					stateOfWord := map[string]string{}
					for branch, word := range words[i] {
						if other, seen := stateOfWord[word]; seen && other != states[branch] {
							t.Errorf("%s, %s with %s: the states %s and %s both read %q", lang, e.name, fixture.Path, other, states[branch], word)
						}
						stateOfWord[word] = states[branch]
					}
				}
			}
			for _, state := range []string{"normal", "broken", "paused", "broken in a paused project"} {
				if !held[state] {
					t.Errorf("%s: the fixtures hold no %s branch", lang, state)
				}
			}
		})
	}
}

// TestBrowserBarStaysOpenAfterDiscardFromAddress checks, on the real page,
// that a conversation bar only the address opened stays open on the
// conversation list after the conversation is discarded, and that the header
// button then closes it, opens it and closes it again.
func TestBrowserBarStaysOpenAfterDiscardFromAddress(t *testing.T) {
	const button = "body > header > button"
	api := newChatAPI(t)
	api.status["discard1"] = http.StatusOK
	s := openBarOn(t, "conversation=conv-7", "snapshot.json", ".chat-menu summary", api)
	s.Click(".chat-menu summary")
	s.Click(".chat-discard-open")
	s.Click(".chat-discard-confirm")
	s.Wait(`!new URLSearchParams(location.search).has("conversation")`)
	var hidden bool
	if s.Eval(`document.querySelector("body > aside").hidden`, &hidden); hidden {
		t.Fatal("the discard closed the bar the address had opened, want the conversation list")
	}
	if n := s.Count(bar + ".chat-list .chat-list-item"); n == 0 {
		t.Error("the bar lists no conversation after the discard")
	}
	for _, step := range []struct {
		what   string
		hidden bool
	}{
		{"closing the bar the address opened", true},
		{"opening the bar with the header button", false},
		{"closing the bar the header button opened", true},
	} {
		s.Click(button)
		s.Wait(fmt.Sprintf(`document.querySelector("body > aside").hidden === %t`, step.hidden))
		if got, want := s.Attr(button, "aria-expanded"), strconv.FormatBool(!step.hidden); got != want {
			t.Errorf("%s: the header button has aria-expanded %q, want %q", step.what, got, want)
		}
	}
}
