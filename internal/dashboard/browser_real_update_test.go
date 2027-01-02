//go:build browser

package dashboard_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"testing"
)

// realComposer selects the input of the conversation open in the bar.
const realComposer = ".chat-composer textarea"

// composerState reads the composer's value, whether it has the focus, and
// its selection.
const composerState = `(() => {
  const e = document.querySelector(".chat-composer textarea");
  return { value: e.value, focused: document.activeElement === e, start: e.selectionStart, end: e.selectionEnd };
})()`

// scrollToMiddle scrolls the page and every scroll box of the view that can
// scroll to the middle, and returns the offsets under the box's scroll key,
// the page's under "page".
const scrollToMiddle = `(() => {
  const offsets = {};
  for (const box of document.querySelectorAll("#main [data-scroll-key]")) {
    if (box.scrollHeight > box.clientHeight) {
      box.scrollTop = Math.floor((box.scrollHeight - box.clientHeight) / 2);
      offsets[box.dataset.scrollKey] = box.scrollTop;
    }
  }
  const page = document.scrollingElement;
  page.scrollTop = Math.floor((page.scrollHeight - page.clientHeight) / 2);
  offsets.page = page.scrollTop;
  return offsets;
})()`

// scrollOffsets returns the offsets of the page and of the scroll boxes whose
// keys are in the JSON list it is formatted with, -1 for a box that is gone.
const scrollOffsets = `((keys) => Object.fromEntries(keys.map((key) => [key, key === "page"
  ? document.scrollingElement.scrollTop
  : document.querySelector('#main [data-scroll-key="' + key + '"]')?.scrollTop ?? -1])))(%s)`

// cardPill returns the condition that the status pill of the work card of
// unit id reads text.
func cardPill(id, text string) string {
	return fmt.Sprintf(`document.querySelector('.work-card[data-key="%s"] .pill')?.textContent === %q`, id, text)
}

// TestBrowserRealStreamUpdatesKeepState checks, on pushes the service itself
// produces from scripted readers, bumped sequences and the conversation feed,
// that an update does not disturb the user: the composer keeps its text,
// focus and caret through an update of the units block, a reply and a
// message; expanded rows and the focused control of the work view survive an
// update of other rows; the view's scroll offsets stay. An update is rendered
// while the panel of a block it left alone keeps its node.
func TestBrowserRealStreamUpdatesKeepState(t *testing.T) {
	t.Run("composer", func(t *testing.T) {
		p := openRealPage(t, "project=project-a&conversation=conv-7")
		p.Resize(1440, 900)
		p.Send("snapshot.json")
		p.Wait(`document.querySelector(".chat-composer textarea") !== null`)
		const typed = "half a thought"
		p.Type(realComposer, typed)
		for _, push := range []struct{ fixture, shown string }{
			{"work/update-deps.json", fmt.Sprintf(`document.querySelector('#main .now-unit[data-key="unit.%s.201"]') !== null`, p.srv.ID("project-a"))},
			{"reply.json", `document.querySelector(".chat-live-text")?.textContent === "Unit 12 is paused; it is running again now."`},
			{"message.json", `document.querySelector('.chat-entry[data-key="9"]') !== null`},
		} {
			p.srv.Push(push.fixture)
			p.Wait(push.shown)
			var got struct {
				Value   string `json:"value"`
				Focused bool   `json:"focused"`
				Start   int    `json:"start"`
				End     int    `json:"end"`
			}
			p.Eval(composerState, &got)
			if got.Value != typed || !got.Focused || got.Start != len(typed) || got.End != len(typed) {
				t.Errorf("after %s the composer holds %q with the focus %t and the selection %d to %d, want %q with the focus and the caret at %d",
					push.fixture, got.Value, got.Focused, got.Start, got.End, typed, len(typed))
			}
		}
		for _, v := range p.Violations() {
			t.Errorf("the page reported %s", v)
		}
	})

	t.Run("rows", func(t *testing.T) {
		p := openRealPage(t, "view=work&layout=dependencies")
		p.Resize(1440, 900)
		p.Send("work/snapshot-deps.json")
		p.Wait(cardPill("202", "To start"))
		// 201 and 206 stay as they are; the update changes 202 to 204 beside
		// 201 and 205 beside 206.
		for _, id := range []string{"201", "206"} {
			p.Click(`.work-card[data-key="` + id + `"] .work-expand`)
		}
		const focusKey = "unit:206:talk"
		p.Wait(`document.querySelector('[data-focus-key="` + focusKey + `"]') !== null`)
		p.Eval(`document.querySelector('[data-focus-key="`+focusKey+`"]').focus()`, nil)
		p.srv.Push("work/update-deps.json")
		p.Wait(cardPill("202", "Implementing"))
		for _, id := range []string{"201", "206"} {
			if got := p.Attr(`.work-card[data-key="`+id+`"] .work-expand`, "aria-expanded"); got != "true" {
				t.Errorf("after the update unit %s is expanded %q, want true", id, got)
			}
		}
		var focused string
		p.Eval(`document.activeElement?.getAttribute("data-focus-key") ?? ""`, &focused)
		if focused != focusKey {
			t.Errorf("after the update the focus is on %q, want %q", focused, focusKey)
		}
		for _, v := range p.Violations() {
			t.Errorf("the page reported %s", v)
		}
	})

	t.Run("scroll", func(t *testing.T) {
		p := openRealPage(t, "view=work")
		p.Resize(1440, 600)
		p.Send("now/snapshot-busy.json")
		p.Wait(`document.querySelector('.work-card[data-key="44"]') !== null`)
		var before map[string]int
		p.Eval(scrollToMiddle, &before)
		if len(before) < 2 || before["page"] == 0 {
			t.Fatalf("scrolled to the middle: %v, want the page and at least one scroll box away from the top", before)
		}
		keys, err := json.Marshal(slices.Sorted(maps.Keys(before)))
		if err != nil {
			t.Fatal(err)
		}
		p.srv.Push("now/update-busy.json")
		p.Wait(cardPill("44", "Landed"))
		var after map[string]int
		p.Eval(fmt.Sprintf(scrollOffsets, keys), &after)
		if !maps.Equal(after, before) {
			t.Errorf("the scroll offsets after the update are %v, want %v", after, before)
		}
		for _, v := range p.Violations() {
			t.Errorf("the page reported %s", v)
		}
	})

	t.Run("rendered", func(t *testing.T) {
		p := openRealPage(t, "view=work")
		p.Resize(1440, 900)
		p.Send("now/snapshot-busy.json")
		p.Wait(`document.querySelector('.work-card[data-key="44"]') !== null`)
		var found bool
		p.Eval(`(() => {
  globalThis.realPanels = { train: document.querySelector('#main [data-key="train"]'), board: document.querySelector('#main [data-key="board"]') };
  return globalThis.realPanels.train !== null && globalThis.realPanels.board !== null;
})()`, &found)
		if !found {
			t.Fatal("the work view shows no train or no board panel")
		}
		p.srv.Push("now/update-busy.json")
		p.Wait(`document.querySelector('.work-column[data-stage="done"] .work-card[data-key="44"] .pill')?.textContent === "Landed"`)
		var same struct {
			Train bool `json:"train"`
			Board bool `json:"board"`
		}
		p.Eval(`({
  train: document.querySelector('#main [data-key="train"]') === globalThis.realPanels.train,
  board: document.querySelector('#main [data-key="board"]') === globalThis.realPanels.board,
})`, &same)
		if !same.Train {
			t.Error("the train panel was built again by an update that left the train block as it was")
		}
		if same.Board {
			t.Error("the board panel kept its node through an update of the units it shows")
		}
		for _, v := range p.Violations() {
			t.Errorf("the page reported %s", v)
		}
	})
}
