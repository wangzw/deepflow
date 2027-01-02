//go:build browser

package webtest

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"net/url"
	"path"
	"slices"
	"strings"
	"testing"
)

// propsLangs are the languages of the property checks, one skeleton each.
var propsLangs = []string{"en", "zh"}

// propsFixture is a snapshot event fixture and the stream it belongs to.
type propsFixture struct {
	path         string // under testdata/events
	project      string // "" for all projects
	conversation string // "" when the stream names no conversation
}

// propsEntry is one view state of the matrix: the tab it clicks, the controls
// with aria-pressed it presses after the tab, and whether the conversation bar
// is open on the fixture's conversation.
type propsEntry struct {
	name  string
	tab   string
	press []string
	bar   bool
}

// fits reports whether f is a snapshot of the stream e's page asks for: the
// bar's stream names a conversation, a main view's does not.
func (e propsEntry) fits(f propsFixture) bool { return e.bar == (f.conversation != "") }

func usageChoice(days int, metric string) []string {
	return []string{fmt.Sprintf(`[data-focus-key="usage.days.%d"]`, days), `[data-focus-key="usage.metric.` + metric + `"]`}
}

// propsMatrix is every view state the property checks visit. The usage days
// alternate the measure, so each measure reaches the categories table and the
// chart.
var propsMatrix = []propsEntry{
	{name: "now", tab: "now"},
	{name: "work board", tab: "work", press: []string{`.work-layout button[data-layout="board"]`}},
	{name: "work dependencies", tab: "work", press: []string{`.work-layout button[data-layout="dependencies"]`}},
	{name: "usage 1 day tokens", tab: "usage", press: usageChoice(1, "tokens")},
	{name: "usage 7 days cost", tab: "usage", press: usageChoice(7, "cost")},
	{name: "usage 30 days tokens", tab: "usage", press: usageChoice(30, "tokens")},
	{name: "conversation bar", tab: "now", bar: true},
}

// propsFixtures returns every snapshot event fixture under testdata/events in
// path order. It fails the test unless every entry of the matrix has one and
// the main views get both a project's stream and all projects'.
func propsFixtures(t *testing.T) []propsFixture {
	t.Helper()
	testdata := sourceRoots().testdata
	var found []propsFixture
	err := fs.WalkDir(testdata, "events", func(name string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || path.Ext(name) != ".json" {
			return err
		}
		raw, err := fs.ReadFile(testdata, name)
		if err != nil {
			return err
		}
		var ev struct {
			Event string          `json:"event"`
			Data  json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal(raw, &ev); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if ev.Event != "snapshot" {
			return nil
		}
		var data struct {
			Project      *string `json:"project"`
			Conversation *struct {
				ID string `json:"id"`
			} `json:"conversation"`
		}
		if err := json.Unmarshal(ev.Data, &data); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		f := propsFixture{path: strings.TrimPrefix(name, "events/")}
		if data.Project != nil {
			f.project = *data.Project
		}
		if data.Conversation != nil {
			f.conversation = data.Conversation.ID
		}
		found = append(found, f)
		return nil
	})
	if err != nil {
		t.Fatalf("reading the event fixtures: %v", err)
	}
	for _, e := range propsMatrix {
		if !slices.ContainsFunc(found, e.fits) {
			t.Fatalf("no snapshot fixture fits %s", e.name)
		}
	}
	mainStream := func(project bool) func(propsFixture) bool {
		return func(f propsFixture) bool { return f.conversation == "" && (f.project != "") == project }
	}
	if !slices.ContainsFunc(found, mainStream(true)) || !slices.ContainsFunc(found, mainStream(false)) {
		t.Fatalf("the snapshot fixtures without a conversation %v lack a project's stream or all projects'", found)
	}
	return found
}

// propsWatch wraps panels and badge of every view descriptor so that the page
// records, in __props, the blocks of the state each update renders and the
// number of panels each slot's view returned.
const propsWatch = `(async () => {
  const { VIEW_PATHS } = await import(new URL("/lib/contract.js", location.href).href);
  const watch = { blocks: null, sent: null, panels: {} };
  for (const file of Object.values(VIEW_PATHS)) {
    const view = (await import(new URL("/" + file, location.href).href)).default;
    const { panels, badge } = view;
    view.panels = function (state, ctx) {
      watch.blocks = state.blocks;
      const list = panels.call(this, state, ctx);
      watch.panels[view.slot] = Array.isArray(list) ? list.length : null;
      return list;
    };
    view.badge = function (state, ctx) {
      watch.blocks = state.blocks;
      return badge.call(this, state, ctx);
    };
  }
  globalThis.__props = watch;
})()`

// propsExpand presses every collapsed control and every "more" button of the
// main slot and every collapsed control of the shown side slot, one at a time,
// each after the update of the one before, and returns how many it pressed.
// The side slot's "more" buttons are actions such as Send and Discard.
const propsExpand = `(async () => {
  const selector = '#main button[aria-expanded="false"], #main button.more, #side:not([hidden]) button[aria-expanded="false"]';
  let pressed = 0;
  for (const control of document.querySelectorAll(selector)) {
    if (control.isConnected && control.matches(selector)) {
      control.click();
      pressed += 1;
      await ` + nextTask + `;
    }
  }
  return pressed;
})()`

// propsStyled waits until every style sheet of the document has loaded and
// returns the main slot's container-type.
const propsStyled = `Promise.all([...document.querySelectorAll('link[rel="stylesheet"]')].map((link) =>
  link.sheet !== null ? null : new Promise((resolve, reject) => {
    link.addEventListener("load", resolve, { once: true });
    link.addEventListener("error", () => reject(new Error("style sheet " + link.href + " failed to load")), { once: true });
  }))).then(() => getComputedStyle(document.getElementById("main")).containerType)`

// propsRig is the real page in one language, driven through the matrix. Its
// methods fail the test on any error; at says what the page is showing, for
// failures.
type propsRig struct {
	t    *testing.T
	lang string
	s    *Skeleton
	at   string
	seen int
}

// openProps opens the skeleton with the real views in lang at 1440 by 900
// and waits for its style sheets. Console errors, exceptions and policy
// violations fail the test through violations, at the latest at cleanup.
func openProps(t *testing.T, lang string) *propsRig {
	t.Helper()
	r := &propsRig{t: t, lang: lang, at: "opening the page"}
	r.s = OpenSkeleton(t, SkeletonOptions{Lang: lang, AllowViolations: true})
	t.Cleanup(r.violations)
	r.s.Resize(1440, 900)
	r.s.Eval(propsWatch, nil)
	r.waitStyled()
	r.violations()
	return r
}

// waitStyled waits until every style sheet has loaded and fails the test
// unless the main slot is an inline-size container.
func (r *propsRig) waitStyled() {
	r.t.Helper()
	var container string
	r.s.Eval(propsStyled, &container)
	if container != "inline-size" {
		r.t.Fatalf("%s, %s: the main slot's container-type is %q, want inline-size", r.lang, r.at, container)
	}
}

// violations fails the test for each console error, exception and policy
// violation the page reported since the last call.
func (r *propsRig) violations() {
	r.t.Helper()
	v := r.s.Violations()
	for _, text := range v[r.seen:] {
		r.t.Errorf("%s, %s: the page reported %s", r.lang, r.at, text)
	}
	r.seen = len(v)
}

// walk visits every entry of the matrix with each of fixtures that fits it,
// in order, and calls check after each visit.
func (r *propsRig) walk(fixtures []propsFixture, check func(e propsEntry, f propsFixture)) {
	r.t.Helper()
	for _, e := range propsMatrix {
		for _, f := range fixtures {
			if e.fits(f) {
				r.visit(e, f)
				check(e, f)
			}
		}
	}
}

// visit puts the page on f's stream, pushes f, selects e's view state and
// expands everything.
func (r *propsRig) visit(e propsEntry, f propsFixture) {
	r.t.Helper()
	r.at = e.name + " with " + f.path
	r.follow(f)
	r.push(f)
	r.enter(e)
	if !e.bar {
		r.closeBar()
	}
	r.expandAll()
}

// follow sets the project and conversation of the page's address to those of
// f's stream, as a move through the history does, and waits until the page
// has connected for them.
func (r *propsRig) follow(f propsFixture) {
	r.t.Helper()
	q := r.s.Location().Query()
	if q.Get("project") == f.project && q.Get("conversation") == f.conversation {
		return
	}
	for key, value := range map[string]string{"project": f.project, "conversation": f.conversation} {
		if value == "" {
			q.Del(key)
		} else {
			q.Set(key, value)
		}
	}
	r.s.Eval(fmt.Sprintf(`void (history.pushState(null, "", %s), dispatchEvent(new PopStateEvent("popstate")))`, jsString("?"+q.Encode())), nil)
	r.awaitStream()
}

// push sends the snapshot fixture f and waits until the page has rendered it.
func (r *propsRig) push(f propsFixture) {
	r.t.Helper()
	r.s.Eval(`void (__props.sent = __props.blocks)`, nil)
	r.s.Stream.Send(f.path)
	r.settle()
}

// settle waits until the page has rendered the snapshot push sent, and for
// the page's new connection when the snapshot changed its address.
func (r *propsRig) settle() {
	r.t.Helper()
	// Each snapshot's blocks are a new object, and every update hands them
	// to each view's badge before it commits in the same task.
	r.s.Wait(`__props.blocks !== __props.sent`)
	r.awaitStream()
}

func sameStream(a, b url.Values) bool {
	return a.Get("project") == b.Get("project") && a.Get("conversation") == b.Get("conversation")
}

// awaitStream waits until the server has seen the page connect for the
// project and conversation of its address, so that the next push reaches the
// connection the page reads.
func (r *propsRig) awaitStream() {
	r.t.Helper()
	q := r.s.Location().Query()
	attempts := r.s.Stream.Attempts()
	if n := len(attempts); n > 0 && sameStream(attempts[n-1], q) {
		return
	}
	attempts = r.s.Stream.WaitAttempts(len(attempts) + 1)
	if last := attempts[len(attempts)-1]; !sameStream(last, q) {
		r.t.Fatalf("%s, %s: the page connected with %v, want the project and conversation of its address %v", r.lang, r.at, last, q)
	}
}

// enter clicks e's tab and presses e's controls, each unless it is already
// chosen, and waits for each to show chosen.
func (r *propsRig) enter(e propsEntry) {
	r.t.Helper()
	tab := fmt.Sprintf(`body > header [role=navigation] a[data-focus-key="view:%s"]`, e.tab)
	r.choose(tab, "aria-current", "page")
	for _, control := range e.press {
		r.choose(control, "aria-pressed", "true")
	}
}

// choose clicks the element matching selector unless its attribute attr is
// already chosen, and waits until it is. The element is scrolled to the
// middle of the window first: the click lands where the element shows, and
// the sticky header covers an element the page has scrolled under it.
func (r *propsRig) choose(selector, attr, chosen string) {
	r.t.Helper()
	if r.s.Count(selector) == 0 {
		r.t.Fatalf("%s, %s: no element matches %s", r.lang, r.at, selector)
	}
	if r.s.Attr(selector, attr) != chosen {
		r.s.Eval(fmt.Sprintf(`void document.querySelector(%s).scrollIntoView({ block: "center" })`, jsString(selector)), nil)
		r.s.Click(selector)
		r.s.Wait(fmt.Sprintf(`document.querySelector(%s)?.getAttribute(%s) === %s`, jsString(selector), jsString(attr), jsString(chosen)))
	}
}

// closeBar closes the conversation bar with the header's button when it is
// open.
func (r *propsRig) closeBar() {
	r.t.Helper()
	var open bool
	if r.s.Eval(`!document.getElementById("side").hidden`, &open); !open {
		return
	}
	r.s.Click("body > header > button")
	r.s.Wait(`document.getElementById("side").hidden`)
	r.awaitStream()
}

// expandAll presses collapsed controls and "more" buttons until none is left,
// at most 20 rounds; a press rebuilds its panel, so each round looks again.
// It stops early once the page reports a violation, since a failed update
// leaves the pressed controls as they were.
func (r *propsRig) expandAll() {
	r.t.Helper()
	for range 21 {
		var pressed int
		if r.s.Eval(propsExpand, &pressed); pressed == 0 || len(r.s.Violations()) > r.seen {
			return
		}
	}
	r.t.Fatalf("%s, %s: collapsed controls or more buttons are left after 20 rounds of pressing them", r.lang, r.at)
}

// checkPanels fails the test unless each shown slot holds as many panels as
// its view returned for the rendered state.
func (r *propsRig) checkPanels() {
	r.t.Helper()
	var slots []struct {
		Slot  string `json:"slot"`
		Shown int    `json:"shown"`
		Built *int   `json:"built"`
	}
	r.s.Eval(`["main", "side"].filter((id) => !document.getElementById(id).hidden).map((id) =>
  ({ slot: id, shown: document.getElementById(id).childElementCount, built: __props.panels[id] ?? null }))`, &slots)
	for _, s := range slots {
		switch {
		case s.Built == nil:
			r.t.Errorf("%s, %s: the %s slot shows, but no view returned panels for it", r.lang, r.at, s.Slot)
		case s.Shown != *s.Built:
			r.t.Errorf("%s, %s: the %s slot holds %d panels, its view returned %d", r.lang, r.at, s.Slot, s.Shown, *s.Built)
		}
	}
}

// TestBrowserPropertyRenderEveryFixture checks that every view state of the
// matrix renders every snapshot fixture of its stream, fully expanded, in
// both languages, with no console error, exception, policy violation or
// missing Chinese text and with every panel its view returned.
func TestBrowserPropertyRenderEveryFixture(t *testing.T) {
	fixtures := propsFixtures(t)
	for _, lang := range propsLangs {
		t.Run(lang, func(t *testing.T) {
			r := openProps(t, lang)
			r.walk(fixtures, func(propsEntry, propsFixture) {
				r.violations()
				r.checkPanels()
			})
		})
	}
}
