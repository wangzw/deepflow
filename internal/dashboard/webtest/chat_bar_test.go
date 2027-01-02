//go:build browser

package webtest

import (
	"encoding/json"
	"fmt"
	"testing"
)

// sideSlot shapes #harness-view as the skeleton shapes the side slot: a flex
// column of the bar's width and a fixed height, with min-height 0. The page's
// policy refuses style attributes, so the rule goes in through the CSSOM.
const sideSlot = `(() => {
  const sheet = new CSSStyleSheet();
  sheet.replaceSync("#harness-view { display: flex; flex-direction: column; inline-size: 420px; block-size: 360px; min-block-size: 0; }");
  document.adoptedStyleSheets = [...document.adoptedStyleSheets, sheet];
})()`

// stylesLoaded resolves once every style sheet the harness linked for the view
// has loaded, and rejects when one fails.
const stylesLoaded = `Promise.all([...document.querySelectorAll('link[rel="stylesheet"]')].map((link) =>
  link.sheet !== null ? null : new Promise((resolve, reject) => {
    link.addEventListener("load", resolve);
    link.addEventListener("error", () => reject(new Error("style sheet " + link.href + " did not load")));
  }))).then(() => true)`

// openChat mounts views/chat.js on fixture in lang ("en" or "zh") inside a
// side slot, with its style sheets loaded.
func openChat(t *testing.T, fixture, lang string) *Page {
	t.Helper()
	p := Open(t, Options{View: "views/chat.js", Fixture: fixture, Lang: lang})
	p.eval(sideSlot, nil)
	p.eval(stylesLoaded, nil)
	return p
}

func callsNamed(p *Page, name string) [][]json.RawMessage {
	p.t.Helper()
	var args [][]json.RawMessage
	for _, c := range p.Calls() {
		if c.Name == name {
			args = append(args, c.Args)
		}
	}
	return args
}

func wantText(t *testing.T, p *Page, selector, want string) {
	t.Helper()
	if got := p.Text(selector); got != want {
		t.Errorf("text of %s = %q, want %q", selector, got, want)
	}
}

// attr returns the attribute name of the first element matching selector, or
// nil when no element matches or it has no such attribute.
func attr(p *Page, selector, name string) *string {
	p.t.Helper()
	var v *string
	p.eval(fmt.Sprintf(`document.querySelector(%s)?.getAttribute(%s) ?? null`, jsString(selector), jsString(name)), &v)
	return v
}

// inView reports whether the element matching inner lies inside the rectangle
// of the element matching outer; both must exist.
func inView(p *Page, inner, outer string) bool {
	p.t.Helper()
	var in *bool
	p.eval(fmt.Sprintf(`(() => {
  const a = document.querySelector(%s)?.getBoundingClientRect();
  const b = document.querySelector(%s)?.getBoundingClientRect();
  return a === undefined || b === undefined ? null : a.top >= b.top - 0.5 && a.bottom <= b.bottom + 0.5;
})()`, jsString(inner), jsString(outer)), &in)
	if in == nil {
		p.t.Fatalf("webtest: %q or %q matches no element", inner, outer)
	}
	return *in
}

// overflows reports whether the element matching selector has more content
// than its height shows.
func overflows(p *Page, selector string) bool {
	p.t.Helper()
	var over *bool
	p.eval(fmt.Sprintf(`(() => {
  const e = document.querySelector(%s);
  return e === null ? null : e.scrollHeight > e.clientHeight;
})()`, jsString(selector)), &over)
	if over == nil {
		p.t.Fatalf("webtest: no element matches %q", selector)
	}
	return *over
}

func noViolations(t *testing.T, p *Page) {
	t.Helper()
	if v := p.Violations(); len(v) != 0 {
		t.Errorf("violations = %q, want none", v)
	}
}
