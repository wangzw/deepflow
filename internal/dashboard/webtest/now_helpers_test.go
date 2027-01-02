//go:build browser

package webtest

import (
	"fmt"
	"net/url"
	"runtime"
	"strings"
	"testing"
)

// openNowPanel mounts the panel module web/views/now/<module>.js of the
// current view on o.Fixture through the test view harness/now-panel-view.js;
// o.View is not used.
func openNowPanel(t testing.TB, o Options, module string) *Page {
	t.Helper()
	return open(t, sourceRoots(), o, "/harness/now-panel-view.js?panel="+url.QueryEscape(module))
}

// nowEval evaluates body in p as the body of an async function and decodes
// what it returns into out. In body, model and vocab are the current view's
// modules of those names; ctx.t translates with vocab.messages when lang is
// "zh" and reports a missing Chinese text as a console error, as the harness
// does; state(fixture, ...updates) resolves to the page's state after the
// snapshot event fixture and then each update fixture, paths under
// testdata/events.
func nowEval(p *Page, lang, body string, out any) {
	p.t.Helper()
	p.eval(fmt.Sprintf(nowPrelude, jsString(lang))+body+"\n})()", out)
}

const nowPrelude = `(async () => {
const model = await import("/web/views/now/model.js");
const vocab = await import("/web/views/now/vocab.js");
const { applyEvent, initialState } = await import("/web/skeleton/state.js");
const lang = %s;
const ctx = {
  lang,
  t(text, params) {
    let template = text;
    if (lang === "zh") {
      if (Object.hasOwn(vocab.messages, text)) {
        template = vocab.messages[text];
      } else {
        console.error("now test: no Chinese text for " + JSON.stringify(text));
      }
    }
    return template.replace(/\{(\w+)\}/g, (whole, name) =>
      params && Object.hasOwn(params, name) ? String(params[name]) : whole);
  },
};
const load = async (fixture) => (await fetch("/testdata/events/" + fixture)).json();
const state = async (fixture, ...updates) => {
  const first = await load(fixture);
  const params = { project: first.data.project, view: "now", layout: null, conversation: null };
  let s = applyEvent(initialState(params), first).state;
  for (const update of updates) {
    s = applyEvent(s, await load(update)).state;
  }
  return s;
};
`

// mountFailure keeps the message of the first Fatalf and ends the goroutine
// that called it, so a test can expect a helper to fail.
type mountFailure struct {
	testing.TB
	msg string
}

func (m *mountFailure) Fatalf(format string, args ...any) {
	m.msg = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

func (m *mountFailure) Helper() {}

// TestNowPanelViewLoadsByName checks that the panel test view imports the
// module named by its address and reports a module that does not exist, or
// one without panels, as a mount error.
func TestNowPanelViewLoadsByName(t *testing.T) {
	for _, c := range []struct{ module, want string }{
		{"missing", `now-panel-view: no panel module "missing"`},
		{"vocab", `now-panel-view: "vocab" exports no panels`},
	} {
		t.Run(c.module, func(t *testing.T) {
			m := &mountFailure{TB: t}
			done := make(chan struct{})
			go func() {
				defer close(done)
				openNowPanel(m, Options{Fixture: "snapshot.json"}, c.module)
			}()
			<-done
			if !strings.HasPrefix(m.msg, "webtest: mounting ") || !strings.Contains(m.msg, c.want) {
				t.Errorf("mount error = %q, want a mount error naming %q", m.msg, c.want)
			}
		})
	}
}
