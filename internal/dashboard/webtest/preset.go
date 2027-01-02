//go:build browser

package webtest

import (
	"encoding/json"
	"fmt"
)

// SetUI stores value for key as ctx.ui.get returns it and renders the panels
// again. The harness does not record it as a call of the view.
func (p *Page) SetUI(key string, value json.RawMessage) {
	p.t.Helper()
	if !json.Valid(value) {
		p.t.Fatalf("webtest: the value for ui key %q is not JSON", key)
	}
	p.eval(fmt.Sprintf(`__webtest.setUI(%s, %s)`, jsString(key), value), nil)
}

// SetLocal stores value for key as ctx.local.get returns it. The panels are
// not rendered again; the next event or render reads it.
func (p *Page) SetLocal(key string, value json.RawMessage) {
	p.t.Helper()
	if !json.Valid(value) {
		p.t.Fatalf("webtest: the value for local key %q is not JSON", key)
	}
	p.eval(fmt.Sprintf(`__webtest.setLocal(%s, %s)`, jsString(key), value), nil)
}
