//go:build browser

package webtest

import (
	"fmt"
	"testing"

	"github.com/chromedp/chromedp"
	"github.com/chromedp/chromedp/kb"
)

const composerInput = ".chat-composer textarea"

// typeInto focuses the element matching selector and types text into it with
// key events.
func typeInto(p *Page, selector, text string) {
	p.t.Helper()
	if p.Count(selector) == 0 {
		p.t.Fatalf("webtest: no element matches %q", selector)
	}
	p.do(chromedp.SendKeys(selector, text))
}

// pressEnter presses Enter, with Shift held when shift is set, on the element
// that has the focus.
func pressEnter(p *Page, shift bool) {
	p.t.Helper()
	if shift {
		p.do(chromedp.KeyEvent(kb.Enter, chromedp.KeyModifiers(chromedp.ModifierShift)))
		return
	}
	p.do(chromedp.KeyEvent(kb.Enter))
}

// composeEnter dispatches the keydown of an Enter that belongs to input
// method composition: with isComposing set, or with key code 229.
func composeEnter(p *Page, selector string, keyCode int) {
	p.t.Helper()
	var reached *bool
	p.eval(fmt.Sprintf(`(() => {
  const node = document.querySelector(%s);
  if (node === null) {
    return null;
  }
  return node.dispatchEvent(new KeyboardEvent("keydown", {key: "Enter", keyCode: %d, isComposing: %t, bubbles: true, cancelable: true}));
})()`, jsString(selector), keyCode, keyCode == 0), &reached)
	if reached == nil {
		p.t.Fatalf("webtest: no element matches %q", selector)
	}
}

// valueOf returns the value of the form control matching selector.
func valueOf(p *Page, selector string) string {
	p.t.Helper()
	var v *string
	p.eval(fmt.Sprintf(`document.querySelector(%s)?.value ?? null`, jsString(selector)), &v)
	if v == nil {
		p.t.Fatalf("webtest: no form control matches %q", selector)
	}
	return *v
}

func wantValue(t *testing.T, p *Page, selector, want string) {
	t.Helper()
	if got := valueOf(p, selector); got != want {
		t.Errorf("value of %s = %q, want %q", selector, got, want)
	}
}
