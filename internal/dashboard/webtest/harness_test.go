//go:build browser

package webtest

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"
)

func openHarnessView(t *testing.T, o Options, view string) *Page {
	t.Helper()
	return open(t, sourceRoots(), o, "/harness/"+view)
}

// TestBrowserHarnessMountsView checks that the harness mounts a valid view on a
// snapshot, applies an update, translates the label, records ctx calls and
// marks live times, with no violation.
func TestBrowserHarnessMountsView(t *testing.T) {
	t.Run("en", func(t *testing.T) {
		p := openHarnessView(t, Options{Fixture: "snapshot.json"}, "sample-view.js")
		if got := p.Count(".project"); got != 2 {
			t.Errorf("projects shown = %d, want 2", got)
		}
		for _, name := range []string{"Project A", "Project B"} {
			if !strings.Contains(p.Text("#harness-view"), name) {
				t.Errorf("project name %q is not shown", name)
			}
		}
		if got := p.Count(".question > p"); got != 1 {
			t.Errorf("paragraphs in the question = %d, want 1", got)
		}
		if got, want := p.Text(".question"), "Which export format should be used?"; got != want {
			t.Errorf("question = %q, want %q", got, want)
		}
		if got := p.Text("#harness-label"); got != "Sample" {
			t.Errorf("label = %q, want Sample", got)
		}
		if got := p.Text("#harness-badge"); got != "1" {
			t.Errorf("badge = %q, want 1", got)
		}
		if got := p.Count(`.raised[data-time="2027-01-01T09:50:00Z"][data-time-format="ago"]`); got != 1 {
			t.Errorf("live time marks = %d, want 1", got)
		}

		if got, want := p.Text(`.unit[data-key="12"]`), "Unit 12: on-train"; got != want {
			t.Errorf("unit 12 before the update = %q, want %q", got, want)
		}
		p.Apply("update.json")
		if got, want := p.Text(`.unit[data-key="12"]`), "Unit 12: ended"; got != want {
			t.Errorf("unit 12 after the update = %q, want %q", got, want)
		}
		for _, step := range []struct{ fixture, live string }{
			{"", "Unit 12 is paused; "},
			{"reply.json", "Unit 12 is paused; it is running again now."},
			{"message.json", "No reply in progress"},
			{"ping.json", "No reply in progress"},
		} {
			if step.fixture != "" {
				p.Apply(step.fixture)
			}
			if got := p.Text(".live"); got != step.live {
				t.Errorf("live reply after %q = %q, want %q", step.fixture, got, step.live)
			}
		}

		p.Click(".talk")
		var talks []Call
		for _, c := range p.Calls() {
			if c.Name == "talk" {
				talks = append(talks, c)
			}
		}
		if len(talks) != 1 {
			t.Fatalf("talk calls = %v, want one", talks)
		}
		var args []string
		for _, a := range talks[0].Args {
			var s string
			if err := json.Unmarshal(a, &s); err != nil {
				t.Fatalf("talk argument %s: %v", a, err)
			}
			args = append(args, s)
		}
		if !slices.Equal(args, []string{"pd-9"}) {
			t.Errorf("talk arguments = %q, want [pd-9]", args)
		}
		if v := p.Violations(); len(v) != 0 {
			t.Errorf("violations = %q, want none", v)
		}
	})
	t.Run("zh", func(t *testing.T) {
		p := openHarnessView(t, Options{Fixture: "snapshot.json", Lang: "zh"}, "sample-view.js")
		if got := p.Text("#harness-label"); got != "样例" {
			t.Errorf("label = %q, want 样例", got)
		}
		if got, want := p.Text(`.unit[data-key="12"]`), "单元 12：on-train"; got != want {
			t.Errorf("unit 12 = %q, want %q", got, want)
		}
		if v := p.Violations(); len(v) != 0 {
			t.Errorf("violations = %q, want none", v)
		}
	})
}

const serverHTML = `<p>Keep <strong>bold</strong>, <em>em</em><br><code>x</code></p>` +
	`<ul><li>one</li></ul><ol><li>two</li></ol><blockquote>quote</blockquote><pre><code>block</code></pre>` +
	`<a href="https://example.com/x" onclick="globalThis.__pwned = 'click'" style="color: red" target="_blank">ok</a>` +
	`<a href="http://example.com/y">plain</a>` +
	`<a href="javascript:globalThis.__pwned = 'link'">bad</a>` +
	`<a href="/relative">relative</a>` +
	`<script>globalThis.__pwned = "script"</script>` +
	`<style>p { color: blue }</style>` +
	`<div>kept <style>em { color: green }</style>words</div>` +
	`<img src="x" onerror="globalThis.__pwned = 'img'">` +
	`<div class="x" style="color: red"><span onclick="globalThis.__pwned = 'span'">inner</span></div>` +
	`<p style="color: red" onmouseover="globalThis.__pwned = 'p'">styled</p>` +
	`<iframe src="https://example.com/frame"></iframe>` +
	`<svg><script>globalThis.__pwned = "svg"</script></svg><!-- comment -->`

// TestBrowserServerHTMLAllowlist checks that insertServerHTML keeps the allowed
// elements and http and https links, drops script and style elements with
// their content, and replaces every other element by its text.
func TestBrowserServerHTMLAllowlist(t *testing.T) {
	p := openHarnessView(t, Options{Fixture: "snapshot-empty.json"}, "sample-view.js")
	var got struct {
		Tags  []string `json:"tags"`
		Attrs []string `json:"attrs"`
		Links []struct {
			Href string `json:"href"`
			Rel  string `json:"rel"`
			Text string `json:"text"`
		} `json:"links"`
		Text  string  `json:"text"`
		Pwned *string `json:"pwned"`
	}
	p.eval(`(async () => {
  const { insertServerHTML } = await import("/web/lib/dom.js");
  const host = document.createElement("div");
  document.body.append(host);
  if (insertServerHTML(host, `+jsString(serverHTML)+`) !== host) {
    throw new Error("insertServerHTML did not return its parent");
  }
  await new Promise((resolve) => setTimeout(resolve, 100));
  const all = [...host.querySelectorAll("*")];
  return {
    tags: [...new Set(all.map((e) => e.localName))].sort(),
    attrs: all.flatMap((e) => e.getAttributeNames().map((n) => e.localName + "@" + n)),
    links: [...host.querySelectorAll("a")].map((a) => ({ href: a.getAttribute("href"), rel: a.getAttribute("rel"), text: a.textContent })),
    text: host.textContent,
    pwned: globalThis.__pwned ?? null,
  };
})()`, &got)

	want := []string{"a", "blockquote", "br", "code", "em", "li", "ol", "p", "pre", "strong", "ul"}
	if !slices.Equal(got.Tags, want) {
		t.Errorf("elements = %q, want %q", got.Tags, want)
	}
	for _, a := range got.Attrs {
		if a != "a@href" && a != "a@rel" {
			t.Errorf("attribute %s was kept", a)
		}
	}
	if len(got.Links) != 2 {
		t.Fatalf("links = %+v, want the https and the http link", got.Links)
	}
	for i, wantHref := range []string{"https://example.com/x", "http://example.com/y"} {
		if l := got.Links[i]; l.Href != wantHref || l.Rel != "noopener noreferrer" {
			t.Errorf("link %d = %+v, want href %s with rel noopener noreferrer", i, l, wantHref)
		}
	}
	for _, text := range []string{"bad", "relative", "inner", "styled", "kept words"} {
		if !strings.Contains(got.Text, text) {
			t.Errorf("text %q of a dropped element is missing from %q", text, got.Text)
		}
	}
	for _, text := range []string{"__pwned", "color"} {
		if strings.Contains(got.Text, text) {
			t.Errorf("text %q of a script or style element is in %q", text, got.Text)
		}
	}
	if got.Pwned != nil {
		t.Errorf("server HTML ran code: %s", *got.Pwned)
	}
}

// TestBrowserHarnessReportsViolations checks that a view setting a style
// attribute and logging an error shows up in Violations, and that checkView
// refuses a descriptor without panels.
func TestBrowserHarnessReportsViolations(t *testing.T) {
	p := openHarnessView(t, Options{Fixture: "snapshot.json", AllowViolations: true}, "bad-view.js")
	has := func(v []string, prefix string) bool {
		return slices.ContainsFunc(v, func(s string) bool { return strings.HasPrefix(s, prefix) })
	}
	var v []string
	for deadline := time.Now().Add(waitLimit); ; time.Sleep(50 * time.Millisecond) {
		v = p.Violations()
		if has(v, "content security policy violation: style-src-attr") && has(v, "console error: bad view") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("violations = %q, want a style-src-attr violation and the console error", v)
		}
	}

	var msg string
	p.eval(`import("/web/lib/contract.js").then((m) => {
  try {
    m.checkView({ name: "x", slot: "main", label: "X", messages: { zh: {} }, styles: [], badge: () => null });
    return "";
  } catch (e) {
    return e.message;
  }
})`, &msg)
	if !strings.Contains(msg, `"panels"`) {
		t.Errorf("checkView without panels: message %q does not name panels", msg)
	}
}
