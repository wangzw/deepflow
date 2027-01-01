package ledgertext

import (
	"errors"
	"strings"
	"testing"
)

func checkErr(t *testing.T, s Spec, src string) *Error {
	t.Helper()
	err := s.Check("f", src)
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("Check(%q) = %v, want *Error", src, err)
	}
	if e.Field != "f" {
		t.Errorf("Field = %q, want f", e.Field)
	}
	return e
}

func TestInlineRejectsNewline(t *testing.T) {
	for _, s := range []Spec{Reason, Title} {
		for _, src := range []string{"a\nb", "a\r\nb", "a\rb", "abc\n", "abc\r\n", "abc\r"} {
			e := checkErr(t, s, src)
			if e.Problem != NotOneLine || e.Line != 1 {
				t.Errorf("%v %q: got %v line %d, want NotOneLine line 1", s.Kind(), src, e.Problem, e.Line)
			}
		}
	}
}

func TestInlineAllowed(t *testing.T) {
	for _, src := range []string{
		"plain words here",
		"a `code span` here",
		"**bold** text",
		"*italic* text",
		"***nested** emphasis*",
		"see [docs](https://example.com/a)",
		"see <http://example.com>",
		"中文文字，带标点。",
		"Vec<T> and <type> stay text",
	} {
		if err := Reason.Check("f", src); err != nil {
			t.Errorf("%q: %v", src, err)
		}
	}
}

func TestInlineRejected(t *testing.T) {
	cases := []struct {
		name, src string
		problem   Problem
		element   string
	}{
		{"heading", "# title", NotAllowed, "heading"},
		{"thematic break", "---", NotAllowed, "thematic break"},
		{"definition", "[a]: http://x.example", NotAllowed, "link reference definition"},
		{"image", "see ![a](https://x.example/a.png)", NotAllowed, "image"},
		{"mailto link", "[a](mailto:a@b.c)", WebLinkOnly, "link"},
		{"email autolink", "<a@b.c>", WebLinkOnly, "link"},
		{"other autolink", "<ftp://x.example>", WebLinkOnly, "link"},
		{"link before image", "[a](/p) ![b](https://x.example/b)", WebLinkOnly, "link"},
		{"list", "- a", ReadAsMarkup, "list"},
		{"quote", "> a", ReadAsMarkup, "quote"},
		{"indented code", "    code", ReadAsMarkup, "indented code block"},
		{"fenced code", "```go", ReadAsMarkup, "fenced code block"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := checkErr(t, Reason, c.src)
			if e.Problem != c.problem || e.Element != c.element || e.Line != 1 {
				t.Errorf("got %v %q line %d, want %v %q line 1", e.Problem, e.Element, e.Line, c.problem, c.element)
			}
		})
	}
}

func TestLinkSchemes(t *testing.T) {
	for _, dest := range []string{"http://a.example", "https://a.example", "HTTPS://a.example", "Http://a.example"} {
		if err := Reason.Check("f", "[a]("+dest+")"); err != nil {
			t.Errorf("%s: %v", dest, err)
		}
	}
	for _, dest := range []string{"mailto:a@b.c", "ftp://a.example", "javascript:alert(1)", "/docs/x.md", "#a", "http://", "https://"} {
		e := checkErr(t, Reason, "[a]("+dest+")")
		if e.Problem != WebLinkOnly || e.Element != "link" {
			t.Errorf("%s: got %v %q", dest, e.Problem, e.Element)
		}
	}
	e := checkErr(t, Reason, "[b]: https://a.example")
	if e.Element != "link reference definition" {
		t.Errorf("definition: Element = %q", e.Element)
	}
	if err := Reason.Check("f", "[a][b]"); err != nil {
		t.Errorf("reference-style text without a definition is text: %v", err)
	}
}

func TestPlainNotParsed(t *testing.T) {
	for _, src := range []string{"# not a heading", "- a", "<b>", "[x](y)", "![i](j)", "    indented", strings.Repeat("x", 80)} {
		if err := Title.Check("f", src); err != nil {
			t.Errorf("%q: %v", src, err)
		}
	}
}

func TestInlineReadAs(t *testing.T) {
	cases := []struct{ src, want string }{
		{"- a", "list"},
		{"1. a", "list"},
		{"> a", "quote"},
		{"# a", "heading"},
		{"    a", "code block"},
	}
	for _, c := range cases {
		e := checkErr(t, Reason, c.src)
		if !strings.Contains(e.Error(), c.want) {
			t.Errorf("%q: message %q does not name %q", c.src, e.Error(), c.want)
		}
	}
	msg := checkErr(t, Reason, "- a").Error()
	if !strings.Contains(msg, "backslash") {
		t.Errorf("message %q does not say how to keep it as text", msg)
	}
}
