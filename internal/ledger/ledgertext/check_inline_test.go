package ledgertext

import (
	"errors"
	"strings"
	"testing"
	"unicode/utf8"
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
		"bare https://example.com/a and mailto:a@b.c stay text",
		"write to a@b.c",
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
		{"heading", "# title", ReadAsMarkup, "heading"},
		{"thematic break", "---", ReadAsMarkup, "thematic break"},
		{"definition", "[a]: http://x.example", ReadAsMarkup, "link reference definition"},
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

// TestInlineReadAs checks that an inline value CommonMark reads as a block
// construct names the construct and gives a form of the value that is read as text.
func TestInlineReadAs(t *testing.T) {
	cases := []struct{ src, element, escaped string }{
		{"1. a", "list", `1\. a`},
		{"1) a", "list", `1\) a`},
		{"- a", "list", `\- a`},
		{"> a", "quote", `\> a`},
		{"```go", "fenced code block", "\\```go"},
		{"# a", "heading", `\# a`},
		{"---", "thematic break", `\---`},
		{"[WIP]: x", "link reference definition", `\[WIP]: x`},
	}
	for _, c := range cases {
		t.Run(c.src, func(t *testing.T) {
			e := checkErr(t, Reason, c.src)
			if e.Problem != ReadAsMarkup || e.Element != c.element || e.Line != 1 {
				t.Errorf("got %v %q line %d, want ReadAsMarkup %q line 1", e.Problem, e.Element, e.Line, c.element)
			}
			if msg := e.Error(); !strings.Contains(msg, c.escaped) {
				t.Errorf("message %q does not contain %q", msg, c.escaped)
			}
			if err := Reason.Check("f", c.escaped); err != nil {
				t.Errorf("escaped form %q: %v", c.escaped, err)
			}
		})
	}
	t.Run("indented code", func(t *testing.T) {
		e := checkErr(t, Reason, "    a")
		msg := e.Error()
		if e.Problem != ReadAsMarkup || !strings.Contains(msg, "indented code block") || !strings.Contains(msg, "remove the leading spaces or tab") || strings.Contains(msg, "backslash") {
			t.Errorf("got %v, message %q", e.Problem, msg)
		}
	})
	t.Run("indented code by tab", func(t *testing.T) {
		e := checkErr(t, Reason, "\ta")
		msg := e.Error()
		if e.Problem != ReadAsMarkup || e.Element != "indented code block" || !strings.Contains(msg, "remove the leading spaces or tab to keep it as text") {
			t.Errorf("got %v %q, message %q", e.Problem, e.Element, msg)
		}
	})
	t.Run("long multi-byte value", func(t *testing.T) {
		src := "- " + strings.Repeat("中", 100)
		msg := checkErr(t, Reason, src).Error()
		want := `\- ` + strings.Repeat("中", 37) + "…"
		if !strings.Contains(msg, want) || strings.Contains(msg, strings.Repeat("中", 38)) || !utf8.ValidString(msg) {
			t.Errorf("message %q does not quote the escaped start %q", msg, want)
		}
	})
	t.Run("long value", func(t *testing.T) {
		src := "- " + strings.Repeat("y", 100)
		msg := checkErr(t, Reason, src).Error()
		if want := `\- ` + strings.Repeat("y", 37) + "…"; !strings.Contains(msg, want) || strings.Contains(msg, strings.Repeat("y", 38)) {
			t.Errorf("message %q does not quote the escaped start %q", msg, want)
		}
	})
}
