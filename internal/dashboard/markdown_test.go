package dashboard

import (
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"
)

var _ Markdown = newMarkdown()

type markdownCase struct {
	name string
	in   string
	want string
}

func runBlockCases(t *testing.T, cases []markdownCase) {
	t.Helper()
	md := newMarkdown()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := string(md.Block(c.in))
			if got != c.want {
				t.Errorf("Block(%q)\n got: %s\nwant: %s", c.in, got, c.want)
			}
			checkAllowlist(t, got)
		})
	}
}

func TestMarkdownBlockAllowedForms(t *testing.T) {
	runBlockCases(t, []markdownCase{
		{"paragraph", "hello", "<p>hello</p>"},
		{"two paragraphs", "a\n\nb", "<p>a</p><p>b</p>"},
		{"soft break", "a\nb", "<p>a<br>b</p>"},
		{"hard break spaces", "a  \nb", "<p>a<br>b</p>"},
		{"hard break backslash", "a\\\nb", "<p>a<br>b</p>"},
		{"strong and em", "**b** and *i*", "<p><strong>b</strong> and <em>i</em></p>"},
		{"code span", "`x < y`", "<p><code>x &lt; y</code></p>"},
		{"fenced code drops info", "```go\nfmt.Println(1)\n```", "<pre><code>fmt.Println(1)\n</code></pre>"},
		{"indented code", "    indented <b>\n", "<pre><code>indented &lt;b&gt;\n</code></pre>"},
		{"http link", "[d](http://e.com/a?b=1&c=2)", `<p><a href="http://e.com/a?b=1&amp;c=2">d</a></p>`},
		{"HTTPS link upper case", "[d](HTTPS://E.com)", `<p><a href="HTTPS://E.com">d</a></p>`},
		{"autolink", "<https://e.com>", `<p><a href="https://e.com">https://e.com</a></p>`},
		{"link text with angle", "[a<b](http://e.com)", `<p><a href="http://e.com">a&lt;b</a></p>`},
		{"entities and escapes", `&amp; &copy; \*`, "<p>&amp; \u00a9 *</p>"},
		{"unordered list", "- a\n- b", "<ul><li>a</li><li>b</li></ul>"},
		{"ordered list without start", "3. a\n4. b", "<ol><li>a</li><li>b</li></ol>"},
		{"two level unordered", "- a\n  - b\n- c", "<ul><li>a<ul><li>b</li></ul></li><li>c</li></ul>"},
		{"two level ordered", "1. a\n   1. b", "<ol><li>a<ol><li>b</li></ol></li></ol>"},
		{"ordered with nested bullets", "1. a\n   - b", "<ol><li>a<ul><li>b</li></ul></li></ol>"},
		{"loose list", "- a\n\n- b", "<ul><li><p>a</p></li><li><p>b</p></li></ul>"},
		{"quote", "> q\n> r", "<blockquote><p>q<br>r</p></blockquote>"},
		{"blank", "  \n\t\n", ""},
		{"empty", "", ""},
		{"crlf", "a\r\nb\r\n\r\nc", "<p>a<br>b</p><p>c</p>"},
	})
}

func TestMarkdownBlockOutsideSet(t *testing.T) {
	runBlockCases(t, []markdownCase{
		{"script block", "<script>alert(1)</script>", "<p>&lt;script&gt;alert(1)&lt;/script&gt;</p>"},
		{"inline tags", "a <b>x</b>", "<p>a &lt;b&gt;x&lt;/b&gt;</p>"},
		{"img with handler", "<img src=x onerror=alert(1)>", "<p>&lt;img src=x onerror=alert(1)&gt;</p>"},
		{"multi line html block", "<div>\nx\n</div>", "<p>&lt;div&gt;<br>x<br>&lt;/div&gt;</p>"},
		{"image", "![alt](http://e.com/a.png)", "<p>![alt](http://e.com/a.png)</p>"},
		{"javascript link", "[x](javascript:alert(1))", "<p>[x](javascript:alert(1))</p>"},
		{"mailto link", "[x](mailto:a@b.c)", "<p>[x](mailto:a@b.c)</p>"},
		{"relative link", "[x](/rel)", "<p>[x](/rel)</p>"},
		{"scheme only", "[x](http://)", "<p>[x](http://)</p>"},
		{"mailto autolink", "<mailto:a@b.c>", "<p>&lt;mailto:a@b.c&gt;</p>"},
		{"email autolink", "<a@b.c>", "<p>&lt;a@b.c&gt;</p>"},
		{"link keeps emphasis in source", "[*x*](ftp://h)", "<p>[<em>x</em>](ftp://h)</p>"},
		{"atx heading", "# Title", "<p>Title</p>"},
		{"heading with inline", "## a **b**", "<p>a <strong>b</strong></p>"},
		{"setext heading", "Title\n===", "<p>Title</p>"},
		{"thematic break", "a\n\n---\n\nb", "<p>a</p><p>---</p><p>b</p>"},
		{"third list level", "- a\n  - b\n    - c", "<ul><li>a<ul><li>b<p>- c</p></li></ul></li></ul>"},
		{"third level keeps ordered marker", "- a\n  - b\n    1. c", "<ul><li>a<ul><li>b<p>1. c</p></li></ul></li></ul>"},
		{"nested quote", "> a\n> > b", "<blockquote><p>a</p><p>&gt; b</p></blockquote>"},
		{"html in item", "- <div>x</div>", "<ul><li><p>&lt;div&gt;x&lt;/div&gt;</p></li></ul>"},
		{"quote inside list inside quote", "> - a\n>   > b", "<blockquote><ul><li>a<p>&gt; b</p></li></ul></blockquote>"},
		{"invalid utf8", "a\xffb", "<p>a\ufffdb</p>"},
		{"nul", "a\x00b", "<p>a\ufffdb</p>"},
	})
}

func TestMarkdownInline(t *testing.T) {
	md := newMarkdown()
	cases := []markdownCase{
		{"one paragraph", "hello **w**", "hello <strong>w</strong>"},
		{"link", "see [d](http://e.com)", `see <a href="http://e.com">d</a>`},
		{"soft break", "a\nb", "a<br>b"},
		{"raw html inline", "x <b>y</b>", "x &lt;b&gt;y&lt;/b&gt;"},
		{"two paragraphs", "a\n\nb", "a<br><br>b"},
		{"list", "- x\n- y", "- x<br>- y"},
		{"heading", "# h", "# h"},
		{"html block", "<b>x</b>", "&lt;b&gt;x&lt;/b&gt;"},
		{"quote", "> q", "&gt; q"},
		{"code block", "```\n<i>\n```", "```<br>&lt;i&gt;<br>```"},
		{"blank", " \n ", ""},
		{"empty", "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := string(md.Inline(c.in))
			if got != c.want {
				t.Errorf("Inline(%q)\n got: %s\nwant: %s", c.in, got, c.want)
			}
			if blockTag.MatchString(got) {
				t.Errorf("Inline(%q) has a block element: %s", c.in, got)
			}
			checkAllowlist(t, got)
		})
	}
}

var (
	blockTag = regexp.MustCompile(`<(p|ul|ol|li|blockquote|pre)>`)
	okTag    = regexp.MustCompile(`^(</?(p|ul|ol|li|blockquote|pre|code|strong|em|a)>|<br>|<a href="[Hh][Tt][Tt][Pp][Ss]?://[^"<>]+">)`)
)

func checkAllowlist(t *testing.T, out string) {
	t.Helper()
	if !utf8.ValidString(out) {
		t.Errorf("output is not valid UTF-8: %q", out)
	}
	for i := 0; i < len(out); i++ {
		if out[i] == '<' && !okTag.MatchString(out[i:]) {
			t.Errorf("tag outside the allowed set at %d of %q", i, out)
			return
		}
	}
}

func FuzzMarkdownAllowlist(f *testing.F) {
	seeds := []string{
		"hello", "a\n\nb", "a\nb", "a  \nb", "**b** *i* `c`", "```go\nx\n```", "    code",
		"[d](http://e.com)", "[d](HTTPS://E.com)", "<https://e.com>", "- a\n  - b\n- c", "1. a\n   1. b",
		"> q", "<script>alert(1)</script>", "a <b>x</b>", "<img src=x onerror=alert(1)>",
		"![alt](http://e.com/a.png)", "[x](javascript:alert(1))", "[x](mailto:a@b.c)", "[x](/rel)",
		"<mailto:a@b.c>", "# Title", "a\n\n---\n\nb", "- a\n  - b\n    - c", "> a\n> > b",
		"<a href=\"http://e.com\" onclick=\"x\">y</a>", "[a<b](http://e.com)", "[a](http://e.com\"onmouseover=\"x)",
		"[a](<http://e.com/\"x>)", "[a](http://e.com \"t\"><script>)", "<a", "<", "[<](http://e.com)",
		"[[a](http://e.com)](http://f.com)", "[x](http://a b)", "&lt;script&gt;", "&#60;script&#62;",
		"\\<script>", "a\xffb", "a\x00b", "<!-- c -->", "<![CDATA[x]]>", "<?php ?>",
	}
	for _, s := range seeds {
		f.Add(s)
	}
	md := newMarkdown()
	f.Fuzz(func(t *testing.T, in string) {
		checkAllowlist(t, string(md.Block(in)))
		inline := string(md.Inline(in))
		checkAllowlist(t, inline)
		if blockTag.MatchString(inline) {
			t.Errorf("Inline(%q) has a block element: %s", in, inline)
		}
		if strings.TrimSpace(in) == "" && (md.Block(in) != "" || inline != "") {
			t.Errorf("blank input %q gave output", in)
		}
	})
}
