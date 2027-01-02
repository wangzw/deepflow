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
		{"reference link", "[d][r]\n\n[r]: http://e.com \"t\"", `<p><a href="http://e.com">d</a></p>`},
		{"collapsed and shortcut references", "[r][] [r]\n\n[r]: HTTPS://e.com", `<p><a href="HTTPS://e.com">r</a> <a href="HTTPS://e.com">r</a></p>`},
		{"definition only", "[r]: http://e.com", ""},
	})
}

func TestMarkdownBlockOutsideSet(t *testing.T) {
	runBlockCases(t, []markdownCase{
		{"script block", "<script>alert(1)</script>", "<p>&lt;script&gt;alert(1)&lt;/script&gt;</p>"},
		{"inline tags", "a <b>x</b>", "<p>a &lt;b&gt;x&lt;/b&gt;</p>"},
		{"img with handler", "<img src=x onerror=alert(1)>", "<p>&lt;img src=x onerror=alert(1)&gt;</p>"},
		{"multi line html block", "<div>\nx\n</div>", "<p>&lt;div&gt;<br>x<br>&lt;/div&gt;</p>"},
		{"multi line script block", "<script>\nx\n</script>\n\na", "<p>&lt;script&gt;<br>x<br>&lt;/script&gt;</p><p>a</p>"},
		{"html end line before a link definition", "<!--\nnote\n-->\n\n[1]: http://e.com", "<p>&lt;!--<br>note<br>--&gt;</p>"},
		{"html end line before a definition in a quote", "> <!--\n> note\n> -->\n> [1]: http://e.com", "<blockquote><p>&lt;!--<br>&gt; note<br>&gt; --&gt;</p></blockquote>"},
		{"image", "![alt](http://e.com/a.png)", "<p>![alt](http://e.com/a.png)</p>"},
		{"javascript link", "[x](javascript:alert(1))", "<p>[x](javascript:alert(1))</p>"},
		{"mailto link", "[x](mailto:a@b.c)", "<p>[x](mailto:a@b.c)</p>"},
		{"relative link", "[x](/rel)", "<p>[x](/rel)</p>"},
		{"scheme only", "[x](http://)", "<p>[x](http://)</p>"},
		{"mailto autolink", "<mailto:a@b.c>", "<p>&lt;mailto:a@b.c&gt;</p>"},
		{"email autolink", "<a@b.c>", "<p>&lt;a@b.c&gt;</p>"},
		{"link keeps emphasis in source", "[*x*](ftp://h)", "<p>[*x*](ftp://h)</p>"},
		{"link title in source", `[x](mailto:a@b.c "t")`, "<p>[x](mailto:a@b.c &quot;t&quot;)</p>"},
		{"angle destination in source", "[x](<ftp://a b>)", "<p>[x](&lt;ftp://a b&gt;)</p>"},
		{"reference link in source", "[x][r]\n\n[r]: mailto:a@b.c", "<p>[x][r]</p>"},
		{"collapsed and shortcut references in source", "[r][] and [r]\n\n[r]: /rel", "<p>[r][] and [r]</p>"},
		{
			"reference links past the target limit in source",
			"[r] [r] [r]\n\n[r]: http://" + strings.Repeat("&", 40),
			"<p>" + strings.Repeat(`<a href="http://`+strings.Repeat("&amp;", 40)+`">r</a> `, 2) + "[r]</p>",
		},
		{"image title in source", `![a](http://e.com/a.png "t")`, "<p>![a](http://e.com/a.png &quot;t&quot;)</p>"},
		{"image in a web link", `[![b](http://i "t")](http://c)`, `<p><a href="http://c">![b](http://i &quot;t&quot;)</a></p>`},
		{"image ending an emphasised label", "[*a ![b](x)*](http://c)", `<p><a href="http://c"><em>a ![b](x)</em></a></p>`},
		{"link before a leftover delimiter", "*[x](ftp://h)**", "<p><em>[x](ftp://h)</em>*</p>"},
		{"fence at the third level", "- a\n  - b\n    - ```\n      x\n      ```", "<ul><li>a<ul><li>b<p>- ```<br>      x<br>      ```</p></li></ul></li></ul>"},
		{"setext heading at the third level", "- a\n  - b\n    - c\n      ---", "<ul><li>a<ul><li>b<p>- c<br>      ---</p></li></ul></li></ul>"},
		{"nested quote lines", "> a\n> > b\n> > c", "<blockquote><p>a</p><p>&gt; b<br>&gt; &gt; c</p></blockquote>"},
		{"nested quote with a lazy line", "> > a\nb", "<blockquote><p>&gt; a<br>b</p></blockquote>"},
		{"nested quote after a tab", ">\t> b", "<blockquote><p>&gt;\t&gt; b</p></blockquote>"},
		{"empty nested quote after a tab", ">\t>\nxyz", "<blockquote><p>&gt;\t&gt;</p></blockquote><p>xyz</p>"},
		{"empty nested quote after a tab and a blank line", ">\t>\n\nxyz", "<blockquote><p>&gt;\t&gt;</p></blockquote><p>xyz</p>"},
		{"empty nested quote after a wide tab", "   >\t>\nxyz", "<blockquote><p>   &gt;\t&gt;</p></blockquote><p>xyz</p>"},
		{"empty nested quote after a tab below a paragraph", "> a\n>\t>\nxyz", "<blockquote><p>a</p><p>&gt;\t&gt;</p></blockquote><p>xyz</p>"},
		{"nested quote ending in an empty quote after a tab", "> a\n>  >\t>\nxyz", "<blockquote><p>a</p><p>&gt;\t&gt;</p></blockquote><p>xyz</p>"},
		{"nested quote below a paragraph ending in a tab and a marker", "> ab\t>\n>>", "<blockquote><p>ab\t&gt;</p><p>&gt;</p></blockquote>"},
		{"nested quote below a paragraph before the quote", "abcd\t>\n>>", "<p>abcd\t&gt;</p><blockquote><p>&gt;</p></blockquote>"},
		{"empty nested quote after a tab below an empty list", ">\t-\n>\t>\nxyz", "<blockquote><ul><li></li></ul><p>&gt;\t&gt;</p></blockquote><p>xyz</p>"},
		{"list below an html end line ending in a tab and a marker", "<!--a\n-->\t>\n\n*", "<p>&lt;!--a<br>--&gt;\t&gt;</p><ul><li></li></ul>"},
		{"html block below a fence with an info string after a tab", ">```\t*\n\n<div>", "<blockquote><pre><code></code></pre></blockquote><p>&lt;div&gt;</p>"},
		{"html block below a fence after a paragraph ending in tabs", "ab\t\t>\n>```\t*\n\n<div>", "<p>ab\t\t&gt;</p><blockquote><pre><code></code></pre></blockquote><p>&lt;div&gt;</p>"},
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
		{"reference link", "see [d][r]\n\n[r]: http://e.com", `see <a href="http://e.com">d</a>`},
		{"link in source", `[x](ftp://h "t")`, "[x](ftp://h &quot;t&quot;)"},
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

// checkLength checks that out has at most 16 bytes per byte of in, plus the
// link targets, at most 8 bytes per byte of the normalised source, plus 64.
// Escaping turns one byte into at most 6 (`"` into &quot;), and a line opens
// at most a list item holding a quote holding a list item, 61 bytes of tags
// for the 5 bytes of "- >-" and its line end; 64 covers the tags of a text of
// a few bytes (">-" gives 43).
func checkLength(t *testing.T, in, out string) {
	t.Helper()
	src, _ := markdownSource(in)
	if n := len(out); n > 16*len(in)+8*len(src)+64 {
		t.Errorf("output of %d bytes for an input of %d", n, len(in))
	}
}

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
		`[x](ftp://h "t")`, "[x][r]\n\n[r]: mailto:a", "[r]: http://e.com\n[r] [r][] [x][r]",
		`[![b](http://i "t")](http://c)`, "[*a ![b](x)*](http://c)", "*[x](ftp://h)**", "[x](<ftp://a b>)",
		"> > > a\nb\nc", ">\t>", ">\t>\n>\t-", "- a\n  - b\n    - c\n      - d\ne\nf", "> - > - a\nb", "- a\n  - b\n    - ```\n      x\n      ```",
		strings.Repeat(">", 3000) + " a\n" + strings.Repeat("b\n", 3000),
		strings.Repeat("- ", 3000) + "a\n" + strings.Repeat("b\n", 3000),
		strings.Repeat("> - ", 1500) + "a\n" + strings.Repeat("b\n", 3000),
		"[r]: http://e.com/" + strings.Repeat("&", 1000) + "\n\n" + strings.Repeat("[r] ", 1000),
	}
	for _, s := range seeds {
		f.Add(s)
	}
	md := newMarkdown()
	f.Fuzz(func(t *testing.T, in string) {
		block := string(md.Block(in))
		checkAllowlist(t, block)
		checkLength(t, in, block)
		inline := string(md.Inline(in))
		checkAllowlist(t, inline)
		checkLength(t, in, inline)
		if blockTag.MatchString(inline) {
			t.Errorf("Inline(%q) has a block element: %s", in, inline)
		}
		if strings.TrimSpace(in) == "" && (md.Block(in) != "" || inline != "") {
			t.Errorf("blank input %q gave output", in)
		}
	})
}
