package dashboard

import (
	"bufio"
	"bytes"
	"html"
	"strconv"
	"strings"

	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	ghtml "github.com/yuin/goldmark/renderer/html"
	"github.com/yuin/goldmark/text"
	"github.com/yuin/goldmark/util"
)

// mdParser is the CommonMark core parser; no extension is enabled.
var mdParser = goldmark.New().Parser()

const (
	maxListDepth  = 2
	maxQuoteDepth = 1
)

type markdownRenderer struct{}

// newMarkdown returns the Markdown renderer of design-dashboard "前端的构成和外来的内容".
func newMarkdown() Markdown { return markdownRenderer{} }

// Block renders text as the allowed blocks; what the set does not cover is
// written as escaped source lines.
func (markdownRenderer) Block(text string) HTML {
	src, ok := markdownSource(text)
	if !ok {
		return ""
	}
	w := newMarkdownWriter(src)
	w.blocks(mdParser.Parse(newReader(src)), 0, 0)
	return w.result()
}

// Inline renders a text that is one paragraph as its inline content and any
// other text as escaped source with a line break at each line end.
func (markdownRenderer) Inline(text string) HTML {
	src, ok := markdownSource(text)
	if !ok {
		return ""
	}
	w := newMarkdownWriter(src)
	root := mdParser.Parse(newReader(src))
	if p, one := root.FirstChild().(*ast.Paragraph); one && root.ChildCount() == 1 {
		w.inlines(p)
		return w.result()
	}
	for i, line := range strings.Split(strings.TrimRight(string(src), "\n"), "\n") {
		if i > 0 {
			w.str("<br>")
		}
		w.raw([]byte(line))
	}
	return w.result()
}

func newReader(src []byte) text.Reader { return text.NewReader(src) }

// markdownSource normalises line ends and invalid bytes; ok is false for blank text.
func markdownSource(s string) ([]byte, bool) {
	if strings.TrimSpace(s) == "" {
		return nil, false
	}
	s = strings.ToValidUTF8(s, "\uFFFD")
	s = strings.NewReplacer("\r\n", "\n", "\r", "\n", "\x00", "\uFFFD").Replace(s)
	return []byte(s), true
}

type markdownWriter struct {
	src []byte
	buf bytes.Buffer
	w   *bufio.Writer
}

func newMarkdownWriter(src []byte) *markdownWriter {
	m := &markdownWriter{src: src}
	m.w = bufio.NewWriter(&m.buf)
	return m
}

func (m *markdownWriter) result() HTML {
	_ = m.w.Flush()
	return HTML(m.buf.String())
}

func (m *markdownWriter) str(s string) { _, _ = m.w.WriteString(s) }

// raw writes b escaped, with no unescaping of Markdown forms.
func (m *markdownWriter) raw(b []byte) { ghtml.DefaultWriter.RawWrite(m.w, b) }

func (m *markdownWriter) blocks(parent ast.Node, lists, quotes int) {
	for n := parent.FirstChild(); n != nil; n = n.NextSibling() {
		switch n := n.(type) {
		case *ast.Paragraph, *ast.Heading:
			m.str("<p>")
			m.inlines(n)
			m.str("</p>")
		case *ast.TextBlock:
			m.inlines(n)
		case *ast.List:
			if lists >= maxListDepth {
				m.sourceBlock(n)
				continue
			}
			tag := "ul"
			if n.IsOrdered() {
				tag = "ol"
			}
			m.str("<" + tag + ">")
			for item := n.FirstChild(); item != nil; item = item.NextSibling() {
				m.str("<li>")
				m.blocks(item, lists+1, quotes)
				m.str("</li>")
			}
			m.str("</" + tag + ">")
		case *ast.Blockquote:
			if quotes >= maxQuoteDepth {
				m.sourceBlock(n)
				continue
			}
			m.str("<blockquote>")
			m.blocks(n, lists, quotes+1)
			m.str("</blockquote>")
		case *ast.FencedCodeBlock, *ast.CodeBlock:
			m.str("<pre><code>")
			for i, lines := 0, n.Lines(); i < lines.Len(); i++ {
				seg := lines.At(i)
				m.raw(seg.Value(m.src))
			}
			m.str("</code></pre>")
		default:
			m.sourceBlock(n)
		}
	}
}

// sourceBlock writes the content lines of n, with their list and quote
// markers, as one paragraph.
func (m *markdownWriter) sourceBlock(n ast.Node) {
	lines := m.sourceLines(n)
	if len(lines) == 0 {
		return
	}
	m.str("<p>")
	for i, line := range lines {
		if i > 0 {
			m.str("<br>")
		}
		m.raw([]byte(line))
	}
	m.str("</p>")
}

func (m *markdownWriter) sourceLines(n ast.Node) []string {
	var out []string
	if n.Type() != ast.TypeBlock {
		return out
	}
	lines := n.Lines()
	for i := 0; i < lines.Len(); i++ {
		seg := lines.At(i)
		out = append(out, string(bytes.TrimRight(seg.Value(m.src), "\r\n")))
	}
	switch n := n.(type) {
	case *ast.HTMLBlock:
		if n.HasClosure() {
			out = append(out, string(bytes.TrimRight(n.ClosureLine.Value(m.src), "\r\n")))
		}
	case *ast.ThematicBreak:
		if p := n.Pos(); p >= 0 && p <= len(m.src) {
			line, _, _ := bytes.Cut(m.src[p:], []byte("\n"))
			out = append(out, string(line))
		}
	}
	for c := n.FirstChild(); c != nil; c = c.NextSibling() {
		out = append(out, m.sourceLines(c)...)
	}
	if len(out) == 0 {
		return out
	}
	switch n := n.(type) {
	case *ast.ListItem:
		out[0] = listMarker(n) + out[0]
	case *ast.Blockquote:
		for i := range out {
			out[i] = "> " + out[i]
		}
	}
	return out
}

func listMarker(item *ast.ListItem) string {
	list, ok := item.Parent().(*ast.List)
	if !ok {
		return ""
	}
	marker := string(list.Marker) + " "
	if !list.IsOrdered() {
		return marker
	}
	index := 0
	for s := item.PreviousSibling(); s != nil; s = s.PreviousSibling() {
		index++
	}
	return strconv.Itoa(list.Start+index) + marker
}

func (m *markdownWriter) inlines(parent ast.Node) {
	for c := parent.FirstChild(); c != nil; c = c.NextSibling() {
		switch c := c.(type) {
		case *ast.Text:
			value := c.Segment.Value(m.src)
			if c.IsRaw() {
				m.raw(value)
			} else {
				ghtml.DefaultWriter.Write(m.w, value)
			}
			if c.HardLineBreak() || c.SoftLineBreak() {
				m.str("<br>")
			}
		case *ast.String:
			m.raw(c.Value)
		case *ast.CodeSpan:
			m.str("<code>")
			for child := c.FirstChild(); child != nil; child = child.NextSibling() {
				t, ok := child.(*ast.Text)
				if !ok {
					continue
				}
				value := t.Segment.Value(m.src)
				m.raw(bytes.TrimSuffix(value, []byte("\n")))
				if bytes.HasSuffix(value, []byte("\n")) {
					m.str(" ")
				}
			}
			m.str("</code>")
		case *ast.Emphasis:
			tag := "em"
			if c.Level >= 2 {
				tag = "strong"
			}
			m.str("<" + tag + ">")
			m.inlines(c)
			m.str("</" + tag + ">")
		case *ast.Link:
			if isWebURL(c.Destination) {
				m.anchor(c.Destination, true, func() { m.inlines(c) })
				continue
			}
			m.str("[")
			m.inlines(c)
			m.str("](")
			m.raw(c.Destination)
			m.str(")")
		case *ast.Image:
			m.str("![")
			m.inlines(c)
			m.str("](")
			m.raw(c.Destination)
			m.str(")")
		case *ast.AutoLink:
			url := c.URL(m.src)
			if c.AutoLinkType == ast.AutoLinkURL && isWebURL(url) {
				m.anchor(url, false, func() { m.raw(c.Label(m.src)) })
				continue
			}
			m.str("&lt;")
			m.raw(c.Label(m.src))
			m.str("&gt;")
		case *ast.RawHTML:
			for i := 0; i < c.Segments.Len(); i++ {
				seg := c.Segments.At(i)
				m.raw(seg.Value(m.src))
			}
		default:
			m.inlines(c)
		}
	}
}

func (m *markdownWriter) anchor(dest []byte, resolve bool, label func()) {
	m.str(`<a href="` + html.EscapeString(string(util.URLEscape(dest, resolve))) + `">`)
	label()
	m.str("</a>")
}

// isWebURL reports whether dest starts with http:// or https://, in any
// letter case, and has something after the scheme.
func isWebURL(dest []byte) bool {
	for _, scheme := range []string{"http://", "https://"} {
		if len(dest) > len(scheme) && bytes.EqualFold(dest[:len(scheme)], []byte(scheme)) {
			return true
		}
	}
	return false
}
