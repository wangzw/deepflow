package dashboard

import (
	"bufio"
	"bytes"
	"html"
	"sort"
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
	// Link targets take at most hrefBytes output bytes per source byte; a link
	// is charged hrefEscape bytes per target byte, the most escaping writes.
	hrefBytes  = 8
	hrefEscape = 5
)

type markdownRenderer struct{}

// newMarkdown returns the Markdown renderer of design-dashboard "前端的构成和外来的内容".
func newMarkdown() Markdown { return markdownRenderer{} }

// Block renders text as the allowed blocks; what the set does not cover is
// written as its escaped source, and link reference definitions not at all.
func (markdownRenderer) Block(text string) HTML {
	src, ok := markdownSource(text)
	if !ok {
		return ""
	}
	w := newMarkdownWriter(src)
	w.blocks(mdParser.Parse(newReader(src)), 0, 0)
	return w.result()
}

// Inline renders a text that is one paragraph, link reference definitions
// aside, as its inline content and any other text as escaped source with a
// line break at each line end.
func (markdownRenderer) Inline(text string) HTML {
	src, ok := markdownSource(text)
	if !ok {
		return ""
	}
	w := newMarkdownWriter(src)
	if p := onlyParagraph(mdParser.Parse(newReader(src))); p != nil {
		w.inlineBlock(p)
	} else {
		w.source(bytes.TrimRight(src, "\n"))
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

func onlyParagraph(root ast.Node) ast.Node {
	var p ast.Node
	for c := root.FirstChild(); c != nil; c = c.NextSibling() {
		switch c.(type) {
		case *ast.LinkReferenceDefinition:
		case *ast.Paragraph:
			if p != nil {
				return nil
			}
			p = c
		default:
			return nil
		}
	}
	return p
}

type markdownWriter struct {
	src []byte
	buf bytes.Buffer
	w   *bufio.Writer
	// lines are the lines of the block whose inline content is written, and
	// end the offset where that content ends.
	lines *text.Segments
	end   int
	// hrefs is what is left of the output bytes link targets may take.
	hrefs int
}

func newMarkdownWriter(src []byte) *markdownWriter {
	m := &markdownWriter{src: src, hrefs: hrefBytes * len(src)}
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

// source writes b escaped, with a line break at each line end.
func (m *markdownWriter) source(b []byte) {
	for {
		line, rest, more := bytes.Cut(b, []byte("\n"))
		m.raw(line)
		if !more {
			return
		}
		m.str("<br>")
		b = rest
	}
}

func (m *markdownWriter) blocks(parent ast.Node, lists, quotes int) {
	for n := parent.FirstChild(); n != nil; n = n.NextSibling() {
		switch n := n.(type) {
		case *ast.Paragraph, *ast.Heading:
			m.str("<p>")
			m.inlineBlock(n)
			m.str("</p>")
		case *ast.TextBlock:
			m.inlineBlock(n)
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
		case *ast.LinkReferenceDefinition:
		default:
			m.sourceBlock(n)
		}
	}
}

// sourceBlock writes the source of block n, from where n starts to where it
// ends, escaped as one paragraph. After a tab on its line goldmark counts the
// tab's columns into the position of n, so such a line is written whole.
func (m *markdownWriter) sourceBlock(n ast.Node) {
	start := m.start(n)
	if start < 0 {
		return
	}
	if line := bytes.LastIndexByte(m.src[:start], '\n') + 1; bytes.IndexByte(m.src[line:start], '\t') >= 0 {
		start = line
	}
	m.str("<p>")
	m.source(m.src[start:m.blockEnd(n)])
	m.str("</p>")
}

// start returns the offset where block n starts. After a container marker that
// took part of a tab, goldmark counts the tab's remaining columns into the
// position of the block opened next, which then starts at the first byte other
// than a space after that tab, one to three bytes before its position; for an
// empty block that position lies on the next line. The tab lies after the
// last line of the block before n, or on the line of n's parent.
func (m *markdownWriter) start(n ast.Node) int {
	lo := max(n.Pos()-4, 0)
	if s := n.PreviousSibling(); s != nil {
		lo = max(lo, lineEnd(m.src, min(max(m.lastByte(s), 0), len(m.src)))+1)
	} else if a := n.Parent(); a != nil && lo < min(a.Pos(), len(m.src)) {
		lo += bytes.LastIndexByte(m.src[lo:min(a.Pos(), len(m.src))], '\n') + 1
	}
	return m.marker(n, lo)
}

// marker returns the first byte other than a space after a tab at or after lo
// and one to three bytes before the position of block n, or that position.
func (m *markdownWriter) marker(n ast.Node, lo int) int {
	p := min(n.Pos(), len(m.src))
	for t := p - 2; t >= max(p-4, lo); t-- {
		if m.src[t] != '\t' {
			continue
		}
		r := t + 1
		for r < p && m.src[r] == ' ' {
			r++
		}
		if r < p && m.src[r] != '\t' && m.src[r] != '\n' {
			return r
		}
	}
	return p
}

// lastByte returns an offset on the last line of block n, or -1.
func (m *markdownWriter) lastByte(n ast.Node) int {
	last := -1
	for c := n; c != nil && c.Type() == ast.TypeBlock; c = c.LastChild() {
		switch c := c.(type) {
		case *ast.Blockquote, *ast.List, *ast.ListItem:
			last = max(last, m.marker(c, 0))
		case *ast.HTMLBlock:
			last = max(last, c.Pos(), c.ClosureLine.Stop-1)
		default:
			last = max(last, c.Pos())
		}
		if lines := c.Lines(); lines.Len() > 0 {
			last = max(last, lines.At(lines.Len()-1).Stop-1)
		}
	}
	return last
}

// blockEnd returns the offset where block n ends: the end of the line of its
// last content, or of the next line when that is not blank and lies before the
// next block: a closing fence, HTML end line or setext underline.
func (m *markdownWriter) blockEnd(n ast.Node) int {
	last := 0
	for c := n; c != nil && c.Type() == ast.TypeBlock; c = c.LastChild() {
		if lines := c.Lines(); lines.Len() > 0 {
			last = max(last, lines.At(lines.Len()-1).Stop-1)
		} else {
			last = max(last, m.start(c))
		}
	}
	end := lineEnd(m.src, min(last, len(m.src)))
	next := len(m.src)
	for a := n; a != nil; a = a.Parent() {
		if s := a.NextSibling(); s != nil {
			next = min(m.start(s), next)
			break
		}
	}
	if end < next {
		if after := lineEnd(m.src, end+1); after <= next && len(bytes.Trim(m.src[end+1:after], " \t>")) > 0 {
			end = after
		}
	}
	return end
}

func lineEnd(src []byte, i int) int {
	if j := bytes.IndexByte(src[i:], '\n'); j >= 0 {
		return i + j
	}
	return len(src)
}

// inlineBlock writes the inline content of block n.
func (m *markdownWriter) inlineBlock(n ast.Node) {
	m.lines = n.Lines()
	if k := m.lines.Len(); k > 0 {
		m.end = m.lines.At(k - 1).Stop
	}
	m.inlines(n)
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
			if isWebURL(c.Destination) && m.anchor(c.Destination, true, func() { m.inlines(c) }) {
				continue
			}
			m.source(m.src[c.Pos():m.linkEnd(c)])
		case *ast.Image:
			m.source(m.src[c.Pos():m.linkEnd(c)])
		case *ast.AutoLink:
			url := c.URL(m.src)
			if c.AutoLinkType == ast.AutoLinkURL && isWebURL(url) && m.anchor(url, false, func() { m.raw(c.Label(m.src)) }) {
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

// linkEnd returns the offset after link or image n. Its source ends with ')'
// or ']', and none lies between it and what follows it.
func (m *markdownWriter) linkEnd(n ast.Node) int {
	start := n.Pos()
	limit := max(m.following(n), start)
	if i := bytes.LastIndexAny(m.src[start:limit], ")]"); i >= 0 {
		return start + i + 1
	}
	return limit
}

// following returns the offset where the source after inline n starts: that
// of the next sibling of n or of its nearest ancestor with one, of the bracket
// closing the label of the link n is in, or the end of the block.
func (m *markdownWriter) following(n ast.Node) int {
	for {
		if s := n.NextSibling(); s != nil {
			return s.Pos()
		}
		switch p := n.Parent().(type) {
		case *ast.Emphasis:
			n = p
		case *ast.Link:
			return m.labelEnd(p)
		default:
			return m.end
		}
	}
}

// labelEnd returns the offset of the bracket closing the label of link l,
// matching brackets over the block's lines outside escapes and code spans, or
// what follows l when there is none.
func (m *markdownWriter) labelEnd(l *ast.Link) int {
	limit := m.following(l)
	from := l.Pos() + 1
	line := sort.Search(m.lines.Len(), func(i int) bool { return m.lines.At(i).Stop > from })
	if line == m.lines.Len() {
		return limit
	}
	r := text.NewBlockReader(m.src, m.lines)
	r.SetPosition(line, text.NewSegment(from, m.lines.At(line).Stop))
	if _, ok := r.FindClosure('[', ']', text.FindClosureOptions{Nesting: true, Newline: true, CodeSpan: true, Advance: true}); !ok {
		return limit
	}
	_, pos := r.Position()
	return min(pos.Start-1, limit)
}

// anchor writes a link to dest around label and reports true, or writes
// nothing and reports false when dest passes what is left for link targets.
func (m *markdownWriter) anchor(dest []byte, resolve bool, label func()) bool {
	if hrefEscape*len(dest) > m.hrefs {
		return false
	}
	m.hrefs -= hrefEscape * len(dest)
	m.str(`<a href="` + html.EscapeString(string(util.URLEscape(dest, resolve))) + `">`)
	label()
	m.str("</a>")
	return true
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
