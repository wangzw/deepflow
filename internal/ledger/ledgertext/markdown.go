package ledgertext

import (
	"bytes"
	"unicode/utf8"

	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/text"
)

// markdown is the CommonMark core parser; no extension is enabled.
var markdown = goldmark.New()

func parse(source []byte) ast.Node {
	return markdown.Parser().Parse(text.NewReader(source))
}

// isWebURL reports whether dest starts with http:// or https://, in any letter
// case, and has something after the scheme.
func isWebURL(dest []byte) bool {
	for _, scheme := range []string{"http://", "https://"} {
		if len(dest) > len(scheme) && bytes.EqualFold(dest[:len(scheme)], []byte(scheme)) {
			return true
		}
	}
	return false
}

func trimEOL(line []byte) []byte {
	return bytes.TrimRight(line, "\r\n")
}

// lineOf returns the 1-based line of n in source; line ends are LF, CRLF or a lone CR.
func lineOf(source []byte, n ast.Node) int {
	pos := 0
	for m := n; m != nil; m = m.Parent() {
		if p := m.Pos(); p >= 0 {
			pos = p
			break
		}
	}
	head := source[:min(pos, len(source))]
	return 1 + bytes.Count(head, []byte("\n")) + bytes.Count(head, []byte("\r")) - bytes.Count(head, []byte("\r\n"))
}

func linesLength(lines *text.Segments, source []byte) int {
	total := 0
	for i := range lines.Len() {
		line := lines.At(i)
		total += utf8.RuneCount(trimEOL(line.Value(source)))
	}
	return total
}

// blockLength is the character count of a paragraph, text block or HTML block.
func blockLength(n ast.Node, source []byte) int {
	h, ok := n.(*ast.HTMLBlock)
	if !ok {
		return linesLength(n.Lines(), source)
	}
	total := linesLength(h.Lines(), source)
	if h.HasClosure() {
		total += utf8.RuneCount(trimEOL(h.ClosureLine.Value(source)))
	}
	return total
}

// itemLength is the sum of the paragraphs directly in a list item.
func itemLength(item ast.Node, source []byte) int {
	total := 0
	for c := item.FirstChild(); c != nil; c = c.NextSibling() {
		switch c.Kind() {
		case ast.KindParagraph, ast.KindTextBlock, ast.KindHTMLBlock:
			total += blockLength(c, source)
		}
	}
	return total
}

// loneCRToLF returns src as bytes with every CR not followed by LF replaced by
// LF, because the parser ends a line only at LF or CRLF. Offsets are unchanged.
func loneCRToLF(src string) []byte {
	b := []byte(src)
	for i, c := range b {
		if c == '\r' && (i+1 == len(b) || b[i+1] != '\n') {
			b[i] = '\n'
		}
	}
	return b
}
