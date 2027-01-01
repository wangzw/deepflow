package ledgertext

import (
	"fmt"
	"strings"

	"github.com/yuin/goldmark/ast"
)

// Check reports the first problem in src, a value of the field named field, or
// nil when src is blank or valid. The returned error is a *Error.
func (s Spec) Check(field, src string) error {
	if err := s.checkLength(field, src); err != nil {
		return err
	}
	if isBlank(src) {
		return nil
	}
	switch s.kind {
	case Plain:
		return checkPlain(field, src)
	case Inline:
		return checkInline(field, src)
	default:
		return checkBlock(field, src)
	}
}

func checkPlain(field, src string) error {
	if strings.ContainsAny(src, "\r\n") {
		return &Error{Field: field, Line: 1, Problem: NotOneLine}
	}
	return nil
}

// forbidden returns the name of the forbidden element n is, or "" when n is
// allowed, and the problem to report for it.
func forbidden(n ast.Node, source []byte) (string, Problem) {
	switch n := n.(type) {
	case *ast.Heading:
		return "heading", NotAllowed
	case *ast.ThematicBreak:
		return "thematic break", NotAllowed
	case *ast.LinkReferenceDefinition:
		return "link reference definition", NotAllowed
	case *ast.Image:
		return "image", NotAllowed
	case *ast.Link:
		if !isWebURL(n.Destination) {
			return "link", WebLinkOnly
		}
	case *ast.AutoLink:
		if n.AutoLinkType != ast.AutoLinkURL || !isWebURL(n.Label(source)) {
			return "link", WebLinkOnly
		}
	}
	return "", 0
}

func checkInline(field, src string) error {
	if strings.ContainsAny(src, "\r\n") {
		return &Error{Field: field, Line: 1, Problem: NotOneLine}
	}
	source := []byte(src)
	first := parse(source).FirstChild()
	if first == nil {
		return nil
	}
	switch first.Kind() {
	case ast.KindParagraph, ast.KindHTMLBlock:
	default:
		return &Error{Field: field, Line: 1, Problem: ReadAsMarkup, Element: readAs(first), Escaped: escape(src, first)}
	}
	if first.NextSibling() != nil {
		return &Error{Field: field, Line: 1, Problem: NotOneParagraph}
	}
	var err error
	_ = ast.Walk(first, func(n ast.Node, entering bool) (ast.WalkStatus, error) {
		if element, problem := forbidden(n, source); entering && element != "" {
			err = &Error{Field: field, Line: 1, Problem: problem, Element: element}
			return ast.WalkStop, nil
		}
		return ast.WalkContinue, nil
	})
	return err
}

// readAs names what CommonMark made of text the writer meant as a sentence.
func readAs(n ast.Node) string {
	switch n.Kind() {
	case ast.KindList:
		return "list"
	case ast.KindBlockquote:
		return "quote"
	case ast.KindCodeBlock:
		return "indented code block"
	case ast.KindFencedCodeBlock:
		return "fenced code block"
	case ast.KindHeading:
		return "heading"
	case ast.KindThematicBreak:
		return "thematic break"
	case ast.KindLinkReferenceDefinition:
		return "link reference definition"
	default:
		return strings.ToLower(n.Kind().String())
	}
}

// escape returns src, a one-line value read as the block n, with a backslash
// before the marker that made it so: before the delimiter of an ordered list,
// because a backslash before a digit stays in the text, and before the first
// character otherwise. It returns "" for an indented code block.
func escape(src string, n ast.Node) string {
	if n.Kind() == ast.KindCodeBlock {
		return ""
	}
	at := len(src) - len(strings.TrimLeft(src, " \t"))
	if l, ok := n.(*ast.List); ok && l.IsOrdered() {
		if i := strings.IndexByte(src[at:], l.Marker); i >= 0 {
			at += i
		}
	}
	return src[:at] + `\` + src[at:]
}

type openList struct {
	number int
	items  int
}

// blockChecker walks the parse tree of a block field in document order and
// stops at the first problem.
type blockChecker struct {
	field      string
	source     []byte
	paragraphs int
	lists      int
	codeBlocks int
	quoteDepth int
	open       []openList
}

func checkBlock(field, src string) error {
	c := &blockChecker{field: field, source: loneCRToLF(src)}
	return ast.Walk(parse(c.source), c.visit)
}

func (c *blockChecker) visit(n ast.Node, entering bool) (ast.WalkStatus, error) {
	if !entering {
		switch n.Kind() {
		case ast.KindList:
			c.open = c.open[:len(c.open)-1]
		case ast.KindBlockquote:
			c.quoteDepth--
		}
		return ast.WalkContinue, nil
	}
	if err := c.enter(n); err != nil {
		return ast.WalkStop, err
	}
	return ast.WalkContinue, nil
}

func (c *blockChecker) notAllowed(n ast.Node, element string, problem Problem) error {
	return &Error{Field: c.field, Line: lineOf(c.source, n), Problem: problem, Element: element}
}

func (c *blockChecker) tooLong(n ast.Node, part string, length, limit int) error {
	if length <= limit {
		return nil
	}
	return &Error{Field: c.field, Line: lineOf(c.source, n), Part: part, Problem: TooLong, Got: length, Limit: limit}
}

func (c *blockChecker) enter(n ast.Node) error {
	if element, problem := forbidden(n, c.source); element != "" {
		return c.notAllowed(n, element, problem)
	}
	switch n.Kind() {
	case ast.KindBlockquote:
		c.quoteDepth++
		if c.quoteDepth > 1 {
			return c.notAllowed(n, "nested blockquote", NotAllowed)
		}
	case ast.KindList:
		c.lists++
		c.open = append(c.open, openList{number: c.lists})
		if len(c.open) > MaxListDepth {
			return c.notAllowed(n, "third-level list", NotAllowed)
		}
		if n.ChildCount() > MaxListItems {
			return &Error{Field: c.field, Line: lineOf(c.source, n), Part: fmt.Sprintf("list %d", c.lists), Problem: TooManyItems, Got: n.ChildCount(), Limit: MaxListItems}
		}
	case ast.KindListItem:
		list := &c.open[len(c.open)-1]
		list.items++
		return c.tooLong(n, fmt.Sprintf("item %d of list %d", list.items, list.number), itemLength(n, c.source), MaxListItem)
	case ast.KindParagraph, ast.KindTextBlock, ast.KindHTMLBlock:
		if p := n.Parent(); p != nil && p.Kind() == ast.KindListItem {
			return nil
		}
		c.paragraphs++
		return c.tooLong(n, fmt.Sprintf("paragraph %d", c.paragraphs), blockLength(n, c.source), MaxParagraph)
	case ast.KindCodeBlock, ast.KindFencedCodeBlock:
		c.codeBlocks++
		return c.tooLong(n, fmt.Sprintf("code block %d", c.codeBlocks), linesLength(n.Lines(), c.source), MaxCodeBlock)
	}
	return nil
}
