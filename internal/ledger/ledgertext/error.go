package ledgertext

import (
	"fmt"
	"strconv"
	"strings"
)

// Problem is the kind of defect an Error reports.
type Problem int

// The problems a check reports. The zero Problem is invalid.
const (
	TooLong Problem = iota + 1
	TooManyItems
	NotOneLine
	NotOneParagraph
	NotAllowed
	WebLinkOnly
	ReadAsMarkup
)

// String returns the stable name of the problem.
func (p Problem) String() string {
	switch p {
	case TooLong:
		return "TooLong"
	case TooManyItems:
		return "TooManyItems"
	case NotOneLine:
		return "NotOneLine"
	case NotOneParagraph:
		return "NotOneParagraph"
	case NotAllowed:
		return "NotAllowed"
	case WebLinkOnly:
		return "WebLinkOnly"
	case ReadAsMarkup:
		return "ReadAsMarkup"
	default:
		return "Problem(" + strconv.Itoa(int(p)) + ")"
	}
}

// Error reports the first problem found in a field.
//
// Line is 1-based inside the value and 0 when the problem concerns the whole
// value. Part names the place ("paragraph 2", "item 3 of list 1",
// "code block 1", "list 2"), empty for the whole value. Element names a
// forbidden element. Got and Limit carry the counts of TooLong and
// TooManyItems.
type Error struct {
	Field   string
	Line    int
	Part    string
	Problem Problem
	Got     int
	Limit   int
	Element string
}

// Error returns a message that starts with the field.
func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString(e.Field)
	b.WriteString(": ")
	if e.Part != "" {
		b.WriteString(e.Part)
		if e.Line > 0 {
			fmt.Fprintf(&b, " (line %d)", e.Line)
		}
		b.WriteString(" ")
	} else if e.Line > 0 {
		fmt.Fprintf(&b, "line %d ", e.Line)
	}
	switch e.Problem {
	case TooLong:
		if e.Part == "" && e.Line == 0 {
			fmt.Fprintf(&b, "%s characters, at most %s", group(e.Got), group(e.Limit))
		} else {
			fmt.Fprintf(&b, "is %s characters, at most %s", group(e.Got), group(e.Limit))
		}
	case TooManyItems:
		fmt.Fprintf(&b, "has %s items, at most %s", group(e.Got), group(e.Limit))
	case NotOneLine:
		b.WriteString("must be one line without line breaks")
	case NotOneParagraph:
		b.WriteString("must be exactly one paragraph")
	case NotAllowed:
		fmt.Fprintf(&b, "has a %s, which is not allowed", e.Element)
	case WebLinkOnly:
		fmt.Fprintf(&b, "has a %s that is not an http or https link; write a path in inline code", e.Element)
	case ReadAsMarkup:
		fmt.Fprintf(&b, "is read as a %s; put a backslash before its first character to keep it as text", e.Element)
	default:
		fmt.Fprintf(&b, "is invalid (%s)", e.Problem)
	}
	return b.String()
}

// group formats n with a comma between thousands.
func group(n int) string {
	s := strconv.Itoa(n)
	neg := strings.HasPrefix(s, "-")
	if neg {
		s = s[1:]
	}
	var b strings.Builder
	for i, r := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(r)
	}
	if neg {
		return "-" + b.String()
	}
	return b.String()
}
