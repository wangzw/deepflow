package ledgertext

import (
	"strings"
	"testing"
)

func TestBlockAllowed(t *testing.T) {
	cases := map[string]string{
		"paragraphs":      "first paragraph\n\nsecond paragraph",
		"unordered list":  "- a\n- b\n- c",
		"ordered from 7":  "7. a\n8. b",
		"two level list":  "- a\n  - b\n- c",
		"quote":           "> quoted text",
		"quote with list": "> - a\n> - b",
		"quote with code": "> ```\n> code\n> ```",
		"fenced info":     "```go\nfmt.Println()\n```",
		"indented code":   "text\n\n    code line\n",
		"emphasis":        "*a* and **b** and `c`",
		"web link":        "see [x](https://example.com) and <http://example.com>",
		"raw html":        "Vec<T> and <type>\n\n<div>\nblock\n</div>",
		"bare url, email": "see https://example.com/a\n\n- write to a@b.c",
		"chinese":         "中文段落，带标点。",
	}
	for name, src := range cases {
		if err := PendingContext.Check("f", src); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestBlockRejected(t *testing.T) {
	cases := []struct {
		name    string
		src     string
		element string
		problem Problem
	}{
		{"atx heading", "# h", "heading", NotAllowed},
		{"setext heading", "h\n===", "heading", NotAllowed},
		{"thematic break", "a\n\n---\n\nb", "thematic break", NotAllowed},
		{"definition", "[a]: https://example.com", "link reference definition", NotAllowed},
		{"image", "![a](https://example.com/a.png)", "image", NotAllowed},
		{"mailto link", "[a](mailto:x@y.z)", "link", WebLinkOnly},
		{"nested quote", "> a\n>\n> > b", "nested blockquote", NotAllowed},
	}
	for _, c := range cases {
		e := checkErr(t, PendingContext, c.src)
		if e.Element != c.element || e.Problem != c.problem || e.Line == 0 {
			t.Errorf("%s: got element %q problem %v line %d, want %q %v", c.name, e.Element, e.Problem, e.Line, c.element, c.problem)
		}
	}
}

func TestListDepth(t *testing.T) {
	if err := PendingContext.Check("f", "- a\n  - b"); err != nil {
		t.Errorf("two levels: %v", err)
	}
	e := checkErr(t, PendingContext, "- a\n  - b\n    - c")
	if e.Element != "third-level list" || e.Problem != NotAllowed || e.Line != 3 {
		t.Errorf("three levels: got %+v", e)
	}
}

// TestBlockPartLimits checks that each part of a block field passes at its limit
// and fails one over, with the part and line reported, whatever the line ends.
func TestBlockPartLimits(t *testing.T) {
	x := func(n int) string { return strings.Repeat("x", n) }
	ok := []string{
		x(400),
		strings.Repeat(x(100)+"\n", 3) + x(100),
		strings.Repeat(x(100)+"\r\n", 3) + x(100),
		strings.Repeat(x(100)+"\r", 3) + x(100),
		"> " + x(400),
		"- " + x(150) + "\n\n  " + x(150),
		"- " + x(300),
		strings.Repeat("- a\n", 10),
		"```\n" + x(400) + "\n```",
		"中" + x(399),
	}
	for i, src := range ok {
		if err := ReturnIssue.Check("f", src); err != nil {
			t.Errorf("ok case %d: %v", i, err)
		}
	}
	bad := []struct {
		name    string
		src     string
		part    string
		line    int
		got     int
		limit   int
		problem Problem
	}{
		{"paragraph", x(401), "paragraph 1", 1, 401, 400, TooLong},
		{"second paragraph", "a\n\n" + x(401), "paragraph 2", 3, 401, 400, TooLong},
		{"lines summed", strings.Repeat(x(100)+"\n", 4) + "y", "paragraph 1", 1, 401, 400, TooLong},
		{"lines summed CRLF", strings.Repeat(x(100)+"\r\n", 3) + x(100) + "y", "paragraph 1", 1, 401, 400, TooLong},
		{"lines summed CR", strings.Repeat(x(100)+"\r", 3) + x(100) + "y", "paragraph 1", 1, 401, 400, TooLong},
		{"quoted", "> " + x(401), "paragraph 1", 1, 401, 400, TooLong},
		{"item two paragraphs", "- " + x(150) + "\n\n  " + x(151), "item 1 of list 1", 1, 301, 300, TooLong},
		{"item", "- ok\n- " + x(301), "item 2 of list 1", 2, 301, 300, TooLong},
		{"items", strings.Repeat("- a\n", 11), "list 1", 1, 11, 10, TooManyItems},
		{"code block", "```\n" + x(401) + "\n```", "code block 1", 1, 401, 400, TooLong},
		{"indented code", "    " + x(401), "code block 1", 1, 401, 400, TooLong},
	}
	for _, c := range bad {
		e := checkErr(t, ReturnIssue, c.src)
		if e.Part != c.part || e.Line != c.line || e.Got != c.got || e.Limit != c.limit || e.Problem != c.problem {
			t.Errorf("%s: got %+v, want part %q line %d got %d limit %d %v", c.name, e, c.part, c.line, c.got, c.limit, c.problem)
		}
	}
}

func TestReturnIssueNoTotalLimit(t *testing.T) {
	src := strings.Repeat(strings.Repeat("y", 100)+"\n\n", 50)
	if len(src) < 5000 {
		t.Fatalf("value too short: %d", len(src))
	}
	if err := ReturnIssue.Check("f", src); err != nil {
		t.Errorf("long value of short paragraphs: %v", err)
	}
	e := checkErr(t, ReturnIssue, strings.Repeat("y", 401))
	if e.Problem != TooLong || e.Part != "paragraph 1" {
		t.Errorf("long paragraph: got %+v", e)
	}
}

func TestBlockFirstProblemWins(t *testing.T) {
	e := checkErr(t, PendingContext, "a\n\n# heading\n\n![i](https://x.y/z.png)")
	if e.Element != "heading" {
		t.Errorf("got %+v, want heading first", e)
	}
	e = checkErr(t, PendingContext, "![i](https://x.y/z.png)\n\n# heading")
	if e.Element != "image" {
		t.Errorf("got %+v, want image first", e)
	}
	e = checkErr(t, DecisionReason, "# heading\n\n"+strings.Repeat("a", 800))
	if e.Problem != TooLong || e.Part != "" || e.Line != 0 || e.Got != 811 {
		t.Errorf("whole-value overrun: got %+v", e)
	}
}

func TestBlockPositions(t *testing.T) {
	for _, eol := range []string{"\n", "\r\n", "\r"} {
		src := strings.Join([]string{"a", "", "b", "", "# h"}, eol)
		e := checkErr(t, PendingContext, src)
		if e.Line != 5 || e.Element != "heading" {
			t.Errorf("%q: got %+v, want heading on line 5", eol, e)
		}
		src = strings.Join([]string{"a", "", "b", "", strings.Repeat("z", 401)}, eol)
		e = checkErr(t, ReturnIssue, src)
		if e.Line != 5 || e.Part != "paragraph 3" {
			t.Errorf("%q: got %+v, want paragraph 3 on line 5", eol, e)
		}
	}
	e := checkErr(t, ReturnIssue, "a\n\n"+strings.Repeat("z", 401))
	if msg := e.Error(); !strings.HasPrefix(msg, "f: paragraph 2 (line 3) is 401 characters, at most 400") {
		t.Errorf("message %q", msg)
	}
}
