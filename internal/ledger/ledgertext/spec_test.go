package ledgertext

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

var catalogue = []struct {
	name string
	spec Spec
	kind Kind
	max  int
}{
	{"PendingContext", PendingContext, Block, 1500},
	{"PendingRecommendation", PendingRecommendation, Block, 600},
	{"DecisionChoice", DecisionChoice, Block, 1000},
	{"DecisionReason", DecisionReason, Block, 800},
	{"ReturnIssue", ReturnIssue, Block, 0},
	{"Question", Question, Inline, 200},
	{"Option", Option, Inline, 120},
	{"Undo", Undo, Inline, 200},
	{"Reason", Reason, Inline, 200},
	{"CorrectionReason", CorrectionReason, Inline, 300},
	{"Title", Title, Plain, 80},
}

// valueOf returns a valid value of n characters, built of ch, for a field of the class:
// one line for inline and plain; for block, paragraphs that take 100 characters
// each with their line ends, so n must then be a multiple of 100.
func valueOf(kind Kind, ch string, n int) string {
	if kind != Block {
		return strings.Repeat(ch, n)
	}
	return strings.Repeat(strings.Repeat(ch, 98)+"\n\n", n/100)
}

// TestLimitsTable checks the total limit of every spec through Check: a value at
// the limit passes and one more character fails on the whole value.
func TestLimitsTable(t *testing.T) {
	if len(catalogue) != 11 {
		t.Fatalf("catalogue has %d specs, want 11", len(catalogue))
	}
	for _, c := range catalogue {
		t.Run(c.name, func(t *testing.T) {
			if got := c.spec.Max(); got != c.max {
				t.Fatalf("Max() = %d, want %d", got, c.max)
			}
			if c.kind == Block && c.max%100 != 0 {
				t.Fatalf("block limit %d is not a multiple of 100", c.max)
			}
			if c.max == 0 {
				if err := c.spec.Check("f", valueOf(c.kind, "x", 5000)); err != nil {
					t.Fatalf("no total limit, got %v", err)
				}
				return
			}
			for _, ch := range []string{"x", "字"} {
				full := valueOf(c.kind, ch, c.max)
				if err := c.spec.Check("f", full); err != nil {
					t.Fatalf("%d x %q: %v", c.max, ch, err)
				}
				err := c.spec.Check("f", full+ch)
				var e *Error
				if !errors.As(err, &e) {
					t.Fatalf("%d x %q: got %v, want *Error", c.max+1, ch, err)
				}
				if e.Problem != TooLong || e.Got != c.max+1 || e.Limit != c.max || e.Line != 0 || e.Part != "" || e.Field != "f" {
					t.Fatalf("unexpected error %+v", *e)
				}
			}
		})
	}
}

func TestCatalogueClasses(t *testing.T) {
	for _, c := range catalogue {
		if got := c.spec.Kind(); got != c.kind {
			t.Errorf("%s: Kind() = %v, want %v", c.name, got, c.kind)
		}
	}
	if (Spec{}).Kind() == Block || (Spec{}).Kind() == Inline || (Spec{}).Kind() == Plain {
		t.Error("zero Spec has a valid kind")
	}
}

// TestBlankIsUnwritten checks that Check accepts white space alone in every
// field, line ends included and longer than any limit.
func TestBlankIsUnwritten(t *testing.T) {
	long := strings.Repeat(" \t\n", 600)
	for _, c := range catalogue {
		if len(long) <= c.max {
			t.Fatalf("%s: long blank of %d characters is within the limit", c.name, len(long))
		}
		for _, blank := range []string{"", "   ", "\t\t", "\n\n", " \t\r\n ", long} {
			if err := c.spec.Check("f", blank); err != nil {
				t.Errorf("%s %q: %v", c.name, blank, err)
			}
		}
	}
}

func TestCountsCharacters(t *testing.T) {
	// 80 Chinese characters are 240 bytes.
	if err := Title.checkLength("f", strings.Repeat("标", 80)); err != nil {
		t.Fatalf("bytes counted instead of characters: %v", err)
	}
	// Line ends count like any other character.
	if err := Option.checkLength("f", strings.Repeat("a", 119)+"\n"); err != nil {
		t.Fatalf("120 characters with a line end: %v", err)
	}
	if err := Option.checkLength("f", strings.Repeat("a", 120)+"\n"); err == nil {
		t.Fatal("121 characters with a line end passed")
	}
}

// TestErrorText checks the message Check returns for each kind of problem, that
// it starts with the field, and that the error is found by errors.As through wrapping.
func TestErrorText(t *testing.T) {
	tests := []struct {
		spec       Spec
		field, src string
		want       string
	}{
		{PendingContext, "context", strings.Repeat("a", 1501), "context: 1,501 characters, at most 1,500"},
		{PendingContext, "context", "a\n\n" + strings.Repeat("a", 401), "context: paragraph 2 (line 3) is 401 characters, at most 400"},
		{ReturnIssue, "issues[0]", strings.Repeat("- a\n", 11), "issues[0]: list 1 (line 1) has 11 items, at most 10"},
		{Title, "title", "a\nb", "title: line 1 ends with a line break; the value must be one line"},
		{PendingContext, "context", "a\n\n# h", "context: line 3 has a heading, which is not allowed"},
		{PendingContext, "context", "![a](https://x.example/a.png)", "context: line 1 has an image, which is not allowed"},
		{Reason, "reason", "[a](mailto:a@b.c)", "reason: line 1 has a link that is not an http or https link; write a path in inline code"},
		{Reason, "reason", "1. a", `reason: line 1 is read as a list; write "1\. a" to keep it as text`},
		{Reason, "reason", "    a", "reason: line 1 is read as an indented code block; remove the leading spaces or tab to keep it as text"},
	}
	for _, tt := range tests {
		err := tt.spec.Check(tt.field, tt.src)
		var e *Error
		if !errors.As(err, &e) {
			t.Fatalf("Check(%q) = %v, want *Error", tt.src, err)
		}
		if got := e.Error(); got != tt.want {
			t.Errorf("got %q, want %q", got, tt.want)
		}
		if !strings.HasPrefix(e.Error(), tt.field+":") {
			t.Errorf("message does not start with the field: %q", e.Error())
		}
		var target *Error
		if !errors.As(fmt.Errorf("wrap: %w", err), &target) || target != e {
			t.Errorf("errors.As failed through %%w for %q", tt.want)
		}
	}
	names := map[Problem]string{TooLong: "TooLong", TooManyItems: "TooManyItems", NotOneLine: "NotOneLine", NotOneParagraph: "NotOneParagraph", NotAllowed: "NotAllowed", WebLinkOnly: "WebLinkOnly", ReadAsMarkup: "ReadAsMarkup"}
	for p, n := range names {
		if p.String() != n {
			t.Errorf("Problem %d String() = %q, want %q", int(p), p.String(), n)
		}
	}
}
