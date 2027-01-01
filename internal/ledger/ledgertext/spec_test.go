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

func TestLimitsTable(t *testing.T) {
	if len(catalogue) != 11 {
		t.Fatalf("catalogue has %d specs, want 11", len(catalogue))
	}
	for _, c := range catalogue {
		t.Run(c.name, func(t *testing.T) {
			if got := c.spec.Max(); got != c.max {
				t.Fatalf("Max() = %d, want %d", got, c.max)
			}
			if c.max == 0 {
				if err := c.spec.checkLength("f", strings.Repeat("x", 5000)); err != nil {
					t.Fatalf("no total limit, got %v", err)
				}
				return
			}
			for _, ch := range []string{"x", "字"} {
				if err := c.spec.checkLength("f", strings.Repeat(ch, c.max)); err != nil {
					t.Fatalf("%d x %q: %v", c.max, ch, err)
				}
				err := c.spec.checkLength("f", strings.Repeat(ch, c.max+1))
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

func TestBlankIsUnwritten(t *testing.T) {
	for _, c := range catalogue {
		for _, blank := range []string{"", "   ", "\t\t", "\n\n", " \t\r\n "} {
			if err := c.spec.checkLength("f", blank); err != nil {
				t.Errorf("%s %q: %v", c.name, blank, err)
			}
		}
		if c.max > 0 {
			long := strings.Repeat(" ", c.max+50)
			if err := c.spec.checkLength("f", long); err != nil {
				t.Errorf("%s long blank: %v", c.name, err)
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

func TestErrorText(t *testing.T) {
	tests := []struct {
		err  *Error
		want string
	}{
		{&Error{Field: "context", Problem: TooLong, Got: 1501, Limit: 1500}, "context: 1,501 characters, at most 1,500"},
		{&Error{Field: "context", Line: 3, Part: "paragraph 2", Problem: TooLong, Got: 401, Limit: 400}, "context: paragraph 2 (line 3) is 401 characters, at most 400"},
		{&Error{Field: "issues[0]", Line: 1, Part: "list 1", Problem: TooManyItems, Got: 11, Limit: 10}, "issues[0]: list 1 (line 1) has 11 items, at most 10"},
		{&Error{Field: "title", Problem: NotOneLine}, "title: must be one line without line breaks"},
		{&Error{Field: "reason", Line: 1, Problem: NotAllowed, Element: "heading"}, "reason: line 1 has a heading, which is not allowed"},
	}
	for _, tt := range tests {
		if got := tt.err.Error(); got != tt.want {
			t.Errorf("got %q, want %q", got, tt.want)
		}
		if !strings.HasPrefix(tt.err.Error(), tt.err.Field+":") {
			t.Errorf("message does not start with the field: %q", tt.err.Error())
		}
		var target *Error
		if !errors.As(fmt.Errorf("wrap: %w", tt.err), &target) || target != tt.err {
			t.Errorf("errors.As failed through %%w for %q", tt.want)
		}
	}
	names := map[Problem]string{TooLong: "TooLong", TooManyItems: "TooManyItems", NotOneLine: "NotOneLine", NotOneParagraph: "NotOneParagraph", NotAllowed: "NotAllowed", WebLinkOnly: "WebLinkOnly"}
	for p, n := range names {
		if p.String() != n {
			t.Errorf("Problem %d String() = %q, want %q", int(p), p.String(), n)
		}
	}
}
