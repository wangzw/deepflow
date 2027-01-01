package ledgertext_test

import (
	"slices"
	"strings"
	"testing"
	"unicode"

	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertext"
)

// TestTextProblemsMatchLedger checks that ledger.TextProblem has exactly one
// value per Problem, in the same order, each the kebab-case of the problem's
// name.
func TestTextProblemsMatchLedger(t *testing.T) {
	var want []ledger.TextProblem
	for p := ledgertext.Problem(1); !strings.HasPrefix(p.String(), "Problem("); p++ {
		want = append(want, ledger.TextProblem(kebab(p.String())))
	}
	if len(want) == 0 {
		t.Fatal("ledgertext reports no problems")
	}
	if got := ledger.TextProblem("").Values(); !slices.Equal(got, want) {
		t.Errorf("ledger.TextProblem values = %q, want %q", got, want)
	}
}

func kebab(name string) string {
	var b strings.Builder
	for i, r := range name {
		if unicode.IsUpper(r) {
			if i > 0 {
				b.WriteByte('-')
			}
			r = unicode.ToLower(r)
		}
		b.WriteRune(r)
	}
	return b.String()
}
