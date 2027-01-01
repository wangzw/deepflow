package rest

import (
	"strings"
	"testing"
)

func TestTokenPatterns(t *testing.T) {
	body := strings.Repeat("a1B2", 9)
	matching := []string{
		"ghp_" + body, "gho_" + body, "ghu_" + body, "ghs_" + body, "ghr_" + body,
		"github_pat_" + strings.Repeat("Ab1_", 20),
	}
	notMatching := []string{
		"0123456789abcdef0123456789abcdef01234567",
		"ghp_short",
		"github_pat_short",
		"ghx_" + body,
		"plain text",
	}
	for _, s := range matching {
		if !matchesAny(s) {
			t.Errorf("pattern set does not match a %s... token", s[:4])
		}
	}
	for _, s := range notMatching {
		if matchesAny(s) {
			t.Errorf("pattern set matches %q", s)
		}
	}
	a, b := TokenPatterns(), TokenPatterns()
	if len(a) == 0 || &a[0] == &b[0] || a[0] == b[0] {
		t.Error("TokenPatterns does not return fresh values on every call")
	}
}

func matchesAny(s string) bool {
	for _, p := range TokenPatterns() {
		if p.MatchString(s) {
			return true
		}
	}
	return false
}

func TestRedact(t *testing.T) {
	body := strings.Repeat("a1B2", 9)
	ghp := "ghp_" + body
	tests := []struct {
		name   string
		text   string
		tokens []string
		want   string
	}{
		{"unchanged", "no tokens here", nil, "no tokens here"},
		{"commit id kept", "at 0123456789abcdef0123456789abcdef01234567", nil, "at 0123456789abcdef0123456789abcdef01234567"},
		{"short prefix kept", "ghp_short", nil, "ghp_short"},
		{"pattern", "bad " + ghp + " end", nil, "bad [redacted] end"},
		{"literal", "bad secret end secret", []string{"secret"}, "bad [redacted] end [redacted]"},
		{"empty ignored", "keep", []string{"", ""}, "keep"},
		{"longest first", "x abcdef y", []string{"abc", "abcdef"}, "x [redacted] y"},
		{"both", "t1 " + ghp + " t2 literal", []string{"literal"}, "t1 [redacted] t2 [redacted]"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Redact(tt.text, tt.tokens...); got != tt.want {
				t.Errorf("Redact = %q, want %q", got, tt.want)
			}
		})
	}
}
