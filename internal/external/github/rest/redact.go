package rest

import (
	"regexp"
	"sort"
	"strings"
)

const redacted = "[redacted]"

// TokenPatterns returns newly compiled patterns for the token formats GitHub documents.
func TokenPatterns() []*regexp.Regexp {
	return []*regexp.Regexp{
		regexp.MustCompile(`gh[pousr]_[A-Za-z0-9]{36,255}`),
		regexp.MustCompile(`github_pat_[A-Za-z0-9_]{22,255}`),
	}
}

// Redact replaces every non-empty literal token, longest first, and every
// TokenPatterns match in text with "[redacted]".
func Redact(text string, tokens ...string) string {
	literals := make([]string, 0, len(tokens))
	for _, t := range tokens {
		if t != "" {
			literals = append(literals, t)
		}
	}
	sort.SliceStable(literals, func(i, j int) bool { return len(literals[i]) > len(literals[j]) })
	for _, t := range literals {
		text = strings.ReplaceAll(text, t, redacted)
	}
	for _, p := range TokenPatterns() {
		text = p.ReplaceAllString(text, redacted)
	}
	return text
}
