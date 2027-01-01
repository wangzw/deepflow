package runtoken

import (
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/log"
)

// TestRedactionMasksTokens checks that the rule masks every token in a value
// and keeps the rest of the text, including a "dfr_" that starts no token.
func TestRedactionMasksTokens(t *testing.T) {
	a, b := issue(t).Reveal(), issue(t).Reveal()
	const m = log.MaskedText
	cases := []struct {
		name, value, want string
	}{
		{"one token", "token " + a + " issued", "token " + m + " issued"},
		{"two tokens", "a=" + a + ", b=" + b, "a=" + m + ", b=" + m},
		{"authorization header", "Authorization: DeepflowRun " + a, "Authorization: DeepflowRun " + m},
		{"url query", "https://example.test/otel?token=" + a + "&x=1", "https://example.test/otel?token=" + m + "&x=1"},
		{"whole value", a, m},
		{"truncated token", "cut " + a[:20], "cut " + m},
		{"prefix alone", "a run token starts with dfr_", "a run token starts with dfr_"},
		{"prefix before a space", "the prefix dfr_ marks a token", "the prefix dfr_ marks a token"},
		{"prefix before punctuation", "dfr_. dfr_, dfr_=", "dfr_. dfr_, dfr_="},
		{"no prefix", "plain text without tokens", "plain text without tokens"},
	}
	for _, c := range cases {
		got := log.RedactWith(c.value, matchTokens)
		if got != c.want {
			t.Errorf("%s: the masked value differs from the expected one", c.name)
		}
		if strings.Contains(got, a) || strings.Contains(got, b) {
			t.Errorf("%s: a token survives masking", c.name)
		}
	}
}

type recordedPattern struct {
	name  string
	match log.Matcher
}

type recordingRedaction struct {
	keys     []string
	patterns []recordedPattern
}

func (r *recordingRedaction) AddKeys(keys ...string) { r.keys = append(r.keys, keys...) }

func (r *recordingRedaction) AddPattern(name string, match log.Matcher) {
	r.patterns = append(r.patterns, recordedPattern{name: name, match: match})
}

// TestRegisterRedaction checks that RegisterRedaction registers exactly one
// named value-shape rule that masks a token, and no key rule.
func TestRegisterRedaction(t *testing.T) {
	var r recordingRedaction
	RegisterRedaction(&r)
	if len(r.keys) != 0 {
		t.Errorf("AddKeys got %q, want no key", r.keys)
	}
	if len(r.patterns) != 1 {
		t.Fatalf("AddPattern called %d times, want 1", len(r.patterns))
	}
	p := r.patterns[0]
	if p.name == "" || p.match == nil {
		t.Fatalf("pattern name %q, matcher nil %t: want a name and a matcher", p.name, p.match == nil)
	}
	tok := issue(t).Reveal()
	if got := log.RedactWith("run "+tok, p.match); got != "run "+log.MaskedText {
		t.Error("the registered matcher does not mask a token")
	}
}
