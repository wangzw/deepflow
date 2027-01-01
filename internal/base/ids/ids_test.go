package ids_test

import (
	"errors"
	"strings"
	"testing"
	"unicode"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func checkNew[T ids.ID](t *testing.T, name string) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		seen := map[T]bool{}
		for range 100 {
			id := ids.New[T]()
			if seen[id] {
				t.Fatalf("duplicate identifier %q", id)
			}
			seen[id] = true
			if _, err := ids.Parse[T](string(id)); err != nil {
				t.Fatalf("New returned %q that Parse rejects: %v", id, err)
			}
			if len(id) != 36 || id != T(strings.ToLower(string(id))) {
				t.Fatalf("not canonical: %q", id)
			}
		}
	})
}

func TestNewReturnsCanonicalUUID(t *testing.T) {
	checkNew[ids.ProjectID](t, "ProjectID")
	checkNew[ids.RequirementID](t, "RequirementID")
	checkNew[ids.ReportID](t, "ReportID")
	checkNew[ids.ConversationID](t, "ConversationID")
	checkNew[ids.ItemID](t, "ItemID")
	checkNew[ids.EventID](t, "EventID")
	checkNew[ids.SubmissionID](t, "SubmissionID")
	checkNew[ids.ApprovalID](t, "ApprovalID")
	checkNew[ids.DecisionID](t, "DecisionID")
	checkNew[ids.PendingID](t, "PendingID")
	checkNew[ids.SessionID](t, "SessionID")
	checkNew[ids.RunID](t, "RunID")
	checkNew[ids.SandboxID](t, "SandboxID")
	checkNew[ids.CommandID](t, "CommandID")
}

func roundTrip[T ids.ID](t *testing.T, name string) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		want := ids.New[T]()
		got, err := ids.Parse[T](string(want))
		if err != nil || got != want {
			t.Fatalf("Parse(%q) = %q, %v", want, got, err)
		}
	})
}

func TestParseRoundTrip(t *testing.T) {
	roundTrip[ids.ProjectID](t, "ProjectID")
	roundTrip[ids.RequirementID](t, "RequirementID")
	roundTrip[ids.ReportID](t, "ReportID")
	roundTrip[ids.ConversationID](t, "ConversationID")
	roundTrip[ids.ItemID](t, "ItemID")
	roundTrip[ids.EventID](t, "EventID")
	roundTrip[ids.SubmissionID](t, "SubmissionID")
	roundTrip[ids.ApprovalID](t, "ApprovalID")
	roundTrip[ids.DecisionID](t, "DecisionID")
	roundTrip[ids.PendingID](t, "PendingID")
	roundTrip[ids.SessionID](t, "SessionID")
	roundTrip[ids.RunID](t, "RunID")
	roundTrip[ids.SandboxID](t, "SandboxID")
	roundTrip[ids.CommandID](t, "CommandID")
}

func TestParseRejectsNonCanonical(t *testing.T) {
	const good = "0190a5b2-7c3d-7e4f-8a1b-2c3d4e5f6a7b"
	if _, err := ids.Parse[ids.RunID](good); err != nil {
		t.Fatalf("canonical text rejected: %v", err)
	}
	cases := map[string]string{
		"empty":          "",
		"uppercase":      strings.ToUpper(good),
		"braces":         "{" + good + "}",
		"no hyphens":     strings.ReplaceAll(good, "-", ""),
		"too short":      good[:35],
		"too long":       good + "0",
		"non hex":        "0190a5b2-7c3d-7e4f-8a1b-2c3d4e5f6a7g",
		"moved hyphen":   "0190a5b27-c3d-7e4f-8a1b-2c3d4e5f6a7b",
		"urn prefix":     "urn:uuid:" + good,
		"surrounding ws": " " + good,
		"multibyte":      good[:34] + "\u00e9",
	}
	for name, s := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := ids.Parse[ids.RunID](s)
			if !errors.Is(err, ids.ErrInvalid) {
				t.Fatalf("Parse(%q) error = %v, want ErrInvalid", s, err)
			}
			if got != "" {
				t.Fatalf("Parse(%q) = %q with an error", s, got)
			}
		})
	}
}

func TestParseKey(t *testing.T) {
	valid := []string{"a", "key-1", strings.Repeat("k", 255), "https://x/y?z=1", "\u00e9\u4e2d"}
	for _, s := range valid {
		got, err := ids.ParseKey(s)
		if err != nil || string(got) != s {
			t.Errorf("ParseKey(%q) = %q, %v", s, got, err)
		}
	}
	invalid := map[string]string{
		"empty":        "",
		"256 bytes":    strings.Repeat("k", 256),
		"blank":        "   ",
		"inner space":  "a b",
		"tab":          "a\tb",
		"newline":      "a\nb",
		"nul":          "a\x00b",
		"delete":       "a\x7fb",
		"c1 control":   "a\u0085b",
		"ideographic":  "a\u3000b",
		"ogham space":  "a\u1680b",
		"em space":     "a\u2003b",
		"narrow nbsp":  "a\u202fb",
		"math space":   "a\u205fb",
		"invalid utf8": "k\xff",
	}
	for name, s := range invalid {
		t.Run(name, func(t *testing.T) {
			if _, err := ids.ParseKey(s); !errors.Is(err, ids.ErrInvalid) {
				t.Fatalf("ParseKey(%q) error = %v, want ErrInvalid", s, err)
			}
		})
	}
	run := ids.New[ids.RunID]()
	if _, err := ids.ParseKey(string(ids.IdempotencyKey(run))); err != nil {
		t.Fatalf("a RunID as key rejected: %v", err)
	}
}

func TestParseKeyCharacterRule(t *testing.T) {
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if r >= 0xd800 && r <= 0xdfff {
			continue
		}
		_, err := ids.ParseKey("k" + string(r))
		if want := unicode.IsSpace(r) || unicode.IsControl(r); (err != nil) != want {
			t.Fatalf("ParseKey(\"k\"+%U): error = %v, rejected want %v", r, err, want)
		}
	}
}

func TestWireNames(t *testing.T) {
	if ids.RunHeader != "Deepflow-Run" || ids.RunAttribute != "deepflow.run" {
		t.Fatalf("wire names changed: %q %q", ids.RunHeader, ids.RunAttribute)
	}
}
