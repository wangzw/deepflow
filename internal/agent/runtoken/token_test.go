package runtoken

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
)

func issue(t *testing.T) Token {
	t.Helper()
	tok, err := Issue()
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	return tok
}

// TestIssueShapeAndUniqueness checks that issued tokens have the run token
// shape and differ from one another.
func TestIssueShapeAndUniqueness(t *testing.T) {
	const n = 64
	seen := make(map[string]bool, n)
	for i := range n {
		v := issue(t).Reveal()
		if !ValidShape(v) {
			t.Errorf("token %d does not pass ValidShape", i)
		}
		if !strings.HasPrefix(v, "dfr_") || len(v) != len("dfr_")+43 {
			t.Errorf("token %d: %d bytes or no dfr_ prefix, want dfr_ plus 43 characters", i, len(v))
		}
		if seen[v] {
			t.Errorf("token %d repeats an earlier token", i)
		}
		seen[v] = true
	}
}

type holder struct {
	Name  string
	Token Token
}

// TestTokenNeverFormatted checks that no fmt verb, fmt.Sprint or slog handler
// shows a token's value, alone or inside a struct, and that Reveal does.
func TestTokenNeverFormatted(t *testing.T) {
	tok := issue(t)
	value := tok.Reveal()
	if value != string(tok) || !ValidShape(value) {
		t.Fatal("Reveal does not return the token's value")
	}
	h := holder{Name: "h", Token: tok}

	forms := map[string]string{
		"%v":               fmt.Sprintf("%v", tok),
		"%s":               fmt.Sprintf("%s", tok),
		"%+v":              fmt.Sprintf("%+v", tok),
		"%#v":              fmt.Sprintf("%#v", tok),
		"%q":               fmt.Sprintf("%q", tok),
		"%x":               fmt.Sprintf("%x", tok),
		"Sprint":           fmt.Sprint(tok),
		"String":           tok.String(),
		"struct %v":        fmt.Sprintf("%v", h),
		"struct %+v":       fmt.Sprintf("%+v", h),
		"struct %#v":       fmt.Sprintf("%#v", h),
		"struct Sprint":    fmt.Sprint(h),
		"pointer %+v":      fmt.Sprintf("%+v", &h),
		"slog JSON record": logRecord(slog.NewJSONHandler, tok, h),
		"slog text record": logRecord(slog.NewTextHandler, tok, h),
	}
	for name, got := range forms {
		if strings.Contains(got, value) {
			t.Errorf("%s shows the token's value", name)
		}
		if !strings.Contains(got, hiddenText) {
			t.Errorf("%s does not show the placeholder %q", name, hiddenText)
		}
	}
}

func logRecord[H slog.Handler](newHandler func(w io.Writer, opts *slog.HandlerOptions) H, tok Token, h holder) string {
	var buf bytes.Buffer
	slog.New(newHandler(&buf, nil)).Info("issued", "token", tok, "holder", h)
	return buf.String()
}

// TestDigestIsHexSHA256 checks Digest against the SHA-256 of a fixed text.
func TestDigestIsHexSHA256(t *testing.T) {
	example := "dfr_" + strings.Repeat("A", 43)
	const want = "834e723c0abaccaba397ccfdd972d21acf711018975d61754c540cda4be5d3b2"
	if got := Digest(example); got != want {
		t.Errorf("Digest = %s, want %s", got, want)
	}
}

// TestValidShape checks which texts have the run token shape.
func TestValidShape(t *testing.T) {
	body := strings.Repeat("A", 43)
	valid := map[string]string{
		"issued":                    issue(t).Reveal(),
		"every base64url character": "dfr_" + strings.Repeat("-_", 21) + "z",
		"letters and digits":        "dfr_" + strings.Repeat("aZ09", 10) + "xyz",
	}
	for name, s := range valid {
		if !ValidShape(s) {
			t.Errorf("%s: ValidShape = false, want true", name)
		}
	}
	invalid := map[string]string{
		"empty":              "",
		"prefix only":        "dfr_",
		"no prefix":          body,
		"prefix without _":   "dfr" + body,
		"wrong prefix":       "dfx_" + body,
		"upper-case prefix":  "DFR_" + body,
		"42 characters":      "dfr_" + body[:42],
		"44 characters":      "dfr_" + body + "A",
		"padding":            "dfr_" + body[:42] + "=",
		"trailing padding":   "dfr_" + body + "=",
		"plus":               "dfr_" + body[:42] + "+",
		"slash":              "dfr_/" + body[:42],
		"inner space":        "dfr_" + body[:21] + " " + body[:21],
		"leading space":      " dfr_" + body,
		"trailing newline":   "dfr_" + body[:42] + "\n",
		"tab":                "dfr_\t" + body[:42],
		"non-ASCII":          "dfr_" + body[:41] + "é",
		"scheme and a token": "DeepflowRun dfr_" + body,
	}
	for name, s := range invalid {
		if ValidShape(s) {
			t.Errorf("%s: ValidShape = true, want false", name)
		}
	}
}
