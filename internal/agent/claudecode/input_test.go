package claudecode

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
)

const (
	testRun  = ids.RunID("0190f3c4-5a6b-7c8d-9e0f-a1b2c3d4e5f7")
	testUUID = "3f1b6f0e-5b1a-4c6e-9b53-0a6d2f7c1e42"
)

// TestUserLine checks that a user line has the design's shape, ends in one
// newline and decodes back to the same text and uuid, whatever the text holds.
func TestUserLine(t *testing.T) {
	got, err := UserLine("hello", testUUID)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"type":"user","message":{"role":"user","content":"hello"},"uuid":"` + testUUID + `"}` + "\n"
	if string(got) != want {
		t.Errorf("UserLine = %q, want %q", got, want)
	}

	texts := map[string]string{
		"control characters": "a\nb\r\tc\x00d\x1fe\x7f",
		"non-BMP characters": "𠮷 and 😀 in 中文",
		"quotes and markup":  `say "hi" \ <b>&amp;</b>`,
		"line separators":    "x\u2028y\u2029z",
		"surrounding blanks": "  padded  \n",
	}
	for name, text := range texts {
		t.Run(name, func(t *testing.T) {
			line, err := UserLine(text, testUUID)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.HasSuffix(line, []byte("}\n")) || bytes.Count(line, []byte("\n")) != 1 {
				t.Fatalf("line %q does not end in exactly one newline", line)
			}
			for i, c := range line[:len(line)-1] {
				if c < 0x20 {
					t.Fatalf("raw control byte %#x at %d in %q", c, i, line)
				}
			}
			if !utf8.Valid(line) {
				t.Fatalf("line %q is not valid UTF-8", line)
			}
			var back struct {
				Type    string `json:"type"`
				Message struct {
					Role    string `json:"role"`
					Content string `json:"content"`
				} `json:"message"`
				UUID string `json:"uuid"`
			}
			if err := json.Unmarshal(line, &back); err != nil {
				t.Fatal(err)
			}
			if back.Type != "user" || back.Message.Role != "user" || back.Message.Content != text || back.UUID != testUUID {
				t.Errorf("decoded %+v, want text %q and uuid %s", back, text, testUUID)
			}
		})
	}
}

// TestUserLineRejectsEmpty checks that blank or invalid text and a uuid that
// is not canonical UUID text are refused as invalid requests naming the cause.
func TestUserLineRejectsEmpty(t *testing.T) {
	cases := []struct {
		name, text, uuid string
		want             []string
	}{
		{"empty text", "", testUUID, []string{"text is blank"}},
		{"blank text", " \n\t ", testUUID, []string{"text is blank"}},
		{"invalid UTF-8", "a\xffb", testUUID, []string{"UTF-8"}},
		{"empty uuid", "hi", "", []string{"uuid"}},
		{"uppercase uuid", "hi", strings.ToUpper(testUUID), []string{"uuid"}},
		{"braced uuid", "hi", "{" + testUUID + "}", []string{"uuid"}},
		{"both", "", "x", []string{"text is blank", "uuid"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			line, err := UserLine(c.text, c.uuid)
			if !errors.Is(err, agent.ErrInvalidRequest) {
				t.Fatalf("UserLine = %q, %v; want ErrInvalidRequest", line, err)
			}
			for _, w := range c.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q does not name %q", err, w)
				}
			}
		})
	}
}

// TestInterruptLine checks the design's interrupt request shape, which is
// byte for byte the request the samples wrote, and the refusal of an empty id.
func TestInterruptLine(t *testing.T) {
	got, err := InterruptLine("req-i1")
	if err != nil {
		t.Fatal(err)
	}
	design := `{"type":"control_request","request_id":"...","request":{"subtype":"interrupt"}}`
	if want := strings.Replace(design, "...", "req-i1", 1) + "\n"; string(got) != want {
		t.Errorf("InterruptLine = %q, want %q", got, want)
	}
	var sampled string
	for _, a := range sampleEntry(t, "interrupt-during-bash.jsonl").Actions {
		if a.Kind == writeInterrupt {
			sampled = a.Bytes
		}
	}
	if string(got) != sampled {
		t.Errorf("InterruptLine = %q, sample wrote %q", got, sampled)
	}

	quoted, err := InterruptLine(`a"b`)
	if err != nil {
		t.Fatal(err)
	}
	var back struct {
		RequestID string `json:"request_id"`
	}
	if err := json.Unmarshal(quoted, &back); err != nil || back.RequestID != `a"b` {
		t.Errorf("InterruptLine(%q) = %q decodes to %q, %v", `a"b`, quoted, back.RequestID, err)
	}

	for _, id := range []string{"", "a\xff"} {
		if line, err := InterruptLine(id); !errors.Is(err, agent.ErrInvalidRequest) {
			t.Errorf("InterruptLine(%q) = %q, %v; want ErrInvalidRequest", id, line, err)
		}
	}
}

// TestMessageUUID checks that the uuid of a message is canonical version 4
// UUID text, fixed for a run and message, and differs for another pair.
func TestMessageUUID(t *testing.T) {
	got := MessageUUID(testRun, "first-input")
	if want := "16bf098e-8e1b-4949-94d2-67bad2dc6956"; got != want {
		t.Errorf("MessageUUID = %s, want %s", got, want)
	}
	if again := MessageUUID(testRun, "first-input"); again != got {
		t.Errorf("second call gave %s, first %s", again, got)
	}

	seen := map[string]string{}
	pairs := []struct {
		run ids.RunID
		msg agent.MessageID
	}{
		{testRun, "first-input"},
		{testRun, "first-inpuT"},
		{testRun, "m-1"},
		{"0190f3c4-5a6b-7c8d-9e0f-a1b2c3d4e5f8", "first-input"},
		{"ab", "c"},
		{"a", "bc"},
	}
	for _, p := range pairs {
		u := MessageUUID(p.run, p.msg)
		if _, err := ids.Parse[ids.RunID](u); err != nil {
			t.Errorf("MessageUUID(%s, %s) = %q is not canonical: %v", p.run, p.msg, u, err)
		}
		if u[14] != '4' {
			t.Errorf("MessageUUID(%s, %s) = %s: version nibble %c, want 4", p.run, p.msg, u, u[14])
		}
		if !strings.ContainsRune("89ab", rune(u[19])) {
			t.Errorf("MessageUUID(%s, %s) = %s: variant nibble %c, want 10xx", p.run, p.msg, u, u[19])
		}
		key := string(p.run) + "/" + string(p.msg)
		if prev, ok := seen[u]; ok {
			t.Errorf("%s and %s share uuid %s", prev, key, u)
		}
		seen[u] = key
	}
}
