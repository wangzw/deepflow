package port

import (
	"errors"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent"
)

func TestParseStopLevel(t *testing.T) {
	for _, l := range []StopLevel{StopLevelStop, StopLevelInterrupt, StopLevelTerminate} {
		if !l.Valid() {
			t.Errorf("StopLevel %q: Valid is false", l)
		}
		got, err := ParseStopLevel(string(l))
		if err != nil || got != l {
			t.Errorf("ParseStopLevel(%q) = %q, %v", l, got, err)
		}
		for _, bad := range []string{"", "no-such-value", strings.ToUpper(string(l)), " " + string(l)} {
			if _, err := ParseStopLevel(bad); !errors.Is(err, agent.ErrInvalidRequest) {
				t.Errorf("ParseStopLevel(%q) error = %v, want ErrInvalidRequest", bad, err)
			}
		}
	}
	if StopLevel("").Valid() {
		t.Error("zero StopLevel is valid")
	}
}

// TestEndValueMissingText checks that the end-value reasons have their fixed
// text and that ParseEndValueMissing accepts exactly that text.
func TestEndValueMissingText(t *testing.T) {
	for m, text := range map[EndValueMissing]string{EndValueNotLeft: "not_left", EndValueUnreadable: "unreadable"} {
		if string(m) != text || !m.Valid() {
			t.Errorf("EndValueMissing %q: want text %q and Valid", m, text)
		}
		got, err := ParseEndValueMissing(text)
		if err != nil || got != m {
			t.Errorf("ParseEndValueMissing(%q) = %q, %v", text, got, err)
		}
		for _, bad := range []string{"", "no-such-value", strings.ToUpper(text), text + " "} {
			if _, err := ParseEndValueMissing(bad); !errors.Is(err, agent.ErrInvalidRequest) {
				t.Errorf("ParseEndValueMissing(%q) error = %v, want ErrInvalidRequest", bad, err)
			}
		}
	}
	if EndValueMissing("").Valid() {
		t.Error("zero EndValueMissing is valid")
	}
}
