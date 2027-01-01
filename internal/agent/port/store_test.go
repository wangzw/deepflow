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
