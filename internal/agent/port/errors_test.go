package port

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent"
)

func TestPortErrors(t *testing.T) {
	refused := &StartRefusedError{Reason: agent.NotStartedCredentialsMissing, Missing: []string{"A_KEY", "B_KEY"}, Detail: "no value"}
	mount := &MountRejectedError{Dir: "/work/proj"}
	text := &TextFormatError{Problems: []string{"first problem", "second problem"}}

	for _, c := range []struct {
		name string
		err  error
		want []string
	}{
		{"refused", refused, []string{"credentials_missing", "A_KEY", "B_KEY", "no value"}},
		{"mount", mount, []string{"mount rejected"}},
		{"text", text, []string{"first problem", "second problem"}},
	} {
		for _, w := range c.want {
			if !strings.Contains(c.err.Error(), w) {
				t.Errorf("%s: %q lacks %q", c.name, c.err.Error(), w)
			}
		}
	}

	var gr *StartRefusedError
	if !errors.As(fmt.Errorf("wrap: %w", refused), &gr) || gr != refused {
		t.Error("errors.As StartRefusedError through wrapping failed")
	}
	var gm *MountRejectedError
	if !errors.As(fmt.Errorf("wrap: %w", mount), &gm) || gm != mount {
		t.Error("errors.As MountRejectedError through wrapping failed")
	}
	var gt *TextFormatError
	if !errors.As(fmt.Errorf("wrap: %w", text), &gt) || gt != text {
		t.Error("errors.As TextFormatError through wrapping failed")
	}

	sentinels := []error{ErrFileNotFound, ErrUnknownCommand, ErrUnknownSandbox, ErrUnknownItem, ErrUnknownDecision, ErrUnknownProject, ErrBackendUnreachable}
	for i, a := range sentinels {
		for j, b := range sentinels {
			if (i == j) != errors.Is(a, b) {
				t.Errorf("sentinels %d and %d: Is = %v", i, j, errors.Is(a, b))
			}
		}
	}

	if _, err := ParseEndReason("Exited"); !errors.Is(err, agent.ErrInvalidRequest) {
		t.Errorf("ParseEndReason(Exited) error = %v", err)
	}
	if v, err := ParseInputResult("unknown"); err != nil || v != InputUnknown {
		t.Errorf("ParseInputResult(unknown) = %q, %v", v, err)
	}
}

// TestMountRejectedErrorText checks that the error's text leaves the refused
// directory out while the field keeps it.
func TestMountRejectedErrorText(t *testing.T) {
	err := &MountRejectedError{Dir: "/work/proj"}
	if got := err.Error(); got != "mount rejected" {
		t.Errorf("Error() = %q, want %q", got, "mount rejected")
	}
	if err.Dir != "/work/proj" {
		t.Errorf("Dir = %q, want /work/proj", err.Dir)
	}
}
