package agent

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func TestNotStartedErrorAs(t *testing.T) {
	run := ids.New[ids.RunID]()
	err := fmt.Errorf("start: %w", &NotStartedError{
		Run:                run,
		Reason:             NotStartedCredentialsMissing,
		MissingCredentials: []string{"GH_TOKEN", "NPM_TOKEN"},
		Detail:             "checked",
	})
	var nse *NotStartedError
	if !errors.As(err, &nse) || nse.Run != run {
		t.Fatalf("errors.As failed: %v", err)
	}
	if !errors.Is(err, ErrNotStarted) {
		t.Error("errors.Is(ErrNotStarted) is false")
	}
	if errors.Is(err, ErrInvalidRequest) {
		t.Error("errors.Is(ErrInvalidRequest) is true")
	}
	for _, s := range []string{"credentials_missing", "GH_TOKEN", "NPM_TOKEN", "checked"} {
		if !strings.Contains(err.Error(), s) {
			t.Errorf("message %q lacks %q", err, s)
		}
	}
}
