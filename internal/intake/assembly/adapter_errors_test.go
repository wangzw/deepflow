package assembly

import (
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/intake"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestAdapterFailureHidesCause checks that neither a failure nor a mapped
// error shows the lower module's text, and that both still reach the cause.
func TestAdapterFailureHidesCause(t *testing.T) {
	path := &fs.PathError{Op: "open", Path: "/home/u/secret/state.db", Err: fs.ErrPermission}
	cause := fmt.Errorf("exec: database is locked: %w", path)
	for _, tc := range []struct {
		err  error
		text string
	}{
		{failure("exec", "read output", cause), "intake: exec: read output"},
		{mapped(intake.ErrQueryNoSuchTarget, cause), intake.ErrQueryNoSuchTarget.Error()},
	} {
		if tc.err.Error() != tc.text {
			t.Errorf("Error() = %q, want %q", tc.err.Error(), tc.text)
		}
		for _, leak := range []string{"/home/u/secret", "database is locked", "permission denied"} {
			if strings.Contains(tc.err.Error(), leak) {
				t.Errorf("Error() = %q shows %q", tc.err.Error(), leak)
			}
		}
		var pe *fs.PathError
		if !errors.Is(tc.err, fs.ErrPermission) || !errors.As(tc.err, &pe) || pe != path {
			t.Errorf("%q does not reach its cause", tc.text)
		}
	}
	if !errors.Is(mapped(intake.ErrQueryNoSuchTarget, cause), intake.ErrQueryNoSuchTarget) {
		t.Error("a mapped error does not match intake's error")
	}
}
