package planprep_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/internal/planprep"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// TestVerifyCopy checks that a copy whose content has the ledger's digest
// passes, that a changed or missing copy wraps ErrCopyMismatch and that a
// read error or a cancellation keeps its own class.
func TestVerifyCopy(t *testing.T) {
	copyPath := copyPathOf("plan", "plan.md")
	version := port.PlanVersion{Version: 2, CopyPath: copyPath, Digest: digestOf("plan")}

	t.Run("same content", func(t *testing.T) {
		files := newFiles(map[string]string{copyPath: "plan"})
		if err := planprep.VerifyCopy(t.Context(), files, testProject, version); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("changed content", func(t *testing.T) {
		files := newFiles(map[string]string{copyPath: "plan, edited by a session"})
		err := planprep.VerifyCopy(t.Context(), files, testProject, version)
		if !errors.Is(err, planprep.ErrCopyMismatch) {
			t.Fatalf("error = %v, want ErrCopyMismatch", err)
		}
	})
	t.Run("missing copy", func(t *testing.T) {
		err := planprep.VerifyCopy(t.Context(), newFiles(nil), testProject, version)
		if !errors.Is(err, planprep.ErrCopyMismatch) {
			t.Fatalf("error = %v, want ErrCopyMismatch", err)
		}
	})
	t.Run("read error", func(t *testing.T) {
		files := newFiles(map[string]string{copyPath: "plan"})
		readErr := errors.New("sandbox failed at " + leakyDetail)
		files.readErr[copyPath] = readErr
		err := planprep.VerifyCopy(t.Context(), files, testProject, version)
		if !errors.Is(err, readErr) {
			t.Fatalf("error = %v, want one matching the read error", err)
		}
		if errors.Is(err, planprep.ErrCopyMismatch) {
			t.Errorf("a read error is reported as ErrCopyMismatch: %v", err)
		}
		if strings.Contains(err.Error(), leakyDetail) {
			t.Errorf("error carries the text of the read error: %v", err)
		}
	})
	t.Run("canceled", func(t *testing.T) {
		files := newFiles(map[string]string{copyPath: "plan"})
		files.readErr[copyPath] = context.Canceled
		err := planprep.VerifyCopy(t.Context(), files, testProject, version)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want one matching context.Canceled", err)
		}
		if errors.Is(err, planprep.ErrCopyMismatch) {
			t.Errorf("a cancellation is reported as ErrCopyMismatch: %v", err)
		}
	})
	t.Run("cause", func(t *testing.T) {
		if planprep.CauseCopyMismatch != string(flow.StallPlanCopyMismatch) {
			t.Errorf("CauseCopyMismatch = %q", planprep.CauseCopyMismatch)
		}
	})
}
