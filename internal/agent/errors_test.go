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

func TestKeyConflictErrorIs(t *testing.T) {
	session := ids.New[ids.SessionID]()
	run := ids.New[ids.RunID]()
	err := fmt.Errorf("start: %w", &KeyConflictError{Key: "key-1", Session: session, Run: run})
	var kce *KeyConflictError
	if !errors.As(err, &kce) || kce.Key != "key-1" || kce.Session != session || kce.Run != run {
		t.Fatalf("errors.As failed: %v", err)
	}
	if !errors.Is(err, ErrKeyConflict) {
		t.Error("errors.Is(ErrKeyConflict) is false")
	}
	if errors.Is(err, ErrNotStarted) {
		t.Error("errors.Is(ErrNotStarted) is true")
	}
	for _, s := range []string{"key-1", string(session), string(run)} {
		if !strings.Contains(err.Error(), s) {
			t.Errorf("message %q lacks %q", err, s)
		}
	}

	released := &KeyConflictError{Key: "key-2", Session: session}
	if !errors.Is(released, ErrKeyConflict) {
		t.Error("without a run: errors.Is(ErrKeyConflict) is false")
	}
	msg := released.Error()
	if !strings.Contains(msg, "key-2") || !strings.Contains(msg, string(session)) || strings.Contains(msg, "run") {
		t.Errorf("message without a run %q: want the key and session and no run", msg)
	}
}
