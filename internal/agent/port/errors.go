package port

import (
	"errors"
	"fmt"
	"strings"

	"github.com/wangzw/deepflow/internal/agent"
)

// Sentinel errors of the narrow ports.
var (
	ErrFileNotFound       = errors.New("file not found")
	ErrUnknownCommand     = errors.New("unknown command")
	ErrUnknownSandbox     = errors.New("unknown sandbox")
	ErrUnknownItem        = errors.New("unknown item")
	ErrUnknownDecision    = errors.New("unknown decision")
	ErrUnknownProject     = errors.New("unknown project")
	ErrBackendUnreachable = errors.New("backend unreachable")
)

// StartRefusedError means exec certainly did not start the command.
type StartRefusedError struct {
	Reason  agent.NotStartedReason
	Missing []string
	Detail  string
}

func (e *StartRefusedError) Error() string {
	s := "start refused: " + string(e.Reason)
	if len(e.Missing) > 0 {
		s += " (missing credentials: " + strings.Join(e.Missing, ", ") + ")"
	}
	if e.Detail != "" {
		s += ": " + e.Detail
	}
	return s
}

// MountRejectedError means the sandbox's mounts were refused.
type MountRejectedError struct {
	Dir string
}

func (e *MountRejectedError) Error() string {
	return fmt.Sprintf("mount rejected: %s", e.Dir)
}

// TextFormatError means ledger refused a text; the problems go back to the
// session.
type TextFormatError struct {
	Problems []string
}

func (e *TextFormatError) Error() string {
	return "text format: " + strings.Join(e.Problems, "; ")
}
