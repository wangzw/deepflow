// Package ids defines the identifiers that appear in the interfaces of more
// than one module.
//
// Every identifier is canonical RFC 9562 UUID text. The owner of a type
// generates values with New: external generates ProjectID; flow generates
// RequirementID and ReportID; intake generates ConversationID; ledger
// generates ItemID, EventID, SubmissionID, ApprovalID, DecisionID and
// PendingID; agent generates SessionID and RunID; exec generates SandboxID
// and CommandID. Every other module treats the values as opaque.
package ids

import (
	"errors"
	"fmt"
	"unicode"
	"unicode/utf8"

	"github.com/vislake/speed/pkg/event"
)

// ProjectID identifies a registered project.
type ProjectID string

// RequirementID identifies a requirement.
type RequirementID string

// ReportID identifies a cross-project report.
type ReportID string

// ConversationID identifies an assistant conversation.
type ConversationID string

// ItemID identifies a task, unit or work item on the ledger.
type ItemID string

// EventID identifies an event on the ledger.
type EventID string

// SubmissionID identifies a submission for review.
type SubmissionID string

// ApprovalID identifies an approval.
type ApprovalID string

// DecisionID identifies a decision.
type DecisionID string

// PendingID identifies a pending item.
type PendingID string

// SessionID identifies a session and is passed to Claude Code as its session id.
type SessionID string

// RunID identifies a run.
type RunID string

// SandboxID identifies a sandbox record of exec.
type SandboxID string

// CommandID identifies a command record of exec.
type CommandID string

// ID is the set of identifier types; it is used only as a type parameter.
type ID interface {
	ProjectID | RequirementID | ReportID | ConversationID | ItemID | EventID |
		SubmissionID | ApprovalID | DecisionID | PendingID | SessionID | RunID |
		SandboxID | CommandID
}

const (
	// RunHeader is the HTTP request header that carries the RunID on MCP tool calls from a run.
	RunHeader = "Deepflow-Run"
	// RunAttribute is the OTLP resource attribute that carries the RunID in a run's telemetry.
	RunAttribute = "deepflow.run"
)

// ErrInvalid is matched by every error that Parse and ParseKey return.
var ErrInvalid = errors.New("invalid identifier")

// New returns a fresh identifier.
func New[T ID]() T {
	return T(event.NewID())
}

// Parse returns s as an identifier when s is canonical UUID text.
func Parse[T ID](s string) (T, error) {
	if err := checkUUID(s); err != nil {
		return "", err
	}
	return T(s), nil
}

const uuidLen = 36

func checkUUID(s string) error {
	if len(s) != uuidLen {
		return fmt.Errorf("%w: length %d, want %d", ErrInvalid, len(s), uuidLen)
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return fmt.Errorf("%w: want a hyphen at position %d", ErrInvalid, i)
			}
		default:
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
				return fmt.Errorf("%w: want a lowercase hexadecimal digit at position %d", ErrInvalid, i)
			}
		}
	}
	return nil
}

// IdempotencyKey is a caller-generated key that makes a request repeatable.
type IdempotencyKey string

const maxKeyLen = 255

// ParseKey returns s as a key when it is non-empty, at most 255 bytes long and
// is valid UTF-8 with no blank or control character.
func ParseKey(s string) (IdempotencyKey, error) {
	if s == "" {
		return "", fmt.Errorf("%w: empty key", ErrInvalid)
	}
	if len(s) > maxKeyLen {
		return "", fmt.Errorf("%w: key is %d bytes, at most %d", ErrInvalid, len(s), maxKeyLen)
	}
	if !utf8.ValidString(s) {
		return "", fmt.Errorf("%w: key is not valid UTF-8", ErrInvalid)
	}
	for i, r := range s {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return "", fmt.Errorf("%w: blank or control character at byte %d", ErrInvalid, i)
		}
	}
	return IdempotencyKey(s), nil
}
