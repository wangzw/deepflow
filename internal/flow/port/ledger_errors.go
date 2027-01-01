package port

import (
	"errors"
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// The ledger errors after which the caller must not commit (design-ledger
// "错误与失败语义").
var (
	// ErrNotFound is returned when the item, record or project a call is
	// about does not exist.
	ErrNotFound = errors.New("port: not found")
	// ErrEnded is returned when an ended item does not take the write.
	ErrEnded = errors.New("port: item has ended")
	// ErrForm is returned wrapped, naming the problem, when a write is
	// malformed or breaks a form rule.
	ErrForm = errors.New("port: write breaks a form rule")
)

// NotFoundError is ErrNotFound naming the record that does not exist.
type NotFoundError struct {
	Kind RecordKind
	ID   string
}

// Error names the kind and id of the record.
func (e *NotFoundError) Error() string {
	return fmt.Sprintf("%s: %s %q", ErrNotFound, e.Kind, e.ID)
}

// Unwrap returns ErrNotFound.
func (e *NotFoundError) Unwrap() error { return ErrNotFound }

// IsRecoverable reports whether err is, or wraps, one of the five recoverable
// ledger errors: *TargetNotFoundError, *CycleError, *TextError,
// *AnsweredError and *DeleteRefusedError. After such an error the write wrote
// nothing and the caller's transaction stays usable.
func IsRecoverable(err error) bool {
	var (
		target   *TargetNotFoundError
		cycle    *CycleError
		text     *TextError
		answered *AnsweredError
		refused  *DeleteRefusedError
	)
	return errors.As(err, &target) || errors.As(err, &cycle) || errors.As(err, &text) ||
		errors.As(err, &answered) || errors.As(err, &refused)
}

// TargetNotFoundError is a recoverable error: a record the write names in
// the given role does not exist.
type TargetNotFoundError struct {
	Role TargetRole
	Kind RecordKind
	ID   string
}

// Error names the role, kind and id of the missing record.
func (e *TargetNotFoundError) Error() string {
	return fmt.Sprintf("port: %s %s %q not found", e.Role, e.Kind, e.ID)
}

// TargetRole is the role in which a write names a record.
type TargetRole string

// The values of TargetRole; each constant's text is the text the ledger uses.
const (
	TargetRoleCounterpart  TargetRole = "counterpart"
	TargetRoleIntroducedBy TargetRole = "introduced-by"
	TargetRoleCause        TargetRole = "cause"
	TargetRoleBasis        TargetRole = "basis"
)

var targetRoles = []TargetRole{
	TargetRoleCounterpart,
	TargetRoleIntroducedBy,
	TargetRoleCause,
	TargetRoleBasis,
}

// Valid reports whether k is one of the listed values.
func (k TargetRole) Valid() bool { return validEnum(k, targetRoles) }

// String returns the text of k.
func (k TargetRole) String() string { return string(k) }

// Values returns every value in its documented order.
func (TargetRole) Values() []TargetRole { return slices.Clone(targetRoles) }

// ParseTargetRole returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseTargetRole(s string) (TargetRole, error) { return parseEnum("target role", s, targetRoles) }

// CycleError is a recoverable error: the write would close a cycle through
// Items.
type CycleError struct {
	Items []ids.ItemID
}

// Error names the items on the cycle.
func (e *CycleError) Error() string {
	return fmt.Sprintf("port: cycle through items %v", e.Items)
}

// TextError is a recoverable error: a text of the write breaks the ledger's
// text format. Field is the path of the text in the write, Line and Part
// locate the fault, Got and Limit are the measured size and the limit of a
// size problem, and Message describes the fault in full.
type TextError struct {
	Field   string
	Line    int
	Part    string
	Problem TextProblem
	Got     int
	Limit   int
	Message string
}

// Error returns Message.
func (e *TextError) Error() string { return e.Message }

// TextProblem is how a text breaks the ledger's text format.
type TextProblem string

// The values of TextProblem; each constant's text is the text the ledger uses.
const (
	TextProblemTooLong         TextProblem = "too-long"
	TextProblemTooManyItems    TextProblem = "too-many-items"
	TextProblemNotOneLine      TextProblem = "not-one-line"
	TextProblemNotOneParagraph TextProblem = "not-one-paragraph"
	TextProblemNotAllowed      TextProblem = "not-allowed"
	TextProblemWebLinkOnly     TextProblem = "web-link-only"
	TextProblemReadAsMarkup    TextProblem = "read-as-markup"
)

var textProblems = []TextProblem{
	TextProblemTooLong,
	TextProblemTooManyItems,
	TextProblemNotOneLine,
	TextProblemNotOneParagraph,
	TextProblemNotAllowed,
	TextProblemWebLinkOnly,
	TextProblemReadAsMarkup,
}

// Valid reports whether k is one of the listed values.
func (k TextProblem) Valid() bool { return validEnum(k, textProblems) }

// String returns the text of k.
func (k TextProblem) String() string { return string(k) }

// Values returns every value in its documented order.
func (TextProblem) Values() []TextProblem { return slices.Clone(textProblems) }

// ParseTextProblem returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseTextProblem(s string) (TextProblem, error) {
	return parseEnum("text problem", s, textProblems)
}

// AnsweredError is a recoverable error: the pending item already has a
// different answer, Existing.
type AnsweredError struct {
	Existing string
}

// Error names the existing answer.
func (e *AnsweredError) Error() string {
	return fmt.Sprintf("port: pending item already answered: %q", e.Existing)
}

// DeleteRefusedError is a recoverable error: the ledger refuses to delete
// the event for the given reason.
type DeleteRefusedError struct {
	Refusal DeleteRefusal
}

// Error names the refusal.
func (e *DeleteRefusedError) Error() string {
	return fmt.Sprintf("port: delete refused: %s", e.Refusal)
}

// DeleteRefusal is why the ledger refuses to delete an event: it is a
// created event, a unit's started event or a landed event.
type DeleteRefusal string

// The values of DeleteRefusal; each constant's text is the text the ledger uses.
const (
	DeleteRefusalCreation  DeleteRefusal = "creation"
	DeleteRefusalUnitStart DeleteRefusal = "unit-start"
	DeleteRefusalLanding   DeleteRefusal = "landing"
)

var deleteRefusals = []DeleteRefusal{
	DeleteRefusalCreation,
	DeleteRefusalUnitStart,
	DeleteRefusalLanding,
}

// Valid reports whether k is one of the listed values.
func (k DeleteRefusal) Valid() bool { return validEnum(k, deleteRefusals) }

// String returns the text of k.
func (k DeleteRefusal) String() string { return string(k) }

// Values returns every value in its documented order.
func (DeleteRefusal) Values() []DeleteRefusal { return slices.Clone(deleteRefusals) }

// ParseDeleteRefusal returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseDeleteRefusal(s string) (DeleteRefusal, error) {
	return parseEnum("delete refusal", s, deleteRefusals)
}
