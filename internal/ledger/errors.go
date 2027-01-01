package ledger

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Errors after which the caller must not commit.
var (
	// ErrNotFound reports that the item, record or project a call is about
	// does not exist. Every *NotFoundError matches it.
	ErrNotFound = errors.New("ledger: not found")
	// ErrEnded reports that an ended item does not take the change.
	ErrEnded = errors.New("ledger: item has ended")
	// ErrForm reports an input that is malformed or breaks a form rule. It is
	// returned wrapped, naming the problem.
	ErrForm = errors.New("ledger: malformed input")
)

// ErrInvalidQuery reports a query whose limit is out of range, whose cursor
// the method did not issue, that names an item of a kind the method does not
// take, or whose cycle proposal is malformed.
var ErrInvalidQuery = errors.New("ledger: invalid query")

// NotFoundError names the item, record or project a call is about that does
// not exist. It unwraps to ErrNotFound.
type NotFoundError struct {
	Kind RecordKind
	ID   string
}

// Error names the kind and the identifier.
func (e *NotFoundError) Error() string {
	return fmt.Sprintf("ledger: %s %q not found", e.Kind, e.ID)
}

// Unwrap returns ErrNotFound.
func (e *NotFoundError) Unwrap() error { return ErrNotFound }

// TargetRole is the role in which an input refers to another record: the
// counterpart of a dependency, wait or hold, a unit of IntroducedBy, the cause
// in By, or the pending item of a Basis.
type TargetRole string

// The roles of referenced records.
const (
	TargetRoleCounterpart  TargetRole = "counterpart"
	TargetRoleIntroducedBy TargetRole = "introduced-by"
	TargetRoleCause        TargetRole = "cause"
	TargetRoleBasis        TargetRole = "basis"
)

var targetRoles = []TargetRole{
	TargetRoleCounterpart, TargetRoleIntroducedBy, TargetRoleCause, TargetRoleBasis,
}

// Valid reports whether r is one of the roles.
func (r TargetRole) Valid() bool { return slices.Contains(targetRoles, r) }

// Values returns the roles in the order listed.
func (TargetRole) Values() []TargetRole { return slices.Clone(targetRoles) }

// TargetNotFoundError reports that the record an input refers to in Role does
// not exist. It is recoverable.
type TargetNotFoundError struct {
	Role TargetRole
	Kind RecordKind
	ID   string
}

// Error names the role, the kind and the identifier.
func (e *TargetNotFoundError) Error() string {
	return fmt.Sprintf("ledger: %s %s %q not found", e.Role, e.Kind, e.ID)
}

// CycleError reports that the dependencies or waits a call adds would close a
// cycle; Items are the items on it. It is recoverable.
type CycleError struct {
	Items []ids.ItemID
}

// Error names the items on the cycle.
func (e *CycleError) Error() string {
	items := make([]string, len(e.Items))
	for i, id := range e.Items {
		items[i] = string(id)
	}
	return "ledger: cycle through " + strings.Join(items, ", ")
}

// TextProblem is the kind of defect a TextError reports, one per problem of
// the ledger's text check.
type TextProblem string

// The text problems.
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
	TextProblemTooLong, TextProblemTooManyItems, TextProblemNotOneLine,
	TextProblemNotOneParagraph, TextProblemNotAllowed, TextProblemWebLinkOnly,
	TextProblemReadAsMarkup,
}

// Valid reports whether p is one of the text problems.
func (p TextProblem) Valid() bool { return slices.Contains(textProblems, p) }

// Values returns the text problems in the order listed.
func (TextProblem) Values() []TextProblem { return slices.Clone(textProblems) }

// TextError reports a text that breaks the format of the ledger's texts. Field
// is the path of the input field, such as DecisionInput.Options[1] or
// By.Reason. Line, Part, Got, Limit, Element and Escaped carry what the text
// check reported, and Message is the check's message. It is recoverable.
type TextError struct {
	Field   string
	Line    int
	Part    string
	Problem TextProblem
	Got     int
	Limit   int
	Element string
	Escaped string
	Message string
}

// Error returns Message, or when it is empty the field and the problem.
func (e *TextError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return e.Field + ": " + string(e.Problem)
}

// AnsweredError reports that a pending item already has a different answer,
// Existing, which stays. It is recoverable.
type AnsweredError struct {
	Existing PendingAnswer
}

// Error names the existing answer.
func (e *AnsweredError) Error() string {
	return fmt.Sprintf("ledger: pending item already answered: %q", e.Existing.Text)
}

// DeleteRefusal is why an event may not be deleted.
type DeleteRefusal string

// The reasons an event may not be deleted.
const (
	DeleteRefusalCreation  DeleteRefusal = "creation"
	DeleteRefusalUnitStart DeleteRefusal = "unit-start"
	DeleteRefusalLanding   DeleteRefusal = "landing"
)

var deleteRefusals = []DeleteRefusal{
	DeleteRefusalCreation, DeleteRefusalUnitStart, DeleteRefusalLanding,
}

// Valid reports whether r is one of the refusals.
func (r DeleteRefusal) Valid() bool { return slices.Contains(deleteRefusals, r) }

// Values returns the refusals in the order listed.
func (DeleteRefusal) Values() []DeleteRefusal { return slices.Clone(deleteRefusals) }

// DeleteRefusedError reports an event that may not be deleted and why. It is
// recoverable.
type DeleteRefusedError struct {
	Refusal DeleteRefusal
}

// Error names the refusal.
func (e *DeleteRefusedError) Error() string {
	return "ledger: event may not be deleted: " + string(e.Refusal)
}

// IsRecoverable reports whether err is or wraps a *TargetNotFoundError,
// *CycleError, *TextError, *AnsweredError or *DeleteRefusedError. After such
// an error the call wrote nothing and the caller's transaction stays usable.
func IsRecoverable(err error) bool {
	return wraps[*TargetNotFoundError](err) ||
		wraps[*CycleError](err) ||
		wraps[*TextError](err) ||
		wraps[*AnsweredError](err) ||
		wraps[*DeleteRefusedError](err)
}

func wraps[E error](err error) bool {
	_, ok := errors.AsType[E](err)
	return ok
}
