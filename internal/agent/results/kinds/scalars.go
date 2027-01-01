package kinds

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Commit is the full object name of a commit: 40 or 64 lowercase hexadecimal
// digits.
type Commit string

// Path is a file path relative to the project root: not empty and not starting
// with "/".
type Path string

// Ref is a local reference: a record that a result registers carries it, and
// other members of the same result use it to point at that record before the
// record has an identifier. It is 1 to 64 letters, digits, ".", "_" and "-",
// starting with a letter or a digit.
type Ref string

const (
	uuidPattern   = `^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`
	commitPattern = `^([0-9a-f]{40}|[0-9a-f]{64})$`
	pathPattern   = `^[^/]`
	refPattern    = `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`

	// A leap year ends in a non-zero multiple of 4, or is a multiple of 400.
	leapYear    = `([0-9]{2}(0[48]|[2468][048]|[13579][26])|(00|0[48]|[2468][048]|[13579][26])00)`
	anyYear     = `[0-9]{4}`
	rfc3339Date = `(` + anyYear + `-(0[13578]|1[02])-(0[1-9]|[12][0-9]|3[01])` +
		`|` + anyYear + `-(0[469]|11)-(0[1-9]|[12][0-9]|30)` +
		`|` + anyYear + `-02-(0[1-9]|1[0-9]|2[0-8])` +
		`|` + leapYear + `-02-29)`
	rfc3339Clock = `([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\.[0-9]+)?`
	rfc3339Zone  = `(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])`

	// timePattern accepts only RFC 3339 text that time.Time decodes, which
	// rejects a day that its month does not have.
	timePattern = `^` + rfc3339Date + `T` + rfc3339Clock + rfc3339Zone + `$`
)

var (
	_ = declareForm[Commit](commitPattern)
	_ = declareForm[Path](pathPattern)
	_ = declareForm[Ref](refPattern)
	_ = declareForm[time.Time](timePattern)

	_ = declareForm[ids.ProjectID](uuidPattern)
	_ = declareForm[ids.RequirementID](uuidPattern)
	_ = declareForm[ids.ReportID](uuidPattern)
	_ = declareForm[ids.ConversationID](uuidPattern)
	_ = declareForm[ids.ItemID](uuidPattern)
	_ = declareForm[ids.EventID](uuidPattern)
	_ = declareForm[ids.SubmissionID](uuidPattern)
	_ = declareForm[ids.ApprovalID](uuidPattern)
	_ = declareForm[ids.DecisionID](uuidPattern)
	_ = declareForm[ids.PendingID](uuidPattern)
	_ = declareForm[ids.SessionID](uuidPattern)
	_ = declareForm[ids.RunID](uuidPattern)
	_ = declareForm[ids.SandboxID](uuidPattern)
	_ = declareForm[ids.CommandID](uuidPattern)
)
