// Package ledgertext checks the text a session writes to the ledger against the
// class (block, inline or plain) and the length limit of the field it goes into.
package ledgertext

import (
	"strings"
	"unicode/utf8"
)

// Kind is the class of a field: what may be written in it.
type Kind int

// The classes of a field. The zero Kind is invalid.
const (
	Block Kind = iota + 1
	Inline
	Plain
)

// String returns the lower-case name of the class.
func (k Kind) String() string {
	switch k {
	case Block:
		return "block"
	case Inline:
		return "inline"
	case Plain:
		return "plain"
	default:
		return "invalid"
	}
}

// Limits that apply to every part of a block field.
const (
	MaxParagraph = 400
	MaxListItem  = 300
	MaxCodeBlock = 400
	MaxListItems = 10
	MaxListDepth = 2
)

// Spec is the class and the total length limit of one kind of field.
type Spec struct {
	kind Kind
	max  int
}

// Kind returns the class of the field.
func (s Spec) Kind() Kind { return s.kind }

// Max returns the most characters the whole value may have; 0 means no total limit.
func (s Spec) Max() int { return s.max }

// The catalogue of fields a session writes.
var (
	PendingContext        = Spec{Block, 1500}
	PendingRecommendation = Spec{Block, 600}
	DecisionChoice        = Spec{Block, 1000}
	DecisionReason        = Spec{Block, 800}
	ReturnIssue           = Spec{Block, 0}
	Question              = Spec{Inline, 200}
	Option                = Spec{Inline, 120}
	Undo                  = Spec{Inline, 200}
	Reason                = Spec{Inline, 200}
	CorrectionReason      = Spec{Inline, 300}
	Title                 = Spec{Plain, 80}
)

// isBlank reports whether src counts as not written.
func isBlank(src string) bool {
	return strings.TrimSpace(src) == ""
}

// checkLength applies the blank rule and the whole-value limit. Characters are
// Unicode code points of the value as written, line ends included.
func (s Spec) checkLength(field, src string) error {
	if isBlank(src) || s.max == 0 {
		return nil
	}
	if n := utf8.RuneCountInString(src); n > s.max {
		return &Error{Field: field, Problem: TooLong, Got: n, Limit: s.max}
	}
	return nil
}
