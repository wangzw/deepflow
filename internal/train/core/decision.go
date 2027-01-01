package core

import "errors"

// Decision is the outcome of Apply or Round.
type Decision struct {
	// State is the complete next state.
	State State
	// Events are the events to append, in order.
	Events []Event
	// Actions are the actions to execute after the decision is committed.
	Actions []Action
	// Reply answers an operation; nil for an action result and for Round.
	Reply *Reply
}

// Event is a change record the train appends for its caller. Each kind is its own type in this package.
type Event interface {
	event()
}

// Action is an operation on the code hosting platform or a sandbox, executed after commit. Each kind is its own
// type in this package.
type Action interface {
	action()
	// Key returns the action's key.
	Key() ActionKey
}

// ActionKey is derived from the state that emits an action. It is the base of the action's idempotency key, and
// the result of the action carries it back so the core can tell whether the state still waits for that result.
type ActionKey string

// Reply is the answer to an operation.
type Reply struct {
	// Err is nil when the operation is accepted, a repeat that changes nothing included, and one of the rejection
	// errors of this package otherwise; a rejected operation leaves the state unchanged.
	Err error
	// Outcome is EntryLanded or EntryAlighted when the operation met a boarding entry that had already ended; empty
	// otherwise.
	Outcome EntryStatus
}

// Rejection errors, matched with errors.Is.
var (
	// ErrEmptyCommitRange rejects a submit with an empty commit range.
	ErrEmptyCommitRange = errors.New("train: empty commit range")
	// ErrUnitNotSubmitted rejects an operation on a unit that was never submitted.
	ErrUnitNotSubmitted = errors.New("train: unit never submitted")
	// ErrOtherUnfinishedEntry rejects a submit of a unit that has an unfinished boarding entry of another approval.
	ErrOtherUnfinishedEntry = errors.New("train: unit has another unfinished boarding entry")
	// ErrLocationNotYielded rejects an operation that needs the build location before the train has yielded it.
	ErrLocationNotYielded = errors.New("train: build location not yet yielded")
	// ErrReportMismatch rejects an answer to an unknown report number, or one that differs from the answer the
	// report already has.
	ErrReportMismatch = errors.New("train: unknown report or a different answer")
	// ErrAnswerNotApplicable rejects an answer the report does not accept.
	ErrAnswerNotApplicable = errors.New("train: answer not applicable to the report")
	// ErrLandingInProgress rejects an operation that would void a segment whose landing is in progress.
	ErrLandingInProgress = errors.New("train: landing in progress")
)
