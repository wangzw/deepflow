package agent

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// AssistantSessions is what intake uses: start, resume and send, for
// assistant sessions only. Any other kind, session or run gives
// ErrKindNotAllowed.
//
// Repeated calls never start a second command; a caller that got no answer
// retries with the same key or message identifier.
type AssistantSessions interface {
	// Start creates a session and its first run. The same key returns the same
	// Started. Errors: ErrInvalidRequest, *KeyConflictError (matching
	// ErrKeyConflict), ErrKindNotAllowed, *NotStartedError.
	Start(ctx context.Context, req StartRequest) (Started, error)

	// Resume starts a new run on an idle session. The same key returns the
	// same Started. Errors: ErrInvalidRequest, ErrUnknownSession,
	// ErrSessionRunning, ErrSessionEnded, *KeyConflictError (matching
	// ErrKeyConflict), ErrKindNotAllowed, *NotStartedError.
	Resume(ctx context.Context, req ResumeRequest) (Started, error)

	// Send registers and writes a message and returns without waiting for the
	// delivery confirmation: DeliveryWritten, DeliveryUnknown or
	// DeliveryNotDelivered. The same msg on the same run is not written again
	// and returns its current state, DeliveryConfirmed once confirmed.
	// Errors: ErrInvalidRequest, ErrUnknownRun, ErrKindNotAllowed.
	Send(ctx context.Context, run ids.RunID, msg MessageID, text string) (Delivery, error)
}

// Sessions is what flow uses: every operation on sessions and runs.
//
// Repeated calls never start a second command; a caller that got no answer
// retries with the same key or message identifier.
type Sessions interface {
	// Start creates a session and its first run. The same key returns the same
	// Started. Errors: ErrInvalidRequest, *KeyConflictError (matching
	// ErrKeyConflict), *NotStartedError.
	Start(ctx context.Context, req StartRequest) (Started, error)

	// Resume starts a new run on an idle session, or on an ended architect
	// session, in which case req.EndedArchitect says how. The same key returns
	// the same Started. Errors: ErrInvalidRequest, ErrUnknownSession,
	// ErrSessionRunning, ErrSessionEnded (an ended session of another kind),
	// *KeyConflictError (matching ErrKeyConflict), *NotStartedError.
	Resume(ctx context.Context, req ResumeRequest) (Started, error)

	// Send registers and writes a message and returns without waiting for the
	// delivery confirmation: DeliveryWritten, DeliveryUnknown or
	// DeliveryNotDelivered. The same msg on the same run is not written again
	// and returns its current state, DeliveryConfirmed once confirmed.
	// Errors: ErrInvalidRequest, ErrUnknownRun.
	Send(ctx context.Context, run ids.RunID, msg MessageID, text string) (Delivery, error)

	// RequestStop asks the run to stop. It returns nil when the request was
	// already made or the run already has an outcome. Error: ErrUnknownRun.
	RequestStop(ctx context.Context, run ids.RunID) error

	// Interrupt returns the outcome when the run has already ended, nil when
	// the request was made. Errors: ErrUnknownRun, ErrNotDelivered (the
	// request was not written; the interrupt may already be recorded, and
	// calling again tries the write again).
	Interrupt(ctx context.Context, run ids.RunID) (*Outcome, error)

	// Terminate returns the outcome when the run has already ended, nil when
	// the request was made. Error: ErrUnknownRun.
	Terminate(ctx context.Context, run ids.RunID) (*Outcome, error)

	// End ends an idle session; nil when already ended. Errors:
	// ErrUnknownSession, ErrSessionRunning.
	End(ctx context.Context, session ids.SessionID) error

	// AnswerQuestion records an answer from source AnswerFromEngine or
	// AnswerFromUser; an existing answer is kept and returned. Errors:
	// ErrInvalidRequest, ErrUnknownQuestion.
	AnswerQuestion(ctx context.Context, q QuestionID, text string, source AnswerSource) (Answer, error)
}

// RecordReads reads agent's tables. Every method takes the caller's
// transaction as tx; nil means the method opens a read-only one.
type RecordReads interface {
	// Waiter's sequence rises after every committed change to agent's tables,
	// a backfill in the caller's transaction included once that transaction commits.
	changeseq.Waiter

	// RunChanges returns the changes of stream with Seq > after, ascending, at
	// most limit (positive). An unknown project stream gives an empty list.
	// Error: ErrInvalidRequest.
	RunChanges(ctx context.Context, tx *gorm.DB, stream ChangeStream, after uint64, limit int) ([]RunChange, error)

	// Run returns one run. Error: ErrUnknownRun.
	Run(ctx context.Context, tx *gorm.DB, id ids.RunID) (RunRecord, error)

	// Runs returns the runs selected by q ordered by StartedAt, then ID.
	// Error: ErrInvalidRequest.
	Runs(ctx context.Context, tx *gorm.DB, q RunQuery) ([]RunRecord, error)

	// Session returns one session. Error: ErrUnknownSession.
	Session(ctx context.Context, tx *gorm.DB, id ids.SessionID) (SessionRecord, error)

	// Sessions returns the sessions selected by q ordered by CreatedAt, then
	// ID. Error: ErrInvalidRequest.
	Sessions(ctx context.Context, tx *gorm.DB, q SessionQuery) ([]SessionRecord, error)

	// Question returns one question. Error: ErrUnknownQuestion.
	Question(ctx context.Context, tx *gorm.DB, id QuestionID) (QuestionRecord, error)

	// UnansweredQuestions returns the questions without an answer that the
	// sessions of the given items raised, ordered by AskedAt, then ID. Error:
	// ErrInvalidRequest (no item).
	UnansweredQuestions(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]UnansweredQuestion, error)
}

// Reads is everything upper modules read: the records and the two outputs of
// a run, which come from exec and are not read in a transaction.
type Reads interface {
	RecordReads

	// RunOutput returns exec's saved raw output of the run's command from byte
	// from, at most limit bytes of data, with gaps reported as items. It does
	// not wait. Errors: ErrInvalidRequest (non-positive limit, negative
	// position), ErrUnknownRun.
	RunOutput(ctx context.Context, run ids.RunID, stream OutputStream, from int64, limit int) (Output, error)

	// LiveOutput returns the live items of an assistant run after position
	// from. With wait and nothing new it returns when items arrive, the run
	// ends or ctx ends. Errors: ErrInvalidRequest (negative position),
	// ErrUnknownRun, ErrKindNotAllowed (the run is not an assistant's).
	LiveOutput(ctx context.Context, run ids.RunID, from int64, wait bool) (LiveChunk, error)
}

// TelemetrySupport is what telemetry needs from agent.
type TelemetrySupport interface {
	// RunCommands reads the run's transcript through exec, so not in a
	// caller's transaction. An unreadable transcript is reported as Unreadable
	// with a reason, not as an error. Error: ErrUnknownRun.
	RunCommands(ctx context.Context, run ids.RunID) (TranscriptCommands, error)

	// BackfillUsage writes, with source backfill, the usage of a run that has
	// an outcome and no total, and changes no other run; a second backfill of
	// the same run replaces the first. tx is the caller's write transaction;
	// a nil tx or one outside a transaction is refused before any statement
	// with an error wrapping dbtx.ErrNotTransaction and ErrInvalidRequest.
	// agent's change sequence rises after that transaction commits, so the
	// caller opens it with speed's db.Transact; otherwise the error wraps
	// speed's db.ErrNoAfterCommit. Errors: ErrUnknownRun, ErrNotBackfillable
	// (a total or no outcome yet).
	BackfillUsage(ctx context.Context, tx *gorm.DB, run ids.RunID, u UsageBackfill) error
}

// Callers identifies the run behind a call.
type Callers interface {
	// CallerOf returns the caller agent identified for the current request.
	// Error: ErrNoCaller.
	CallerOf(ctx context.Context) (Caller, error)
}
