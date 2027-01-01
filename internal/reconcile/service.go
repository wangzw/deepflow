package reconcile

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Service is the read interface that the upper modules call.
//
// The tenant is the one in ctx; a ctx without a tenant makes a method return
// the tenant package's ErrNoTenantInContext unchanged. In the methods that
// take tx, a nil tx means the method opens a read-only transaction itself
// (dbtx.ReadOnly); a non-nil tx is the caller's transaction and is used as is.
// A read fails as a whole and never returns half of a result. Any error other
// than those documented on a method is a module failure.
//
// The change sequence of the embedded Waiter advances after a check, a
// MarkKnown or a stall record changes what the methods return.
type Service interface {
	changeseq.Waiter

	// Current returns the anomalies that are present now: the stored part,
	// which is the result of the last successful check, composed in one
	// transaction with the stall records of flow. CheckedAt is zero until a
	// check has succeeded.
	Current(ctx context.Context, tx *gorm.DB) (CurrentAnomalies, error)

	// WaitingUnits returns what each open unit waits for, as of the last
	// successful check. CheckedAt is zero until a check has succeeded.
	WaitingUnits(ctx context.Context, tx *gorm.DB) (WaitingUnits, error)

	// Records returns a page of the records of anomalies, present and
	// cleared, newest appearance first. It returns ErrInvalidQuery for a
	// non-positive limit or a cursor that this service did not give.
	Records(ctx context.Context, tx *gorm.DB, q RecordQuery) (RecordPage, error)

	// RecordsSince returns at most limit changes of records that came after
	// the position, in commit order. Last is the position to pass next time;
	// it equals after when there is nothing newer. It returns ErrInvalidQuery
	// for a non-positive limit and ErrInvalidPosition for a position greater
	// than the last one given out.
	RecordsSince(ctx context.Context, tx *gorm.DB, after Position, limit int) (RecordChanges, error)

	// LastPosition returns the position of the newest appearance or clearing
	// of a record, zero before the first. RecordsSince accepts it.
	LastPosition(ctx context.Context, tx *gorm.DB) (Position, error)

	// MarkKnown marks the present anomaly with the key as known, with the
	// reason. It touches only the known flag and the reason, and is
	// idempotent: repeated calls give the same state, and the reason is the
	// last one. An anomaly that is not present is not an error, see
	// NoSuchAnomaly. It opens its own transaction. It returns
	// ErrInvalidCauseKey when key does not parse and ErrInvalidReason when
	// the reason is blank after trimming or longer than 2,000 bytes.
	MarkKnown(ctx context.Context, key CauseKey, reason string) (MarkKnownResult, error)
}

// Source says who found an anomaly.
type Source int

// The sources of an anomaly. The zero value is SourceUnknown, which nothing
// produces.
const (
	SourceUnknown Source = iota
	// SourceReconcile is an anomaly that a check of reconcile found.
	SourceReconcile
	// SourceStallRecord is a stall record of the engine.
	SourceStallRecord
	// SourceStalledRun is a run that stalled.
	SourceStalledRun
)

var sourceNames = [...]string{
	SourceUnknown:     "unknown",
	SourceReconcile:   "reconcile",
	SourceStallRecord: "stall-record",
	SourceStalledRun:  "stalled-run",
}

// String returns the stable text of the source.
func (s Source) String() string { return enumName(sourceNames[:], int(s)) }

// Valid reports whether s is a source other than the zero value.
func (s Source) Valid() bool { return s > SourceUnknown && int(s) < len(sourceNames) }

// Known is the mark that a user put on an anomaly.
type Known struct {
	Reason string
	At     time.Time
}

// Affected is one object that an anomaly touches.
type Affected struct {
	Object  Object
	Waiting []WaitFact
	Since   time.Time
	// LastError is the last error text seen, empty when none.
	LastError string
}

// Anomaly is a situation that has lasted without anyone handling it.
type Anomaly struct {
	Key    CauseKey
	Source Source
	// StopsDispatch is carried, not derived: for engine records the engine
	// says whether the situation stops dispatch.
	StopsDispatch bool
	// Affected lists the objects that the anomaly touches. For a key whose
	// argument is a digest, such as a wait-cycle key, it is the full list
	// of items behind the digest, one entry per item.
	Affected []Affected
	Since    time.Time
	// Known is nil when nobody marked the anomaly.
	Known *Known
}

// CurrentAnomalies is the result of Service.Current.
type CurrentAnomalies struct {
	// Anomalies is sorted by Since, then by Key, so equal reads are equal.
	Anomalies []Anomaly
	// CheckedAt is the time of the last successful check, zero when none.
	CheckedAt time.Time
}

// End is where a chain of waits ends.
type End struct {
	Class EndClass
	Kind  EndKind
	// Object is zero when the kind has none.
	Object Object
	// Pending is the pending item of EndUserAnswer, zero for other kinds.
	Pending ids.PendingID
	// Until is the instant of EndTimedResume, zero for other kinds.
	Until time.Time
	Since time.Time
}

// WaitingUnit is one unit and what it waits for.
type WaitingUnit struct {
	// Unit is an object of kind ObjectItem.
	Unit   Object
	Direct []WaitFact
	Ends   []End
	// Via lists the items that the chain passes through.
	Via []ids.ItemID
}

// WaitingUnits is the result of Service.WaitingUnits.
type WaitingUnits struct {
	Units []WaitingUnit
	// CheckedAt is the time of the last successful check, zero when none.
	CheckedAt time.Time
}

// Position is the order in which records of a tenant appeared and cleared.
// Zero means before the first; a positive value is the position of one
// appearance or clearing, and later events have greater values.
type Position uint64

// Record is the stored history of one appearance of an anomaly.
type Record struct {
	Key    CauseKey
	Source Source
	// Affected is as in Anomaly, the full list of items behind a digest key
	// included.
	Affected []Affected
	Since    time.Time
	// AppearedAt and LastSeenAt are the times of the check that first and
	// last saw the anomaly.
	AppearedAt time.Time
	LastSeenAt time.Time
	// ClearedAt is nil while the anomaly is present.
	ClearedAt   *time.Time
	AppearedPos Position
	// ClearedPos is zero while the anomaly is present.
	ClearedPos Position
	Known      *Known
}

// RecordQuery selects records for Service.Records. A zero filter does not
// filter.
type RecordQuery struct {
	Project ids.ProjectID
	Key     CauseKey
	Known   *bool
	Present *bool
	// Cursor is the Next of an earlier page, empty for the first page.
	Cursor string
	// Limit is the page size and must be positive.
	Limit int
}

// RecordPage is the result of Service.Records.
type RecordPage struct {
	// Records are sorted by appearance time, newest first.
	Records []Record
	// Total is the number of records that match the query.
	Total int
	// Next is the cursor of the next page, empty on the last page.
	Next string
}

// RecordChangeKind says what happened to a record.
type RecordChangeKind int

// The kinds of record change. The zero value is RecordChangeUnknown, which
// nothing produces.
const (
	RecordChangeUnknown RecordChangeKind = iota
	RecordAppeared
	RecordCleared
)

var recordChangeKindNames = [...]string{
	RecordChangeUnknown: "unknown",
	RecordAppeared:      "appeared",
	RecordCleared:       "cleared",
}

// String returns the stable text of the kind.
func (k RecordChangeKind) String() string { return enumName(recordChangeKindNames[:], int(k)) }

// Valid reports whether k is a kind other than the zero value.
func (k RecordChangeKind) Valid() bool {
	return k > RecordChangeUnknown && int(k) < len(recordChangeKindNames)
}

// RecordChange is one appearance or clearing of a record.
type RecordChange struct {
	Pos    Position
	Kind   RecordChangeKind
	Record Record
}

// RecordChanges is the result of Service.RecordsSince.
type RecordChanges struct {
	// Changes are in commit order.
	Changes []RecordChange
	// Last is the position to pass next time.
	Last Position
}

// MarkKnownOutcome is the outcome of Service.MarkKnown.
type MarkKnownOutcome int

// The outcomes of MarkKnown. The zero value is MarkKnownOutcomeUnknown, which
// nothing produces.
const (
	MarkKnownOutcomeUnknown MarkKnownOutcome = iota
	// MarkedKnown means the anomaly was not known and now is.
	MarkedKnown
	// ReasonUpdated means the anomaly was already known and has a new reason.
	ReasonUpdated
	// NoSuchAnomaly means no anomaly with the key is present.
	NoSuchAnomaly
)

var markKnownOutcomeNames = [...]string{
	MarkKnownOutcomeUnknown: "unknown",
	MarkedKnown:             "marked-known",
	ReasonUpdated:           "reason-updated",
	NoSuchAnomaly:           "no-such-anomaly",
}

// String returns the stable text of the outcome.
func (o MarkKnownOutcome) String() string { return enumName(markKnownOutcomeNames[:], int(o)) }

// Valid reports whether o is an outcome other than the zero value.
func (o MarkKnownOutcome) Valid() bool {
	return o > MarkKnownOutcomeUnknown && int(o) < len(markKnownOutcomeNames)
}

// MarkKnownResult is the result of Service.MarkKnown.
type MarkKnownResult struct {
	// Applied is false only for NoSuchAnomaly.
	Applied bool
	Outcome MarkKnownOutcome
}
