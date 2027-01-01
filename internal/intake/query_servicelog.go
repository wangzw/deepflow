package intake

import (
	"context"
	"time"
)

// ServiceLog reads the service log for the query_output tool. It is exported
// because host, which keeps the log, sits above intake and implements it
// through an adapter that intake's assembly builds.
//
// The service log is service-wide. Read returns records of the tenant in the
// context only; records of another tenant are skipped.
type ServiceLog interface {
	// Read returns one page of records from req.From, in log order, without
	// waiting. It returns an error matching ErrQueryBadOffset for a position
	// it did not produce or a request it refuses.
	Read(ctx context.Context, req QueryLogRequest) (QueryLogPage, error)
}

// QueryLogRequest selects the records ServiceLog.Read returns.
type QueryLogRequest struct {
	// From is empty to start at the oldest retained record, or a position an
	// earlier page returned.
	From string
	// Limit is the most bytes of record data one page returns.
	Limit int
	// Since is inclusive and Until exclusive; a zero time leaves that side open.
	Since, Until time.Time
	// Module is the exact module of the records wanted; empty means any.
	Module string
	// Contains is text the whole record must contain; empty means any.
	Contains string
}

// QueryLogPage is one page of the service log.
type QueryLogPage struct {
	Items []QueryLogItem
	// Next is the position after the last record scanned, matching or not.
	Next string
	// AtEnd reports that the scan reached the end of the log. A filtered page
	// can be empty with AtEnd false; the caller continues from Next.
	AtEnd bool
}

// QueryLogItem is one record or one gap of the service log.
type QueryLogItem struct {
	// Position is where the record starts; empty for a gap.
	Position string
	// Record is one whole JSON line without its newline.
	Record []byte
	// Truncated reports that Record was cut to the request's Limit.
	Truncated bool
	// Gap reports that records after the requested position are no longer
	// kept; reading goes on at the oldest kept record.
	Gap bool
}
