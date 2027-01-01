package reconcile

import "errors"

// ErrInvalidReason is returned by Service.MarkKnown when the reason is blank
// after trimming or longer than 2,000 bytes.
var ErrInvalidReason = errors.New("reconcile: invalid reason")

// ErrInvalidQuery is returned by Service.Records and Service.RecordsSince when
// the limit is not positive or the cursor was not given by this service.
var ErrInvalidQuery = errors.New("reconcile: invalid query")

// ErrInvalidPosition is returned by Service.RecordsSince when the position is
// greater than the last one the service has given out.
var ErrInvalidPosition = errors.New("reconcile: invalid position")
