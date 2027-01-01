package intake

import (
	"context"
	"testing"

	"github.com/vislake/speed/pkg/tenant"
)

// Exports of the control-result reader and its doubles for the external test
// package.
type (
	ControlResultReader = controlResultReader
	ControlFeed         = fakeControlFeed
	ControlFeedResult   = controlFeedResult
	ControlFeedRead     = controlFeedRead
	ControlRoster       = fakeControlRoster
)

const (
	ControlResultsSource     = controlResultsSource
	ControlResultsPageSize   = controlResultsPageSize
	ControlResultsRetryDelay = controlResultsRetryDelay
	ControlResultsLogMessage = controlResultsLogMessage
)

var NewControlResultReader = newControlResultReader

// RunControlResults calls r's run.
func RunControlResults(ctx context.Context, r *ControlResultReader) error { return r.run(ctx) }

// CatchUpControlResults catches r up once and reports whether every tenant
// was read without a failure.
func CatchUpControlResults(ctx context.Context, r *ControlResultReader) bool { return r.catchUp(ctx) }

// AddControlResults appends rs to tenant id's results in f.
func AddControlResults(f *ControlFeed, id tenant.ID, rs ...ControlFeedResult) { f.add(id, rs...) }

// FailControlFeed makes every read of f return err; nil ends the failure.
func FailControlFeed(f *ControlFeed, err error) { f.fail(err) }

// StallControlFeed makes pages of f with results keep the position read
// after as their Next while on is true.
func StallControlFeed(f *ControlFeed, on bool) { f.stall(on) }

// ControlFeedReads returns the reads f received.
func ControlFeedReads(f *ControlFeed) []ControlFeedRead { return f.readCalls() }

// NewControlRoster returns a roster of tenants that enters them for t.
func NewControlRoster(t testing.TB, tenants ...tenant.Tenant) *ControlRoster {
	return &fakeControlRoster{t: t, tenants: tenants}
}

// ControlRosterEntered returns the tenants r entered.
func ControlRosterEntered(r *ControlRoster) []tenant.ID { return r.enteredTenants() }
