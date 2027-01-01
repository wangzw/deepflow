package reconcile

import "time"

// serviceDownIntervals is the number of alive intervals that may pass
// without a record before the gap counts as the service not running.
const serviceDownIntervals = 3

// ServiceDownPeriod returns the period in which the service did not run,
// between the last recorded alive instant last and now. A zero last (nothing
// recorded yet) gives no period. At startup any gap gives a period; while
// running, only a gap longer than three intervals does. The times are
// compared and returned as wall clock: monotonic readings are dropped, so a
// host sleep counts. A now that is not after last gives no period.
func ServiceDownPeriod(last, now time.Time, interval time.Duration, startup bool) (Period, bool) {
	if last.IsZero() {
		return Period{}, false
	}
	last, now = last.Round(0), now.Round(0)
	gap := now.Sub(last)
	if !now.After(last) {
		return Period{}, false
	}
	if !startup && gap <= serviceDownIntervals*interval {
		return Period{}, false
	}
	return Period{Kind: PeriodServiceNotRunning, Start: last, End: &now}, true
}

// ServiceDownPeriodOf is ServiceDownPeriod over the snapshot's LastAlive, Now
// and Interval.
func ServiceDownPeriodOf(s Snapshot, startup bool) (Period, bool) {
	return ServiceDownPeriod(s.LastAlive, s.Now, s.Interval, startup)
}
