package reconcile

import (
	"context"
	"time"

	"gorm.io/gorm"
)

// StoredPeriods reads reconcile's own stored state in the caller's
// transaction; it never opens one. The store of reconcile's tables
// implements it.
type StoredPeriods interface {
	// Periods returns reconcile's stored periods that are open or ended
	// after endedAfter, or the store's error unchanged.
	Periods(ctx context.Context, tx *gorm.DB, endedAfter time.Time) ([]Period, error)
	// LastAlive returns the latest alive instant stored, the zero time when
	// none is, or the store's error unchanged.
	LastAlive(ctx context.Context, tx *gorm.DB) (time.Time, error)
}

// periodBound returns the endedAfter passed to StoredPeriods.Periods: the
// earliest instant of the facts that a timed row of the stall list in
// design-reconcile measures a wait from (its start column), never later than
// now, and now when the facts hold none. Zero and nil instants are ignored.
// A period that ended at or before the bound overlaps no measured wait, so
// leaving it out changes no judgement; a judgement that measures a wait from
// an instant not read here must add it here.
func periodBound(now time.Time, flow FlowFacts, agent AgentFacts, train TrainFacts, external ExternalFacts) time.Time {
	bound := now
	at := func(t time.Time) {
		if !t.IsZero() && t.Before(bound) {
			bound = t
		}
	}
	atPtr := func(t *time.Time) {
		if t != nil {
			at(*t)
		}
	}

	for _, r := range agent.Runs {
		at(r.StartedAt)
		atPtr(r.LastOutputAt)
		atPtr(r.StopSentAt)
	}
	for _, a := range flow.Actions {
		at(a.CreatedAt)
		if a.Retrying {
			at(a.FirstFailureAt)
		}
	}
	for _, i := range flow.Items {
		at(i.Since)
	}
	for _, e := range train.Entries {
		at(e.Since)
	}
	for _, s := range train.Segments {
		atPtr(s.CheckStartedAt)
	}
	for _, b := range train.Blocked {
		at(b.FirstFailureAt)
	}
	for _, p := range external.Projects {
		atPtr(p.LastSuccessAt)
	}
	return bound
}
