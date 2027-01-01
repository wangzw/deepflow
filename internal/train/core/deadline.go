package core

import "time"

// runningFor is how long the failure deadline of r has counted by now.
func (r *TrainReport) runningFor(now time.Time) time.Duration {
	t := now.Sub(r.IssuedAt) - r.Stopped
	if !r.StoppedSince.IsZero() {
		t -= now.Sub(r.StoppedSince)
	}
	return t
}

// clockStopped tells whether the failure deadline of r stands still: r is unanswered and its entry unfinished and
// held, or the project paused.
func (s *State) clockStopped(r *TrainReport) bool {
	e := s.entryBySequence(r.Entry)
	return r.Answer == nil && e != nil && e.unfinished() && (e.Held || s.Paused)
}

// updateDeadlineClocks ends both Apply and Round: a clock that starts to stand still records this moment, and one
// that counts again adds the time it stood still to Stopped.
func (d *decider) updateDeadlineClocks() {
	for i := range d.state.Reports {
		r := &d.state.Reports[i]
		switch stop := d.state.clockStopped(r); {
		case stop && r.StoppedSince.IsZero():
			r.StoppedSince = d.now
		case !stop && !r.StoppedSince.IsZero():
			r.Stopped += d.now.Sub(r.StoppedSince)
			r.StoppedSince = time.Time{}
		}
	}
}

// expireFailures is the end of step 3 of a round: a segment on the train, failed or passed with a refused-landing
// report, whose entry awaits the unanswered report past the failure deadline is voided with the segments behind it;
// its entry keeps waiting and the report stays valid.
func (d *decider) expireFailures() {
	for _, i := range d.state.trainOrder() {
		g := &d.state.Segments[i]
		if g.Status != SegmentFailed && g.Status != SegmentPassed {
			continue
		}
		e := d.state.entryBySequence(g.Entry)
		if e == nil || e.Status != EntryAwaitingAnswer || e.Held || d.state.Paused {
			continue
		}
		r := d.state.reportByNumber(e.Report)
		if r == nil || r.Answer != nil || r.runningFor(d.now) < d.state.Params.FailureDeadline {
			continue
		}
		if g.Status == SegmentFailed || r.Reason == ReasonLandingRefused {
			d.voidFrom(g, VoidDeadline, NextAwaitAnswer)
		}
	}
}
