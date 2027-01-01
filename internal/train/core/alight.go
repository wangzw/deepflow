package core

import "time"

// firstSegment returns the segment of the entry nearest the front of the train, nil when it has none on the train.
func (s *State) firstSegment(seq SequenceNumber) *Segment {
	for _, i := range s.trainOrder() {
		if s.Segments[i].Entry == seq {
			return &s.Segments[i]
		}
	}
	return nil
}

// alight executes an alight by the state of the unit's latest boarding entry, per the table of "下车".
func (d *decider) alight(in Alight) {
	e := d.state.latestEntry(in.Unit)
	if e == nil {
		d.reject(ErrUnitNotSubmitted)
		return
	}
	d.reply = &Reply{}
	if e.Status == EntryLanded || e.Status == EntryAlighted {
		d.reply.Outcome = e.Status
		return
	}
	g := d.state.firstSegment(e.Sequence)
	if g != nil && d.state.landingIn(e.Sequence) {
		d.reject(ErrLandingInProgress)
		return
	}
	if g != nil {
		d.voidFrom(g, VoidAlight, NextEnd)
	}
	e.Status, e.Since = EntryAlighted, d.now
	e.Held, e.HeldAt, e.BlockingSince = false, time.Time{}, time.Time{}
	if e.Build == nil || e.Build.StepKey == "" {
		d.finishAlight(e)
	}
}

func (s *State) landingIn(seq SequenceNumber) bool {
	for i := range s.Segments {
		if g := &s.Segments[i]; g.Entry == seq && onTrain(g.Status) && g.Landing != "" {
			return true
		}
	}
	return false
}

// finishAlight runs once no script step of the train runs on the alighted entry's build location: it deletes a
// pushed branch and appends the entry's last event.
func (d *decider) finishAlight(e *BoardingEntry) {
	e.HoldYieldPending = false
	if e.Build != nil {
		if e.Build.Branch != "" {
			d.cleanup("", e.Build.Branch)
		}
		e.Build = nil
	}
	d.events = append(d.events, Yielded{Unit: e.Unit, Approval: e.Approval, Cause: YieldAlight})
}
