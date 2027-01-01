package core

import "time"

func ended(e *BoardingEntry) bool {
	return e.Status == EntryLanded || e.Status == EntryAlighted
}

// hold puts the unit's boarding entry on hold. The entry's "已让出" is appended at once, or when the script step
// that runs on its build location ends.
func (d *decider) hold(in Hold) {
	e := d.state.latestEntry(in.Unit)
	if e == nil {
		d.reject(ErrUnitNotSubmitted)
		return
	}
	d.reply = &Reply{}
	if ended(e) {
		d.reply.Outcome = e.Status
		return
	}
	if e.Held {
		return
	}
	e.Held, e.HeldAt = true, d.now
	if e.Build != nil && e.Build.StepKey != "" {
		e.HoldYieldPending = true
	} else {
		d.events = append(d.events, yieldEvent(e, YieldHold))
	}
	d.markBlocking()
}

// release lifts the hold of the unit's boarding entry and carries out what was recorded meanwhile.
func (d *decider) release(in Release) {
	e := d.state.latestEntry(in.Unit)
	if e == nil {
		d.reject(ErrUnitNotSubmitted)
		return
	}
	d.reply = &Reply{}
	if ended(e) {
		d.reply.Outcome = e.Status
		return
	}
	if !e.Held {
		return
	}
	if e.HoldYieldPending {
		d.reject(ErrLocationNotYielded)
		return
	}
	for i := range d.state.Reports {
		if r := &d.state.Reports[i]; r.Entry == e.Sequence && r.Answer == nil {
			from := e.HeldAt
			if r.IssuedAt.After(from) {
				from = r.IssuedAt
			}
			r.Stopped += d.now.Sub(from)
		}
	}
	e.Held, e.HeldAt, e.BlockingSince = false, time.Time{}, time.Time{}
	d.applyRecordedAnswer(e)
	if e.Status == EntryBuilding && e.Build != nil && e.Build.Base != d.state.nextBase() {
		d.requeueBuild(e)
	}
	d.markBlocking()
}

// applyRecordedAnswer carries out the answer recorded while the entry was on hold.
func (d *decider) applyRecordedAnswer(e *BoardingEntry) {
	r := d.state.reportByNumber(e.Report)
	if e.Report == 0 || r == nil || r.Answer == nil {
		return
	}
	e.Report = 0
	if r.Answer.Fix != nil {
		e.Fix = clonePtr(r.Answer.Fix, FixedSegment.clone)
	}
	e.Status, e.Since = EntryQueued, d.now
	if g := d.state.firstSegment(e.Sequence); g != nil {
		d.voidFrom(g, VoidAnswer, NextRequeue)
	}
}

// stepEnded runs when the script step on an entry's build location ends and the entry has a yield pending.
func (d *decider) stepEnded(e *BoardingEntry) {
	switch {
	case e.Status == EntryAlighted:
		d.finishAlight(e)
	case e.HoldYieldPending:
		e.HoldYieldPending = false
		d.events = append(d.events, yieldEvent(e, YieldHold))
	}
}

func yieldEvent(e *BoardingEntry, cause YieldCause) Yielded {
	return Yielded{Unit: e.Unit, Approval: e.Approval, Cause: cause, NotRestored: e.RestorePending}
}

// requeueBuild gives up the build in progress: the entry queues again and a pushed branch is deleted.
func (d *decider) requeueBuild(e *BoardingEntry) {
	b := e.Build
	e.Status, e.Since, e.Build = EntryQueued, d.now, nil
	if b.Branch != "" {
		d.cleanup("", b.Branch)
	}
}

// yieldsSlot tells whether the held building entry gives up the build slot: its step is done and a priority entry
// that is not held can start.
func (d *decider) yieldsSlot(e *BoardingEntry) bool {
	if e.Build.StepKey != "" {
		return false
	}
	h := d.state.queueHead()
	return h != nil && h.Priority == PriorityHigh && !h.Held && d.state.buildMayStart()
}

// yieldTrain voids the segments from the first held one on the train for a priority entry once the preparation has
// succeeded. It reports whether the preparation is under way, during which no build may start.
func (d *decider) yieldTrain() bool {
	first, head := d.state.yieldTarget()
	if first == nil {
		d.state.YieldPreparation = nil
		return false
	}
	if !d.prepared(first.ID, head) {
		return true
	}
	d.voidFrom(first, VoidYieldedToPriority, NextRequeue)
	return false
}

// yieldTarget returns the first held segment on the train and the priority entry the segments from it are to be
// voided for, per the first three conditions of "上车队列"; a nil segment when they do not hold.
func (s *State) yieldTarget() (*Segment, SequenceNumber) {
	var first *Segment
	for _, i := range s.trainOrder() {
		if e := s.entryBySequence(s.Segments[i].Entry); e != nil && e.Held {
			first = &s.Segments[i]
			break
		}
	}
	if first == nil || first.Landing != "" {
		return nil, 0
	}
	t := s.Clone()
	for _, i := range t.trainOrder() {
		g := &t.Segments[i]
		if g.Position < first.Position {
			continue
		}
		g.Status = SegmentVoided
		if e := t.entryBySequence(g.Entry); e != nil && e.Status != EntryAwaitingAnswer {
			e.Status = EntryQueued
		}
	}
	h := t.queueHead()
	if h == nil || h.Priority != PriorityHigh || h.Held || !t.buildMayStart() {
		return nil, 0
	}
	return first, h.Sequence
}

// occupies tells whether e holds a place that others wait for: the build slot, a segment on the train, or the
// head of the boarding queue.
func (s *State) occupies(e *BoardingEntry) bool {
	if e.Status == EntryBuilding || s.hasSegmentOnTrain(e.Sequence) {
		return true
	}
	if e.Status != EntryQueued || awaitingBase(e) || !s.dependenciesMet(e) {
		return false
	}
	for i := range s.Entries {
		o := &s.Entries[i]
		if o == e || o.Status != EntryQueued || awaitingBase(o) || o.Sequence > e.Sequence || !s.dependenciesMet(o) {
			continue
		}
		if e.Priority != PriorityHigh && o.Priority != PriorityHigh || e.Priority == PriorityHigh && o.Held && o.Priority == PriorityHigh {
			return false
		}
	}
	return true
}

// markBlocking is step 8 of a round: a held entry that occupies a place has a blocking time, kept while it
// occupies one without a break.
func (d *decider) markBlocking() {
	s := &d.state
	for i := range s.Entries {
		e := &s.Entries[i]
		switch {
		case !e.Held || !e.unfinished() || !s.occupies(e):
			e.BlockingSince = time.Time{}
		case e.BlockingSince.IsZero():
			e.BlockingSince = d.now
		}
	}
}
