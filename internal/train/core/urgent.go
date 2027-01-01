package core

// passedOver tells whether urgent entry e does not hold up the urgent entries after it: its dependencies have not
// all landed, it awaits an answer, or it is held.
func (s *State) passedOver(e *BoardingEntry) bool {
	return e.Held || e.Status == EntryAwaitingAnswer || !s.dependenciesLanded(e)
}

// urgentNext returns the urgent boarding entry whose build may start now: the first by priority, then sequence
// number, of the queued urgent entries not passed over. It returns nil while an urgent entry not passed over is
// building or has a segment on the train, and when urgentMayStart does not hold.
func (s *State) urgentNext() *BoardingEntry {
	if !s.urgentMayStart() {
		return nil
	}
	var next *BoardingEntry
	for i := range s.Entries {
		e := &s.Entries[i]
		if !e.Urgent || !e.unfinished() || s.passedOver(e) {
			continue
		}
		if e.Status != EntryQueued || s.hasSegmentOnTrain(e.Sequence) {
			return nil
		}
		if next == nil || e.Priority == PriorityHigh && next.Priority != PriorityHigh {
			next = e
		}
	}
	return next
}

// urgeOnTrain turns an urgent entry's regular segment on the train into an urgent segment at the head, and voids it
// with the segments behind it elsewhere, so the entry rebuilds as urgent. It leaves alone a segment with a landing
// intent, an entry that awaits an answer or is held, and every segment while the project is paused.
func (d *decider) urgeOnTrain() {
	s := &d.state
	if s.Paused {
		return
	}
	for n, i := range s.trainOrder() {
		g := &s.Segments[i]
		e := s.entryBySequence(g.Entry)
		if g.Urgent || e == nil || !e.Urgent || e.Held || e.Status == EntryAwaitingAnswer || g.Landing != "" {
			continue
		}
		if n == 0 {
			g.Urgent = true
			continue
		}
		d.voidFrom(g, VoidRebuildAsUrgent, NextRequeue)
		return
	}
}
