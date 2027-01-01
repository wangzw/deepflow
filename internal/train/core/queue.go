package core

import "slices"

func (e *BoardingEntry) unfinished() bool {
	switch e.Status {
	case EntryQueued, EntryBuilding, EntryOnTrain, EntryAwaitingAnswer:
		return true
	}
	return false
}

func onTrain(st SegmentStatus) bool {
	switch st {
	case SegmentAwaitingCheck, SegmentChecking, SegmentPassed, SegmentFailed:
		return true
	}
	return false
}

func (s *State) entryBySequence(seq SequenceNumber) *BoardingEntry {
	for i := range s.Entries {
		if s.Entries[i].Sequence == seq {
			return &s.Entries[i]
		}
	}
	return nil
}

func (s *State) latestEntry(unit UnitRef) *BoardingEntry {
	var latest *BoardingEntry
	for i := range s.Entries {
		if e := &s.Entries[i]; e.Unit == unit && (latest == nil || e.Sequence > latest.Sequence) {
			latest = e
		}
	}
	return latest
}

func (s *State) unfinishedEntry(unit UnitRef) *BoardingEntry {
	for i := range s.Entries {
		if e := &s.Entries[i]; e.Unit == unit && e.unfinished() {
			return e
		}
	}
	return nil
}

// headSegment returns the segment at the front of the train, nil when the train is empty.
func (s *State) headSegment() *Segment {
	var head *Segment
	for i := range s.Segments {
		if g := &s.Segments[i]; onTrain(g.Status) && (head == nil || g.Position < head.Position) {
			head = g
		}
	}
	return head
}

// nextBase is the base of the next regular segment: the tip of the last segment on the train, or the recorded
// tip of the target branch when the train is empty.
func (s *State) nextBase() CommitRef {
	var tail *Segment
	for i := range s.Segments {
		if g := &s.Segments[i]; onTrain(g.Status) && (tail == nil || g.Position > tail.Position) {
			tail = g
		}
	}
	if tail == nil {
		return s.Branch.RecordedTip
	}
	return tail.Tip
}

func (s *State) nextPosition() int {
	next := 1
	for i := range s.Segments {
		next = max(next, s.Segments[i].Position+1)
	}
	return next
}

func (s *State) segmentCount() (onTheTrain int, failed bool) {
	for i := range s.Segments {
		if onTrain(s.Segments[i].Status) {
			onTheTrain++
		}
		if s.Segments[i].Status == SegmentFailed {
			failed = true
		}
	}
	return onTheTrain, failed
}

func (s *State) hasSegmentOnTrain(seq SequenceNumber) bool {
	return slices.ContainsFunc(s.Segments, func(g Segment) bool { return g.Entry == seq && onTrain(g.Status) })
}

// dependencyMet applies the table of "上车队列": a target on another target branch counts only when landed.
func (s *State) dependencyMet(dep Dependency) bool {
	if s.ForeignLanded[dep.Unit] {
		return true
	}
	target := s.latestEntry(dep.Unit)
	if target == nil {
		return false
	}
	if target.Status == EntryLanded {
		return true
	}
	return dep.Step == DependencyBoarded && s.hasSegmentOnTrain(target.Sequence)
}

// dependenciesMet tells whether e's dependencies are met; those of an entry with a land-as-landed base are not read.
func (s *State) dependenciesMet(e *BoardingEntry) bool {
	return e.LandAsLandedBase != "" ||
		!slices.ContainsFunc(e.Dependencies, func(dep Dependency) bool { return !s.dependencyMet(dep) })
}

// awaitingBase tells that e waits for its base to land after an answer to end as landed; once the base has
// landed, a held e no longer waits and counts for the queue head.
func (s *State) awaitingBase(e *BoardingEntry) bool {
	return e.LandAsLandedBase != "" && (!e.Held || !s.baseLanded(e.LandAsLandedBase))
}

// dependenciesLanded tells whether every dependency target of e has landed, whatever step the dependency waits for.
func (s *State) dependenciesLanded(e *BoardingEntry) bool {
	return !slices.ContainsFunc(e.Dependencies, func(dep Dependency) bool {
		return !s.dependencyMet(Dependency{Unit: dep.Unit, Step: DependencyLanded})
	})
}

// queueHead returns the queued entry whose dependencies are met and that does not wait for its base: priority
// before regular and, among priority entries, those not held first, then the lowest sequence number.
func (s *State) queueHead() *BoardingEntry {
	var head *BoardingEntry
	for i := range s.Entries {
		e := &s.Entries[i]
		if e.Status != EntryQueued || s.awaitingBase(e) || !s.dependenciesMet(e) {
			continue
		}
		if head == nil || headRank(e) < headRank(head) || headRank(e) == headRank(head) && e.Sequence < head.Sequence {
			head = e
		}
	}
	return head
}

// headRank orders the candidates for the queue head: priority entries that are not held, then held priority
// entries, then regular ones.
func headRank(e *BoardingEntry) int {
	switch {
	case e.Priority != PriorityHigh:
		return 2
	case e.Held:
		return 1
	}
	return 0
}

// buildMayStart reports the conditions for starting a build that do not depend on the entry.
func (s *State) buildMayStart() bool {
	if s.Paused || s.Branch.Broken || s.Branch.Missing {
		return false
	}
	count, failed := s.segmentCount()
	return count < s.Params.MaxSegments && !failed && (count > 0 || !s.fetchedTipDiffers())
}

// fetchedTipDiffers tells that a fetch found the target branch away from the recorded tip and no observation has
// settled it since.
func (s *State) fetchedTipDiffers() bool {
	return s.Branch.FetchedTip != "" && s.Branch.FetchedAgainst == s.Branch.RecordedTip
}

// urgentMayStart reports the conditions for starting an urgent build that do not depend on the entry.
func (s *State) urgentMayStart() bool {
	return s.Branch.Broken && !s.Branch.Missing && !s.Paused && !s.fetchedTipDiffers()
}

func (d *decider) reject(err error) {
	d.reply = &Reply{Err: err}
}

func (d *decider) submit(in Submit) {
	if in.Commits.To == "" || in.Commits.From == in.Commits.To {
		d.reject(ErrEmptyCommitRange)
		return
	}
	if e := d.state.latestEntry(in.Unit); e != nil {
		switch {
		case e.Status == EntryAlighted && e.Build != nil:
			d.reject(ErrLocationNotYielded)
			return
		case e.Status == EntryLanded:
			d.reply = &Reply{Outcome: EntryLanded, Unchanged: true}
			return
		}
	}
	if e := d.state.unfinishedEntry(in.Unit); e != nil {
		if e.Approval != in.Approval {
			d.reject(ErrOtherUnfinishedEntry)
			return
		}
		d.reply = &Reply{Unchanged: true, Sequence: e.Sequence}
		return
	}
	d.reply = &Reply{Sequence: d.state.NextSequence}
	d.state.Entries = append(d.state.Entries, BoardingEntry{
		Sequence:     d.state.NextSequence,
		Unit:         in.Unit,
		Approval:     in.Approval,
		Urgent:       in.Urgent,
		Priority:     in.Priority,
		Commits:      in.Commits,
		Dependencies: slices.Clone(in.Dependencies),
		Location:     in.Location,
		Status:       EntryQueued,
		Since:        d.now,
	})
	d.state.NextSequence++
}
