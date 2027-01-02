package core

import "slices"

// observeKey is the key of an observation of target issued while tip is the recorded tip. A result read before the
// recorded tip moved carries an older key, so it no longer counts. The target branches of a project share one set of
// action keys and may stand at one tip, so the key names the branch.
func observeKey(target BranchRef, tip CommitRef) ActionKey {
	return ActionKey("tip/" + string(target) + "/" + string(tip))
}

// observe issues one observation of the target branch; it serves steps 1, 2 and 4 of a round.
func (d *decider) observe() {
	r := d.state.observation()
	d.state.Branch.TipRead = r.Key()
	d.actions = append(d.actions, r)
}

// observation is the observation of the target branch that s asks for.
func (s *State) observation() ReadTip {
	r := ReadTip{
		keyed: keyed{observeKey(s.Branch.Name, s.Branch.RecordedTip)}, Target: s.Branch.Name,
		Recorded: s.Branch.RecordedTip, ChecksOf: s.Branch.RecordedTip,
	}
	for _, i := range s.trainOrder() {
		g := &s.Segments[i]
		r.Candidates = appendNew(r.Candidates, g.Tip)
		r.Branches = append(r.Branches, BranchTip{Branch: g.Branch, Tip: g.Tip})
	}
	for _, g := range s.voidedOfUnfinished() {
		r.Candidates = appendNew(r.Candidates, g.Tip)
	}
	r.Candidates = appendNew(r.Candidates, s.Branch.RecordedTip)
	for i := range s.Entries {
		if e := &s.Entries[i]; e.Status == EntryQueued && e.LandAsLandedBase != "" {
			if _, known := s.baseOnTarget(e.LandAsLandedBase); !known {
				r.Candidates = appendNew(r.Candidates, e.LandAsLandedBase)
			}
		}
	}
	return r
}

func appendNew(s []CommitRef, c CommitRef) []CommitRef {
	if slices.Contains(s, c) {
		return s
	}
	return append(s, c)
}

// voidedOfUnfinished returns the voided segments of the unfinished boarding entries, in identifier order.
func (s *State) voidedOfUnfinished() []*Segment {
	var v []*Segment
	for i := range s.Segments {
		g := &s.Segments[i]
		if e := s.entryBySequence(g.Entry); g.Status == SegmentVoided && e != nil && e.unfinished() {
			v = append(v, g)
		}
	}
	return v
}

// voidedOn returns the first voided segment of entry seq whose tip on tells to be on the target branch.
func (s *State) voidedOn(seq SequenceNumber, on map[CommitRef]bool) *Segment {
	for _, g := range s.voidedOfUnfinished() {
		if g.Entry == seq && on[g.Tip] {
			return g
		}
	}
	return nil
}

// tipReadDone handles an observation of the target branch in the order of steps 1, 2 and 4 of a round: a missing
// or reappearing branch, the landing in progress, an external change, the segment branches, then the conclusion of
// the checks of the recorded tip. A read tip that is the recorded tip once handled clears the tip a fetch found
// instead and judges the land-as-landed bases the state cannot place. A result of another observation changes
// nothing. A result that misses a commit the handling needs, because the train changed since the observation was
// issued, is dropped; the observation is issued again.
func (d *decider) tipReadDone(in TipReadDone) {
	b := &d.state.Branch
	if in.Key == "" || in.Key != b.TipRead {
		return
	}
	b.TipRead = ""
	checked := b.RecordedTip
	if !in.Exists {
		d.targetMissing()
		return
	}
	on := make(map[CommitRef]bool, len(in.Commits))
	for _, c := range in.Commits {
		on[c.Commit] = c.On
	}
	head := d.state.headSegment()
	landing := head != nil && head.Landing != ""
	switch {
	case b.Missing:
		if !d.externalChange(in.Tip, on) {
			return
		}
	case landing && in.Tip == head.Tip:
		d.land(head)
	case in.Tip == b.RecordedTip:
		if landing && head.LandingUnknown {
			d.fastForwardAgain(head)
		}
	case !d.externalChange(in.Tip, on):
		return
	}
	if in.Tip == b.RecordedTip {
		b.FetchedTip, b.FetchedAgainst = "", ""
		d.judgeBases(on)
	}
	d.verifySegmentBranches(in.Branches)
	d.watchBreakage(checked, in.TipPassed, in.TipFailures)
}

// externalChange handles a read tip that differs from the recorded tip and is not the tip of the segment landing,
// and a branch that exists again after it was found missing, per "目标分支被外部改动": the segments on the train
// whose tips are on the branch land in train order, the rest are voided, the unfinished boarding entries with a
// voided segment on the branch land with it, and the read tip is recorded. A recorded tip no longer on the branch,
// and a branch that exists again, start the rollback walk; a walk in progress starts again. It reports false,
// changing nothing, when on lacks a commit it needs.
//
// It waits, changing nothing, while the fast-forward of a landing intent is in flight (property 8), and while a
// script step runs for an entry it would land: the landing gives the build location back to the caller.
func (d *decider) externalChange(tip CommitRef, on map[CommitRef]bool) bool {
	s := &d.state
	head := s.headSegment()
	if head != nil && head.Landing != "" && !head.LandingUnknown {
		return true
	}
	from := s.Branch.RecordedTip
	if _, ok := on[from]; !ok {
		return false
	}
	voided := s.voidedOfUnfinished()
	for _, i := range s.trainOrder() {
		if _, ok := on[s.Segments[i].Tip]; !ok {
			return false
		}
	}
	for _, g := range voided {
		if _, ok := on[g.Tip]; !ok {
			return false
		}
	}
	for _, g := range voided {
		if e := s.entryBySequence(g.Entry); on[g.Tip] && e.Build != nil && e.Build.StepKey != "" {
			return true
		}
	}
	rewound := s.Branch.Missing || !on[from]
	if head != nil {
		head.Landing, head.LandingUnknown = "", false
	}
	for _, i := range s.trainOrder() {
		g := &s.Segments[i]
		if !on[g.Tip] {
			d.voidFrom(g, VoidExternalChange, NextRequeue)
			break
		}
		d.land(g)
	}
	for i := range s.Entries {
		if e := &s.Entries[i]; e.unfinished() {
			if g := s.voidedOn(e.Sequence, on); g != nil {
				d.land(g)
			}
		}
	}
	d.recordTip(tip)
	s.Branch.Missing = false
	if rewound || s.Branch.Walk != nil {
		d.startWalk(from)
	}
	return true
}

// verifySegmentBranches is step 2 of a round: the first segment on the train without a landing intent whose branch
// was found missing or at another tip is voided with the segments behind it.
func (d *decider) verifySegmentBranches(changed []BranchTip) {
	s := &d.state
	for _, i := range s.trainOrder() {
		g := &s.Segments[i]
		if g.Landing == "" && slices.ContainsFunc(changed, func(c BranchTip) bool { return c.Branch == g.Branch && c.Tip != g.Tip }) {
			d.voidFrom(g, VoidBranchChanged, NextRequeue)
			return
		}
	}
}
