package core

import (
	"fmt"
	"slices"
)

func (s *State) segmentByKey(key ActionKey, pick func(*Segment) ActionKey) *Segment {
	if key == "" {
		return nil
	}
	for i := range s.Segments {
		if pick(&s.Segments[i]) == key {
			return &s.Segments[i]
		}
	}
	return nil
}

func forwardKey(g *Segment) ActionKey { return ActionKey(fmt.Sprintf("ff/%d", g.ID)) }

// landHead is step 5 of a round: record the landing intent of the head segment and fast-forward the target
// branch when the conditions of "落地" hold.
func (d *decider) landHead() {
	g := d.state.headSegment()
	if g == nil || g.Status != SegmentPassed || g.Landing != "" || g.Base != d.state.Branch.RecordedTip {
		return
	}
	e := d.state.entryBySequence(g.Entry)
	if e == nil || e.Status == EntryAwaitingAnswer || e.Held || d.state.Paused || d.state.Branch.Broken && !g.Urgent {
		return
	}
	g.Landing = forwardKey(g)
	d.actions = append(d.actions, FastForward{keyed: keyed{g.Landing}, Target: d.state.Branch.Name, From: g.Base, To: g.Tip})
}

// fastForwardDone applies the outcomes of the table of "落地". An unknown outcome, and a refusal because the tip
// moved, keep the intent and leave the landing to the next observation of the target branch, which treats a tip
// other than the segment's tip or base as an external change.
func (d *decider) fastForwardDone(in FastForwardDone) {
	g := d.state.segmentByKey(in.Key, func(g *Segment) ActionKey { return g.Landing })
	if g == nil || g.Status != SegmentPassed {
		return
	}
	switch in.Outcome {
	case FastForwardSucceeded:
		d.land(g)
	case FastForwardUnknown, FastForwardTipMoved:
		g.LandingUnknown = true
		if d.state.Branch.TipRead == "" {
			d.observe()
		}
	case FastForwardProtected:
		d.landingRefused(g)
	}
}

// landingRefused clears the landing intent of g, which protection rules refused. A waived g is voided with the
// segments behind it and the branch accepts no more waives; otherwise g stays passed and its entry is reported.
func (d *decider) landingRefused(g *Segment) {
	g.Landing, g.LandingUnknown = "", false
	if g.Waiver != nil {
		d.state.Branch.WaiveRefused = true
		d.voidFrom(g, VoidWaivedLandingRefused, NextRequeue)
		return
	}
	if e := d.state.entryBySequence(g.Entry); e != nil {
		d.issueReport(e, ReasonLandingRefused, Evidence{
			Base: g.Base, Basis: "protection rules refused the landing of a segment that was not waived; a waive is not accepted",
		})
	}
}

// fastForwardAgain repeats the fast-forward of the head segment g, whose outcome was unknown.
func (d *decider) fastForwardAgain(g *Segment) {
	g.LandingUnknown = false
	d.actions = append(d.actions, FastForward{keyed: keyed{g.Landing}, Target: d.state.Branch.Name, From: g.Base, To: g.Tip})
}

// land records that segment g entered the target branch and the recorded tip moved to g's tip: g lands and loses its
// void reason, its boarding entry is recorded landed, the entry's build in progress is dropped, and the check request
// and branches are cleaned up.
func (d *decider) land(g *Segment) {
	d.setSegmentStatus(g, SegmentLanded)
	g.Landing, g.LandingUnknown, g.VoidReason = "", false, ""
	d.recordTip(g.Tip)
	ev := Landed{
		Segment: g.ID, Base: g.Base, Tip: g.Tip,
		CheckRequest: g.CheckRequest, CheckRequestLink: g.CheckRequestLink, Checks: slices.Clone(g.Checks),
		Waiver: clonePtr(g.Waiver, identity[Waiver]),
	}
	if e := d.state.entryBySequence(g.Entry); e != nil {
		d.recordLanded(e)
		ev.Unit, ev.Approval = e.Unit, e.Approval
		if b := e.Build; b != nil {
			e.Build = nil
			if b.Branch != "" {
				d.cleanup("", b.Branch)
			}
		}
	}
	d.events = append(d.events, ev)
	d.cleanup(g.CheckRequest, g.Branch)
}

// recordLanded ends boarding entry e as landed at the current update of the recorded tip and counts its unit as
// landed since the last passing commit. Every landing goes through it.
func (d *decider) recordLanded(e *BoardingEntry) {
	e.Status, e.Since, e.LandedAt = EntryLanded, d.now, d.state.Branch.Updates
	d.countLanded(e.Unit)
}
