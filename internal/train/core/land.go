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

func tipKey(g *Segment) ActionKey { return ActionKey(fmt.Sprintf("tip/%d", g.ID)) }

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

func (d *decider) fastForwardDone(in FastForwardDone) {
	g := d.state.segmentByKey(in.Key, func(g *Segment) ActionKey { return g.Landing })
	if g == nil || g.Status != SegmentPassed {
		return
	}
	switch in.Outcome {
	case FastForwardSucceeded:
		d.land(g)
	case FastForwardUnknown:
		if d.state.Branch.TipRead == "" {
			d.state.Branch.TipRead = tipKey(g)
			d.actions = append(d.actions, ReadTip{keyed: keyed{d.state.Branch.TipRead}, Target: d.state.Branch.Name})
		}
	}
}

// tipReadDone settles a landing whose outcome was unknown: a tip equal to the segment's tip is a success, one
// equal to its base fast-forwards again, and any other tip is left to the handling of external changes.
func (d *decider) tipReadDone(in TipReadDone) {
	g := d.state.segmentByKey(in.Key, func(g *Segment) ActionKey {
		if g.Landing == "" || g.Status != SegmentPassed {
			return ""
		}
		return tipKey(g)
	})
	if g == nil || d.state.Branch.TipRead != in.Key {
		return
	}
	d.state.Branch.TipRead = ""
	switch in.Tip {
	case g.Tip:
		d.land(g)
	case g.Base:
		d.actions = append(d.actions, FastForward{keyed: keyed{g.Landing}, Target: d.state.Branch.Name, From: g.Base, To: g.Tip})
	}
}

func (d *decider) land(g *Segment) {
	d.setSegmentStatus(g, SegmentLanded)
	g.Landing = ""
	d.state.Branch.TipRead = ""
	d.state.Branch.RecordedTip = g.Tip
	ev := Landed{
		Segment: g.ID, Base: g.Base, Tip: g.Tip,
		CheckRequest: g.CheckRequest, CheckRequestLink: g.CheckRequestLink, Checks: slices.Clone(g.Checks),
		Waiver: clonePtr(g.Waiver, identity[Waiver]),
	}
	if e := d.state.entryBySequence(g.Entry); e != nil {
		e.Status, e.Since = EntryLanded, d.now
		ev.Unit, ev.Approval = e.Unit, e.Approval
	}
	d.events = append(d.events, ev)
	d.cleanup(g.CheckRequest, g.Branch)
}
