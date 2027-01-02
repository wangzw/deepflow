package core

import (
	"fmt"
	"slices"
)

// VoidNext is what a boarding entry does after its segment is voided.
type VoidNext string

// What a boarding entry does next.
const (
	NextRequeue     VoidNext = "requeue"
	NextAwaitAnswer VoidNext = "await_answer"
	NextEnd         VoidNext = "end"
)

// trainOrder returns the indexes of the segments on the train, front first.
func (s *State) trainOrder() []int {
	var idx []int
	for i := range s.Segments {
		if onTrain(s.Segments[i].Status) {
			idx = append(idx, i)
		}
	}
	slices.SortFunc(idx, func(a, b int) int { return s.Segments[a].Position - s.Segments[b].Position })
	return idx
}

// voidFrom voids g and every segment behind it in one decision. g's entry does next; the others requeue, or keep
// waiting when they wait for an answer.
func (d *decider) voidFrom(g *Segment, reason VoidReason, next VoidNext) {
	first := g.Position
	for _, i := range d.state.trainOrder() {
		v := &d.state.Segments[i]
		switch {
		case v.ID == g.ID:
			d.voidOne(v, reason, next)
		case v.Position > first:
			d.voidOne(v, VoidCascaded, NextRequeue)
		}
	}
}

// voidTrain voids every segment on the train with the same reason in one decision; their entries requeue, or keep
// waiting when they wait for an answer.
func (d *decider) voidTrain(reason VoidReason) {
	for _, i := range d.state.trainOrder() {
		d.voidOne(&d.state.Segments[i], reason, NextRequeue)
	}
}

// voidOne voids v. Its checks are cancelled while they run, a retry of a failed segment in flight included. An
// entry waiting for v's tip as its land-as-landed base is settled in the same decision, not a round later.
func (d *decider) voidOne(v *Segment, reason VoidReason, next VoidNext) {
	if v.Status == SegmentChecking && v.CheckRequest != "" || v.Status == SegmentFailed && v.CheckKey != "" {
		d.actions = append(d.actions, CancelCheck{
			keyed: keyed{ActionKey(fmt.Sprintf("cancel/%d", v.ID))}, CheckRequest: v.CheckRequest,
		})
	}
	d.setSegmentStatus(v, SegmentVoided)
	v.VoidReason = reason
	d.cleanup(v.CheckRequest, v.Branch)
	ev := Voided{Segment: v.ID, Reason: reason}
	if e := d.state.entryBySequence(v.Entry); e != nil {
		if e.Status == EntryAwaitingAnswer && next == NextRequeue {
			next = NextAwaitAnswer
		}
		want := e.Status
		switch next {
		case NextRequeue:
			want = EntryQueued
		case NextAwaitAnswer:
			want = EntryAwaitingAnswer
		}
		if want != e.Status {
			e.Status, e.Since = want, d.now
		}
		ev.Unit, ev.Approval = e.Unit, e.Approval
	}
	ev.Next = next
	d.events = append(d.events, ev)
	for i := range d.state.Entries {
		if w := &d.state.Entries[i]; w.Status == EntryQueued && w.LandAsLandedBase == v.Tip {
			d.settle(w)
		}
	}
}
