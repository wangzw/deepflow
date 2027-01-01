package core

import (
	"fmt"
	"slices"
	"time"
)

// startChecks is step 6 of a round: the claims start or retry from the front while they fit in the grant, and the
// first that does not fit stops every claim behind it. A retry leaves the segment failed until it is done.
func (d *decider) startChecks() {
	grant := &d.state.Capacity
	for _, c := range CapacityClaims(d.state) {
		if grant.Provided {
			if c.Usage > grant.Grant {
				return
			}
			grant.Grant -= c.Usage
		}
		g := d.state.segmentByID(c.Segment)
		if c.Retry {
			g.Retries++
			g.RetryDue = false
			g.CheckKey = ActionKey(fmt.Sprintf("retry/%d/%d", g.Retries, g.ID))
			d.actions = append(d.actions, RetryCheck{keyed: keyed{g.CheckKey}, CheckRequest: g.CheckRequest})
			continue
		}
		d.setSegmentStatus(g, SegmentChecking)
		g.CheckKey = ActionKey(fmt.Sprintf("check/%d", g.ID))
		d.actions = append(d.actions, StartCheck{keyed: keyed{g.CheckKey}, Branch: g.Branch, Tip: g.Tip})
	}
}

// collectConclusions is step 3 of a round: read the conclusion of every checking segment that has a check
// request, no read in flight and a read due.
func (d *decider) collectConclusions() {
	for i := range d.state.Segments {
		g := &d.state.Segments[i]
		if g.Status != SegmentChecking || g.CheckRequest == "" || g.CheckKey != "" || !d.state.pollDue(g, d.now) {
			continue
		}
		g.CheckKey = ActionKey(fmt.Sprintf("conclude/%d", g.ID))
		d.actions = append(d.actions, ReadConclusion{keyed: keyed{g.CheckKey}, Request: g.CheckRequest})
	}
	d.expireFailures()
}

func (d *decider) checkStartDone(in CheckStartDone) {
	g := d.state.segmentByKey(in.Key, func(g *Segment) ActionKey { return g.CheckKey })
	if g != nil && (g.Status == SegmentVoided || g.Status == SegmentLanded) && g.CheckRequest == "" {
		// The segment was voided, or found on the target branch, while its check started: the request it got is
		// closed.
		g.CheckKey = ""
		d.cleanup(in.Request, "")
		return
	}
	if g == nil || g.Status != SegmentChecking || g.CheckRequest != "" {
		return
	}
	g.CheckRequest, g.CheckRequestLink, g.CheckKey = in.Request, in.Link, ""
}

func (d *decider) checkConcluded(in CheckConcluded) {
	g := d.state.segmentByKey(in.Key, func(g *Segment) ActionKey { return g.CheckKey })
	if g == nil || g.Status != SegmentChecking || g.CheckRequest == "" {
		return
	}
	g.CheckKey = ""
	switch in.Conclusion {
	case ConclusionPassed:
		g.Checks, g.FailedChecks = slices.Clone(in.Checks), nil
		d.state.Branch.CheckUsage = len(in.Checks)
		d.setSegmentStatus(g, SegmentPassed)
	case ConclusionPending:
		g.PolledAt = d.now
	}
}

// pollDue tells whether g's conclusion may be read at now: at once after its check starts, and then no sooner
// than the poll interval after a read found it pending.
func (s *State) pollDue(g *Segment, now time.Time) bool {
	return g.PolledAt.IsZero() || now.Sub(g.PolledAt) >= s.Params.PollInterval
}

func (s *State) segmentByID(id SegmentID) *Segment {
	for i := range s.Segments {
		if s.Segments[i].ID == id {
			return &s.Segments[i]
		}
	}
	return nil
}
