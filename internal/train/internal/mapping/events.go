package mapping

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// Events returns events, emitted by a decision whose state is s, as the
// contract's events of project at time at, in the order given, with Seq
// unset. Each event of a boarding entry carries that entry on the target of
// s, and a landed-content-gone event carries the target in its payload; a
// boarding, a voiding and a landing also carry their segment, whose base and
// tip a voiding takes from s, and a landing its segment's waiver from s. The
// boarded payload has no branch link. An event of a type the mapping does not know, with an
// unknown constant, with a segment that s lacks or with evidence the contract
// cannot hold is an error naming the event.
func Events(project ids.ProjectID, s core.State, events []core.Event, at time.Time) ([]train.Event, error) {
	var out []train.Event
	for i, ev := range events {
		e, err := event(s, ev)
		if err != nil {
			return nil, fmt.Errorf("mapping: project %s, target %q: event %d (%T): %w", project, s.Branch.Name, i, ev, err)
		}
		e.Project, e.At = project, at
		out = append(out, e)
	}
	return out, nil
}

func event(s core.State, ev core.Event) (train.Event, error) {
	target := string(s.Branch.Name)
	switch ev := ev.(type) {
	case core.Boarded:
		return train.Event{
			Kind: train.EventBoarded, Entry: entryRef(target, ev.Unit, ev.Approval),
			Segment: segmentRef(ev.Segment, ev.Base, ev.Tip),
			Payload: train.BoardedPayload{Branch: string(ev.Branch)},
		}, nil
	case core.Voided:
		g, err := segmentIn(s, ev.Segment)
		if err != nil {
			return train.Event{}, err
		}
		reason, err1 := voidReasons.toContract(ev.Reason)
		next, err2 := voidNexts.toContract(ev.Next)
		return train.Event{
			Kind: train.EventVoided, Entry: entryRef(target, ev.Unit, ev.Approval),
			Segment: segmentRef(ev.Segment, g.Base, g.Tip),
			Payload: train.VoidedPayload{Reason: reason, Next: next},
		}, errors.Join(err1, err2)
	case core.Landed:
		g, err := segmentIn(s, ev.Segment)
		if err != nil {
			return train.Event{}, err
		}
		p := train.LandedPayload{Checks: convert(ev.Checks, checkRun)}
		if ev.CheckRequest != "" || ev.CheckRequestLink != "" {
			p.CheckRequest = &train.CheckRequestRef{Ref: string(ev.CheckRequest), Link: ev.CheckRequestLink}
		}
		if g.Waiver != nil {
			p.Waiver = &train.Waiver{Reason: g.Waiver.Reason, By: ids.RunID(g.Waiver.By)}
		}
		return train.Event{
			Kind: train.EventLanded, Entry: entryRef(target, ev.Unit, ev.Approval),
			Segment: segmentRef(ev.Segment, ev.Base, ev.Tip), Payload: p,
		}, nil
	case core.AuthorNeeded:
		return reportEvent(train.EventNeedsAuthor, target, ev.ReportDetail)
	case core.JudgementNeeded:
		return reportEvent(train.EventNeedsJudgement, target, ev.ReportDetail)
	case core.Yielded:
		cause, err := yieldCauses.toContract(ev.Cause)
		return train.Event{
			Kind: train.EventYielded, Entry: entryRef(target, ev.Unit, ev.Approval),
			Payload: train.YieldedPayload{Cause: cause},
		}, err
	case core.LandedContentGone:
		return train.Event{Kind: train.EventLandedContentGone, Payload: train.LandedContentGonePayload{
			Target: target, OldTip: train.Commit(ev.OldTip), NewTip: train.Commit(ev.NewTip), Units: convert(ev.Units, goneUnit),
		}}, nil
	}
	return train.Event{}, errors.New("unknown core event type")
}

func reportEvent(kind train.EventKind, target string, r core.ReportDetail) (train.Event, error) {
	reason, err := reportReasons.toContract(r.Reason)
	if err != nil {
		return train.Event{}, err
	}
	evidence, err := evidenceRecord(r.Evidence)
	return train.Event{
		Kind: kind, Entry: entryRef(target, r.Unit, r.Approval),
		Payload: train.ReportPayload{
			Report: train.ReportNumber(r.Number), Reason: reason, Evidence: evidence,
			CanRetry: r.Evidence.Retryable, CanWaive: r.Evidence.Waivable,
		},
	}, err
}

func entryRef(target string, unit core.UnitRef, approval core.ApprovalRef) *train.EntryRef {
	return &train.EntryRef{Unit: ids.ItemID(unit), Approval: ids.ApprovalID(approval), Target: target}
}

func segmentRef(id core.SegmentID, base, tip core.CommitRef) *train.SegmentRef {
	return &train.SegmentRef{ID: store.SegmentIDOf(int64(id)), Base: train.Commit(base), Tip: train.Commit(tip)}
}

func segmentIn(s core.State, id core.SegmentID) (core.Segment, error) {
	i := slices.IndexFunc(s.Segments, func(g core.Segment) bool { return g.ID == id })
	if i < 0 {
		return core.Segment{}, fmt.Errorf("segment %d is not in the decision's state", id)
	}
	return s.Segments[i], nil
}

func goneUnit(u core.GoneUnit) train.GoneUnit {
	return train.GoneUnit{Unit: ids.ItemID(u.Unit), Approval: ids.ApprovalID(u.Approval), LandedTip: train.Commit(u.LandedTip), AsLanded: u.AsLanded}
}

func checkRun(c core.Check) train.CheckRun {
	return train.CheckRun{Name: string(c.Ref), Link: c.Link, StartedAt: c.Started, EndedAt: c.Finished}
}
