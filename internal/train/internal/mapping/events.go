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
// s with its id: the entry of the event's segment or report in s, or for a
// yield and an entry ended as landed the latest entry in s of the unit and
// approval. The target-branch events carry the target in their payload and
// the project event none. A boarding, a voiding and a landing also carry their
// segment, whose base and tip a voiding takes from s; a waived landing carries
// the evidence of the waived report in s. The boarded payload has no branch
// link. An event of a type the mapping does not know, with an unknown
// constant, with a segment, report or entry that s lacks or with evidence the
// contract cannot hold is an error naming the event.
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
		g, err := segmentIn(s, ev.Segment)
		return train.Event{
			Kind: train.EventBoarded, Entry: entryRef(target, g.Entry, ev.Unit, ev.Approval),
			Segment: segmentRef(ev.Segment, ev.Base, ev.Tip),
			Payload: train.BoardedPayload{Branch: string(ev.Branch), BasicCheckFailure: ev.BasicCheckFailure},
		}, err
	case core.Voided:
		g, err := segmentIn(s, ev.Segment)
		if err != nil {
			return train.Event{}, err
		}
		reason, err1 := voidReasons.toContract(ev.Reason)
		next, err2 := voidNexts.toContract(ev.Next)
		return train.Event{
			Kind: train.EventVoided, Entry: entryRef(target, g.Entry, ev.Unit, ev.Approval),
			Segment: segmentRef(ev.Segment, g.Base, g.Tip),
			Payload: train.VoidedPayload{Reason: reason, Next: next},
		}, errors.Join(err1, err2)
	case core.Landed:
		return landed(s, target, ev)
	case core.AuthorNeeded:
		return reportEvent(train.EventNeedsAuthor, s, ev.ReportDetail)
	case core.JudgementNeeded:
		return reportEvent(train.EventNeedsJudgement, s, ev.ReportDetail)
	case core.Yielded:
		seq, err1 := latestEntry(s, ev.Unit, ev.Approval)
		cause, err2 := yieldCauses.toContract(ev.Cause)
		return train.Event{
			Kind: train.EventYielded, Entry: entryRef(target, seq, ev.Unit, ev.Approval),
			Payload: train.YieldedPayload{Cause: cause, NotRestored: ev.NotRestored},
		}, errors.Join(err1, err2)
	case core.LandedContentGone:
		return train.Event{Kind: train.EventLandedContentGone, Payload: train.LandedContentGonePayload{
			Target: target, OldTip: train.Commit(ev.OldTip), NewTip: train.Commit(ev.NewTip), Units: convert(ev.Units, goneUnit),
		}}, nil
	case core.TargetBroken:
		failures, err := evidenceRecord(core.Evidence{Failures: ev.Failures})
		return train.Event{Kind: train.EventTargetBroken, Payload: train.TargetBrokenPayload{
			Target: target, FailedChecks: failures.FailedChecks, FailedCommit: train.Commit(ev.FailedCommit),
			LastPassed: train.Commit(ev.LastPassed), LandedSince: retype[ids.ItemID](ev.LandedSince), Continued: ev.Continued,
		}}, err
	case core.TargetRecovered:
		return train.Event{Kind: train.EventTargetRecovered, Payload: train.TargetRecoveredPayload{
			Target: target, PassedCommit: train.Commit(ev.PassedCommit), LandedDuring: retype[ids.ItemID](ev.LandedDuring),
		}}, nil
	case core.SandboxUnusable:
		cause, err := sandboxCauses.toContract(ev.Cause)
		return train.Event{Kind: train.EventSandboxUnusable, Payload: train.SandboxUnusablePayload{
			Cause: cause, Directory: ev.Directory, Credentials: clone(ev.Credentials),
		}}, err
	}
	return train.Event{}, errors.New("unknown core event type")
}

// landed maps a landing: with its segment and the waiver the core gives with
// the waived report's evidence, or for an entry ended as landed with its base
// and without a segment.
func landed(s core.State, target string, ev core.Landed) (train.Event, error) {
	if ev.AsLanded {
		seq, err := latestEntry(s, ev.Unit, ev.Approval)
		return train.Event{
			Kind: train.EventLanded, Entry: entryRef(target, seq, ev.Unit, ev.Approval),
			Payload: train.LandedPayload{AsLanded: true, Base: train.Commit(ev.Base)},
		}, err
	}
	g, err := segmentIn(s, ev.Segment)
	if err != nil {
		return train.Event{}, err
	}
	p := train.LandedPayload{Checks: convert(ev.Checks, checkRun)}
	if ev.CheckRequest != "" || ev.CheckRequestLink != "" {
		p.CheckRequest = &train.CheckRequestRef{Ref: string(ev.CheckRequest), Link: ev.CheckRequestLink}
	}
	if w := ev.Waiver; w != nil {
		r, err := reportIn(s, w.Report)
		if err != nil {
			return train.Event{}, err
		}
		evidence, err := evidenceRecord(r.Evidence)
		if err != nil {
			return train.Event{}, err
		}
		p.Waiver = &train.Waiver{Reason: w.Reason, By: ids.RunID(w.By), Report: train.ReportNumber(w.Report), Evidence: evidence}
	}
	return train.Event{
		Kind: train.EventLanded, Entry: entryRef(target, g.Entry, ev.Unit, ev.Approval),
		Segment: segmentRef(ev.Segment, ev.Base, ev.Tip), Payload: p,
	}, nil
}

func reportEvent(kind train.EventKind, s core.State, r core.ReportDetail) (train.Event, error) {
	rep, err := reportIn(s, r.Number)
	if err != nil {
		return train.Event{}, err
	}
	reason, err := reportReasons.toContract(r.Reason)
	if err != nil {
		return train.Event{}, err
	}
	evidence, err := evidenceRecord(r.Evidence)
	return train.Event{
		Kind: kind, Entry: entryRef(string(s.Branch.Name), rep.Entry, r.Unit, r.Approval),
		Payload: train.ReportPayload{
			Report: train.ReportNumber(r.Number), Reason: reason, Evidence: evidence,
			CanRetry: r.Evidence.Retryable, CanWaive: r.Evidence.Waivable,
		},
	}, err
}

func entryRef(target string, seq core.SequenceNumber, unit core.UnitRef, approval core.ApprovalRef) *train.EntryRef {
	return &train.EntryRef{ID: store.EntryIDOf(int64(seq)), Unit: ids.ItemID(unit), Approval: ids.ApprovalID(approval), Target: target}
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

func reportIn(s core.State, n core.ReportNumber) (core.TrainReport, error) {
	i := slices.IndexFunc(s.Reports, func(r core.TrainReport) bool { return r.Number == n })
	if i < 0 {
		return core.TrainReport{}, fmt.Errorf("report %d is not in the decision's state", n)
	}
	return s.Reports[i], nil
}

// latestEntry returns the highest sequence number of the entries in s of
// unit with approval.
func latestEntry(s core.State, unit core.UnitRef, approval core.ApprovalRef) (core.SequenceNumber, error) {
	var seq core.SequenceNumber
	for _, e := range s.Entries {
		if e.Unit == unit && e.Approval == approval {
			seq = max(seq, e.Sequence)
		}
	}
	if seq == 0 {
		return 0, fmt.Errorf("no boarding entry of unit %s with approval %s is in the decision's state", unit, approval)
	}
	return seq, nil
}

var sandboxCauses = newEnum("sandbox cause", map[core.BlockCause]train.SandboxCause{
	core.BlockMountRefused:       train.SandboxMountRejected,
	core.BlockCredentialsMissing: train.SandboxCredentialsMissing,
})

func goneUnit(u core.GoneUnit) train.GoneUnit {
	return train.GoneUnit{Unit: ids.ItemID(u.Unit), Approval: ids.ApprovalID(u.Approval), LandedTip: train.Commit(u.LandedTip), AsLanded: u.AsLanded}
}

func checkRun(c core.Check) train.CheckRun {
	return train.CheckRun{Name: string(c.Ref), Link: c.Link, StartedAt: c.Started, EndedAt: c.Finished}
}
