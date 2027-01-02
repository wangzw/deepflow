package assembly

import (
	"context"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/train"
)

var (
	trainEventKinds = newTrainEnum("train event kind", map[port.TrainEventKind]train.EventKind{
		port.TrainEventBoarded:           train.EventBoarded,
		port.TrainEventVoided:            train.EventVoided,
		port.TrainEventLanded:            train.EventLanded,
		port.TrainEventNeedsAuthor:       train.EventNeedsAuthor,
		port.TrainEventNeedsJudgement:    train.EventNeedsJudgement,
		port.TrainEventYielded:           train.EventYielded,
		port.TrainEventTargetBroken:      train.EventTargetBroken,
		port.TrainEventTargetRecovered:   train.EventTargetRecovered,
		port.TrainEventLandedContentGone: train.EventLandedContentGone,
		port.TrainEventSandboxUnusable:   train.EventSandboxUnusable,
	})
	trainVoidReasons = newTrainEnum("void reason", map[port.VoidReason]train.VoidReason{
		port.VoidReasonCascaded:              train.VoidCascaded,
		port.VoidReasonDisplacedByUrgent:     train.VoidDisplacedByUrgent,
		port.VoidReasonYieldedToPriority:     train.VoidYieldedToPriority,
		port.VoidReasonTargetChanged:         train.VoidTargetChanged,
		port.VoidReasonBranchChanged:         train.VoidBranchChanged,
		port.VoidReasonWaivedLandingRejected: train.VoidWaivedLandingRejected,
		port.VoidReasonDependencyUnmet:       train.VoidDependencyUnmet,
		port.VoidReasonUrgentRebuild:         train.VoidUrgentRebuild,
		port.VoidReasonAnswered:              train.VoidAnswered,
		port.VoidReasonFailureDeadline:       train.VoidFailureDeadline,
		port.VoidReasonCheckRequestClosed:    train.VoidCheckRequestClosed,
		port.VoidReasonTargetMissing:         train.VoidTargetMissing,
		port.VoidReasonAlighted:              train.VoidAlighted,
	})
	trainReportReasons = newTrainEnum("report reason", map[port.ReportReason]train.ReportReason{
		port.ReportReasonReplayConflict:       train.ReasonReplayConflict,
		port.ReportReasonBasicCheckFailed:     train.ReasonBasicCheckFailed,
		port.ReportReasonCheckFailedRelated:   train.ReasonCheckFailedRelated,
		port.ReportReasonCheckFailedUnrelated: train.ReasonCheckFailedUnrelated,
		port.ReportReasonCheckNotRetryable:    train.ReasonCheckNotRetryable,
		port.ReportReasonRetryLimit:           train.ReasonRetryLimit,
		port.ReportReasonLandingRejected:      train.ReasonLandingRejected,
		port.ReportReasonContentOnBase:        train.ReasonContentOnBase,
		port.ReportReasonLocalStepFailures:    train.ReasonLocalStepFailures,
		port.ReportReasonCheckRequestClosed:   train.ReasonCheckRequestClosed,
		port.ReportReasonTargetMissing:        train.ReasonTargetMissing,
	})
	trainReportKinds = newTrainEnum("report kind", map[port.ReportKind]train.ReportKind{
		port.ReportKindNeedsAuthor:    train.ReportNeedsAuthor,
		port.ReportKindNeedsJudgement: train.ReportNeedsJudgement,
	})
	// trainReportEvents gives the kind of the report each report event carries.
	trainReportEvents = map[train.EventKind]train.ReportKind{
		train.EventNeedsAuthor:    train.ReportNeedsAuthor,
		train.EventNeedsJudgement: train.ReportNeedsJudgement,
	}
	trainFailureClasses = newTrainEnum("failure class", map[port.FailureClass]train.FailureClass{
		port.FailureClassTestOrCode: train.FailureTestOrCode,
		port.FailureClassCancelled:  train.FailureCancelled,
		port.FailureClassTimeout:    train.FailureTimeout,
		port.FailureClassNotStarted: train.FailureNotStarted,
	})
	trainEntryNexts = newTrainEnum("entry next", map[port.EntryNext]train.EntryNext{
		port.EntryNextQueued:         train.NextQueued,
		port.EntryNextAwaitingAnswer: train.NextAwaitingAnswer,
		port.EntryNextEnded:          train.NextEnded,
	})
	trainYieldCauses = newTrainEnum("yield cause", map[port.YieldCause]train.YieldCause{
		port.YieldCauseHold:   train.YieldHold,
		port.YieldCauseAlight: train.YieldAlight,
	})
	trainSandboxCauses = newTrainEnum("sandbox cause", map[port.SandboxCause]train.SandboxCause{
		port.SandboxCauseMountRejected:      train.SandboxMountRejected,
		port.SandboxCauseCredentialsMissing: train.SandboxCredentialsMissing,
	})
	trainEntryStates = newTrainEnum("entry state", map[port.EntryState]train.EntryState{
		port.EntryStateQueued:         train.EntryQueued,
		port.EntryStateBuilding:       train.EntryBuilding,
		port.EntryStateOnTrain:        train.EntryOnTrain,
		port.EntryStateAwaitingAnswer: train.EntryAwaitingAnswer,
		port.EntryStateLanded:         train.EntryLanded,
		port.EntryStateAlighted:       train.EntryAlighted,
	})
)

func (t *trainAdapter) Events(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]port.TrainEvent, error) {
	events, err := t.reads.ReadEvents(ctx, tx, project, after, limit)
	if err != nil {
		return nil, trainErr("read events", err)
	}
	var c trainConv
	var out []port.TrainEvent
	if events != nil {
		out = make([]port.TrainEvent, 0, len(events))
	}
	for _, e := range events {
		out = append(out, portTrainEvent(&c, e))
	}
	return trainResult(&c, out)
}

func (t *trainAdapter) TargetBranches(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]port.TargetBranchState, error) {
	view, err := t.reads.TrainView(ctx, tx, project)
	if err != nil {
		return nil, trainErr("read target branches", err)
	}
	out := make([]port.TargetBranchState, 0, len(view.Branches))
	for _, b := range view.Branches {
		out = append(out, port.TargetBranchState{
			Target: b.Target, Exists: b.Exists, Tip: port.Commit(b.Tip), Broken: b.Broken,
			FailedCommit: port.Commit(b.FailedCommit), LastPassed: port.Commit(b.LastPassed), BrokenSince: b.BrokenSince,
		})
	}
	return out, nil
}

func (t *trainAdapter) Entry(ctx context.Context, tx *gorm.DB, project ids.ProjectID, unit ids.ItemID) (port.TrainEntry, error) {
	d, err := t.reads.Entry(ctx, tx, project, unit)
	if err != nil {
		return port.TrainEntry{}, trainErr("read entry", err)
	}
	var c trainConv
	e := port.TrainEntry{
		Unit: d.Unit, Approval: d.Approval, Target: d.Target, State: toPortTrainValue(&c, trainEntryStates, d.State),
		StateSince: d.StateSince, Held: d.Held, Segment: string(d.Segment),
	}
	if d.OpenReport != nil {
		e.OpenReport = int64(d.OpenReport.Number)
	}
	return trainResult(&c, e)
}

func (t *trainAdapter) Params(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (port.TrainParams, error) {
	p, err := t.reads.Params(ctx, tx, project)
	if err != nil {
		return port.TrainParams{}, trainErr("read params", err)
	}
	return port.TrainParams{
		BasicCheckCommand: p.BasicCheckCommand, BuildCredentials: slices.Clone(p.BuildCredentials),
		MaxSegments: p.MaxSegments, CheckPollInterval: p.CheckPollInterval, MaxCheckRetries: p.MaxCheckRetries,
		MaxLocalFailures: p.MaxLocalFailures, StepTimeout: p.StepTimeout, FailureDeadline: p.FailureDeadline,
	}, nil
}

func portTrainEvent(c *trainConv, e train.Event) port.TrainEvent {
	kind := toPortTrainValue(c, trainEventKinds, e.Kind)
	out := port.TrainEvent{Project: e.Project, Seq: e.Seq, Kind: kind, At: e.At, Payload: portTrainPayload(c, e.Kind, e.Payload)}
	if e.Entry != nil {
		out.Entry = &port.EntryRef{Unit: e.Entry.Unit, Approval: e.Entry.Approval, Target: e.Entry.Target}
	}
	if e.Segment != nil {
		out.Segment = &port.SegmentRef{ID: string(e.Segment.ID), Base: port.Commit(e.Segment.Base), Tip: port.Commit(e.Segment.Tip)}
	}
	if out.Payload != nil && out.Payload.Kind() != kind {
		c.fail("payload for the event kind")
	}
	return out
}

func portTrainPayload(c *trainConv, kind train.EventKind, p train.Payload) port.TrainPayload {
	switch p := p.(type) {
	case train.BoardedPayload:
		return port.BoardedPayload{Branch: p.Branch, BranchLink: p.BranchLink, BasicCheckFailure: p.BasicCheckFailure}
	case train.VoidedPayload:
		return port.VoidedPayload{
			Reason: toPortTrainValue(c, trainVoidReasons, p.Reason), Next: toPortTrainValue(c, trainEntryNexts, p.Next),
		}
	case train.LandedPayload:
		out := port.LandedPayload{AsLanded: p.AsLanded, Base: port.Commit(p.Base)}
		if p.CheckRequest != nil {
			out.CheckRequest = &port.CheckRequestRef{Ref: p.CheckRequest.Ref, URL: p.CheckRequest.Link}
		}
		if p.Checks != nil {
			out.Checks = make([]port.CheckRun, 0, len(p.Checks))
		}
		for _, r := range p.Checks {
			out.Checks = append(out.Checks, port.CheckRun{Name: r.Name, URL: r.Link, StartedAt: r.StartedAt, EndedAt: r.EndedAt})
		}
		if p.Waiver != nil {
			out.Waiver = &port.Waiver{
				Reason: p.Waiver.Reason, By: p.Waiver.By, Report: int64(p.Waiver.Report),
				Evidence: portTrainEvidence(c, p.Waiver.Evidence),
			}
		}
		return out
	case train.ReportPayload:
		return port.ReportPayload{
			Report: int64(p.Report), ReportKind: toPortTrainValue(c, trainReportKinds, trainReportEvents[kind]),
			Reason: toPortTrainValue(c, trainReportReasons, p.Reason), Evidence: portTrainEvidence(c, p.Evidence),
			CanRetry: p.CanRetry, CanWaive: p.CanWaive,
		}
	case train.YieldedPayload:
		return port.YieldedPayload{Cause: toPortTrainValue(c, trainYieldCauses, p.Cause), NotRestored: p.NotRestored}
	case train.TargetBrokenPayload:
		return port.TargetBrokenPayload{
			Target: p.Target, FailedChecks: portFailedChecks(c, p.FailedChecks), FailedCommit: port.Commit(p.FailedCommit),
			LastPassed: port.Commit(p.LastPassed), LandedSince: slices.Clone(p.LandedSince), Continued: p.Continued,
		}
	case train.TargetRecoveredPayload:
		return port.TargetRecoveredPayload{
			Target: p.Target, PassedCommit: port.Commit(p.PassedCommit), LandedDuring: slices.Clone(p.LandedDuring),
		}
	case train.LandedContentGonePayload:
		out := port.LandedContentGonePayload{Target: p.Target, OldTip: port.Commit(p.OldTip), NewTip: port.Commit(p.NewTip)}
		if p.Units != nil {
			out.Units = make([]port.GoneUnit, 0, len(p.Units))
		}
		for _, u := range p.Units {
			out.Units = append(out.Units, port.GoneUnit{
				Unit: u.Unit, Approval: u.Approval, LandedTip: port.Commit(u.LandedTip), AsLanded: u.AsLanded,
			})
		}
		return out
	case train.SandboxUnusablePayload:
		return port.SandboxUnusablePayload{
			Cause: toPortTrainValue(c, trainSandboxCauses, p.Cause), Directory: p.Directory, Credentials: slices.Clone(p.Credentials),
		}
	}
	c.fail("payload for the event kind")
	return nil
}

func portTrainEvidence(c *trainConv, e train.Evidence) port.Evidence {
	return port.Evidence{
		Base: port.Commit(e.Base), ConflictCommit: port.Commit(e.ConflictCommit), ConflictFiles: slices.Clone(e.ConflictFiles),
		BasicCheckOutput: e.BasicCheckOutput, FailedChecks: portFailedChecks(c, e.FailedChecks),
		ChangedFiles: slices.Clone(e.ChangedFiles), Basis: e.Basis, UnlandedInBase: e.UnlandedInBase, NotRestored: e.NotRestored,
	}
}

func portFailedChecks(c *trainConv, checks []train.FailedCheck) []port.FailedCheck {
	if checks == nil {
		return nil
	}
	out := make([]port.FailedCheck, 0, len(checks))
	for _, f := range checks {
		out = append(out, port.FailedCheck{
			Name: f.Name, URL: f.Link, Test: f.Test, Class: toPortTrainValue(c, trainFailureClasses, f.Class),
			Retryable: f.Retryable, Files: slices.Clone(f.Files), FilesKnown: f.FilesKnown,
		})
	}
	return out
}
