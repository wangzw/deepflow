package mapping

import (
	"fmt"

	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
)

// enum pairs each constant of a core string type with one of a contract
// string type.
type enum[C, T ~string] struct {
	name     string
	contract map[C]T
	core     map[T]C
}

func newEnum[C, T ~string](name string, pairs map[C]T) enum[C, T] {
	e := enum[C, T]{name: name, contract: pairs, core: make(map[T]C, len(pairs))}
	for c, t := range pairs {
		e.core[t] = c
	}
	return e
}

func (e enum[C, T]) toContract(c C) (T, error) {
	t, ok := e.contract[c]
	if !ok {
		return t, fmt.Errorf("unknown core %s %q", e.name, string(c))
	}
	return t, nil
}

func (e enum[C, T]) toCore(t T) (C, error) {
	c, ok := e.core[t]
	if !ok {
		return c, fmt.Errorf("unknown %s %q", e.name, string(t))
	}
	return c, nil
}

var (
	entryStates = newEnum("entry status", map[core.EntryStatus]train.EntryState{
		core.EntryQueued:         train.EntryQueued,
		core.EntryBuilding:       train.EntryBuilding,
		core.EntryOnTrain:        train.EntryOnTrain,
		core.EntryAwaitingAnswer: train.EntryAwaitingAnswer,
		core.EntryLanded:         train.EntryLanded,
		core.EntryAlighted:       train.EntryAlighted,
	})
	segmentStates = newEnum("segment status", map[core.SegmentStatus]train.SegmentState{
		core.SegmentAwaitingCheck: train.SegmentAwaitingCheck,
		core.SegmentChecking:      train.SegmentChecking,
		core.SegmentPassed:        train.SegmentPassed,
		core.SegmentFailed:        train.SegmentFailed,
		core.SegmentLanded:        train.SegmentLanded,
		core.SegmentVoided:        train.SegmentVoided,
	})
	voidReasons = newEnum("void reason", map[core.VoidReason]train.VoidReason{
		core.VoidCascaded:             train.VoidCascaded,
		core.VoidDisplacedByUrgent:    train.VoidDisplacedByUrgent,
		core.VoidYieldedToPriority:    train.VoidYieldedToPriority,
		core.VoidExternalChange:       train.VoidTargetChanged,
		core.VoidBranchChanged:        train.VoidBranchChanged,
		core.VoidWaivedLandingRefused: train.VoidWaivedLandingRejected,
		core.VoidDependencyUnmet:      train.VoidDependencyUnmet,
		core.VoidRebuildAsUrgent:      train.VoidUrgentRebuild,
		core.VoidAnswer:               train.VoidAnswered,
		core.VoidDeadline:             train.VoidFailureDeadline,
		core.VoidCheckRequestClosed:   train.VoidCheckRequestClosed,
		core.VoidTargetMissing:        train.VoidTargetMissing,
		core.VoidAlight:               train.VoidAlighted,
	})
	reportReasons = newEnum("report reason", map[core.ReportReason]train.ReportReason{
		core.ReasonReplayConflict:      train.ReasonReplayConflict,
		core.ReasonBasicCheckFailed:    train.ReasonBasicCheckFailed,
		core.ReasonCheckFailedInChange: train.ReasonCheckFailedRelated,
		core.ReasonCheckFailedUnclear:  train.ReasonCheckFailedUnrelated,
		core.ReasonCheckNotRetryable:   train.ReasonCheckNotRetryable,
		core.ReasonRetriesExhausted:    train.ReasonRetryLimit,
		core.ReasonLandingRefused:      train.ReasonLandingRejected,
		core.ReasonContentOnBase:       train.ReasonContentOnBase,
		core.ReasonStepsKeepFailing:    train.ReasonLocalStepFailures,
		core.ReasonCheckRequestClosed:  train.ReasonCheckRequestClosed,
		core.ReasonTargetMissing:       train.ReasonTargetMissing,
	})
	answerKinds = newEnum("answer kind", map[core.AnswerKind]train.AnswerKind{
		core.AnswerFix:          train.AnswerFix,
		core.AnswerRetry:        train.AnswerRetry,
		core.AnswerWaive:        train.AnswerWaive,
		core.AnswerWaitForAhead: train.AnswerWaitAhead,
		core.AnswerRebuild:      train.AnswerRebuild,
		core.AnswerLandAsLanded: train.AnswerLandAsLanded,
	})
	priorities = newEnum("priority", map[core.Priority]train.Priority{
		core.PriorityRegular: train.PriorityNormal,
		core.PriorityHigh:    train.PriorityHigh,
	})
	dependencySteps = newEnum("dependency step", map[core.DependencyStep]train.Step{
		core.DependencyBoarded: train.StepBoarded,
		core.DependencyLanded:  train.StepLanded,
	})
	buildSteps = newEnum("build step", map[core.BuildStep]train.ActionKind{
		core.StepFetch:       train.ActionFetch,
		core.StepReplay:      train.ActionReplay,
		core.StepCredentials: train.ActionCheckCredentials,
		core.StepBasicCheck:  train.ActionBasicCheck,
		core.StepPush:        train.ActionPush,
	})
	yieldCauses = newEnum("yield cause", map[core.YieldCause]train.YieldCause{
		core.YieldAlight: train.YieldAlight,
		core.YieldHold:   train.YieldHold,
	})
	failureClasses = newEnum("failure class", map[core.FailureClass]train.FailureClass{
		"":                     "",
		core.FailureTestOrCode: train.FailureTestOrCode,
		core.FailureCancelled:  train.FailureCancelled,
		core.FailureTimeout:    train.FailureTimeout,
		core.FailureNotStarted: train.FailureNotStarted,
	})
	voidNexts = newEnum("void next", map[core.VoidNext]train.EntryNext{
		core.NextRequeue:     train.NextQueued,
		core.NextAwaitAnswer: train.NextAwaitingAnswer,
		core.NextEnd:         train.NextEnded,
	})
)

func reportKind(r core.ReportReason) train.ReportKind {
	switch r {
	case core.ReasonReplayConflict, core.ReasonBasicCheckFailed, core.ReasonCheckFailedInChange:
		return train.ReportNeedsAuthor
	}
	return train.ReportNeedsJudgement
}
