package mapping

import (
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
)

type pair[C, T ~string] struct {
	core     C
	contract T
}

func checkEnum[C, T ~string](t *testing.T, e enum[C, T], pairs []pair[C, T]) {
	t.Helper()
	for _, p := range pairs {
		if got, err := e.toContract(p.core); err != nil || got != p.contract {
			t.Errorf("toContract(%q) = %q, %v; want %q", p.core, got, err, p.contract)
		}
		if got, err := e.toCore(p.contract); err != nil || got != p.core {
			t.Errorf("toCore(%q) = %q, %v; want %q", p.contract, got, err, p.core)
		}
	}
	if len(e.contract) != len(pairs) || len(e.core) != len(pairs) {
		t.Errorf("table maps %d core and %d contract constants, want %d each", len(e.contract), len(e.core), len(pairs))
	}
	if _, err := e.toContract("no-such-text"); err == nil || !strings.Contains(err.Error(), `"no-such-text"`) {
		t.Errorf("toContract of an unknown text: error %v does not name it", err)
	}
	if _, err := e.toCore("no-such-text"); err == nil || !strings.Contains(err.Error(), `"no-such-text"`) {
		t.Errorf("toCore of an unknown text: error %v does not name it", err)
	}
}

// TestEnumMappingsTotal checks that every constant of each pair of core and
// contract string types maps to its counterpart both ways, that an unknown
// text is an error naming it, and that each report reason gives its kind.
func TestEnumMappingsTotal(t *testing.T) {
	t.Run("entry status", func(t *testing.T) {
		checkEnum(t, entryStates, []pair[core.EntryStatus, train.EntryState]{
			{core.EntryQueued, train.EntryQueued},
			{core.EntryBuilding, train.EntryBuilding},
			{core.EntryOnTrain, train.EntryOnTrain},
			{core.EntryAwaitingAnswer, train.EntryAwaitingAnswer},
			{core.EntryLanded, train.EntryLanded},
			{core.EntryAlighted, train.EntryAlighted},
		})
	})
	t.Run("segment status", func(t *testing.T) {
		checkEnum(t, segmentStates, []pair[core.SegmentStatus, train.SegmentState]{
			{core.SegmentAwaitingCheck, train.SegmentAwaitingCheck},
			{core.SegmentChecking, train.SegmentChecking},
			{core.SegmentPassed, train.SegmentPassed},
			{core.SegmentFailed, train.SegmentFailed},
			{core.SegmentLanded, train.SegmentLanded},
			{core.SegmentVoided, train.SegmentVoided},
		})
	})
	t.Run("void reason", func(t *testing.T) {
		checkEnum(t, voidReasons, []pair[core.VoidReason, train.VoidReason]{
			{core.VoidCascaded, train.VoidCascaded},
			{core.VoidDisplacedByUrgent, train.VoidDisplacedByUrgent},
			{core.VoidYieldedToPriority, train.VoidYieldedToPriority},
			{core.VoidExternalChange, train.VoidTargetChanged},
			{core.VoidBranchChanged, train.VoidBranchChanged},
			{core.VoidWaivedLandingRefused, train.VoidWaivedLandingRejected},
			{core.VoidDependencyUnmet, train.VoidDependencyUnmet},
			{core.VoidRebuildAsUrgent, train.VoidUrgentRebuild},
			{core.VoidAnswer, train.VoidAnswered},
			{core.VoidDeadline, train.VoidFailureDeadline},
			{core.VoidCheckRequestClosed, train.VoidCheckRequestClosed},
			{core.VoidTargetMissing, train.VoidTargetMissing},
			{core.VoidAlight, train.VoidAlighted},
		})
	})
	t.Run("report reason", func(t *testing.T) {
		checkEnum(t, reportReasons, []pair[core.ReportReason, train.ReportReason]{
			{core.ReasonReplayConflict, train.ReasonReplayConflict},
			{core.ReasonBasicCheckFailed, train.ReasonBasicCheckFailed},
			{core.ReasonCheckFailedInChange, train.ReasonCheckFailedRelated},
			{core.ReasonCheckFailedUnclear, train.ReasonCheckFailedUnrelated},
			{core.ReasonCheckNotRetryable, train.ReasonCheckNotRetryable},
			{core.ReasonRetriesExhausted, train.ReasonRetryLimit},
			{core.ReasonLandingRefused, train.ReasonLandingRejected},
			{core.ReasonContentOnBase, train.ReasonContentOnBase},
			{core.ReasonStepsKeepFailing, train.ReasonLocalStepFailures},
			{core.ReasonCheckRequestClosed, train.ReasonCheckRequestClosed},
			{core.ReasonTargetMissing, train.ReasonTargetMissing},
		})
	})
	t.Run("answer kind", func(t *testing.T) {
		checkEnum(t, answerKinds, []pair[core.AnswerKind, train.AnswerKind]{
			{core.AnswerFix, train.AnswerFix},
			{core.AnswerRetry, train.AnswerRetry},
			{core.AnswerWaive, train.AnswerWaive},
			{core.AnswerWaitForAhead, train.AnswerWaitAhead},
			{core.AnswerRebuild, train.AnswerRebuild},
			{core.AnswerLandAsLanded, train.AnswerLandAsLanded},
		})
	})
	t.Run("priority", func(t *testing.T) {
		checkEnum(t, priorities, []pair[core.Priority, train.Priority]{
			{core.PriorityRegular, train.PriorityNormal},
			{core.PriorityHigh, train.PriorityHigh},
		})
	})
	t.Run("dependency step", func(t *testing.T) {
		checkEnum(t, dependencySteps, []pair[core.DependencyStep, train.Step]{
			{core.DependencyBoarded, train.StepBoarded},
			{core.DependencyLanded, train.StepLanded},
		})
	})
	t.Run("build step", func(t *testing.T) {
		checkEnum(t, buildSteps, []pair[core.BuildStep, train.ActionKind]{
			{core.StepFetch, train.ActionFetch},
			{core.StepReplay, train.ActionReplay},
			{core.StepBasicCheck, train.ActionBasicCheck},
			{core.StepPush, train.ActionPush},
		})
	})
	t.Run("yield cause", func(t *testing.T) {
		checkEnum(t, yieldCauses, []pair[core.YieldCause, train.YieldCause]{
			{core.YieldAlight, train.YieldAlight},
			{core.YieldHold, train.YieldHold},
		})
	})
	t.Run("void next", func(t *testing.T) {
		checkEnum(t, voidNexts, []pair[core.VoidNext, train.EntryNext]{
			{core.NextRequeue, train.NextQueued},
			{core.NextAwaitAnswer, train.NextAwaitingAnswer},
			{core.NextEnd, train.NextEnded},
		})
	})
	t.Run("report kind", func(t *testing.T) {
		for reason, want := range map[core.ReportReason]train.ReportKind{
			core.ReasonReplayConflict:      train.ReportNeedsAuthor,
			core.ReasonBasicCheckFailed:    train.ReportNeedsAuthor,
			core.ReasonCheckFailedInChange: train.ReportNeedsAuthor,
			core.ReasonCheckFailedUnclear:  train.ReportNeedsJudgement,
			core.ReasonCheckNotRetryable:   train.ReportNeedsJudgement,
			core.ReasonRetriesExhausted:    train.ReportNeedsJudgement,
			core.ReasonLandingRefused:      train.ReportNeedsJudgement,
			core.ReasonContentOnBase:       train.ReportNeedsJudgement,
			core.ReasonStepsKeepFailing:    train.ReportNeedsJudgement,
			core.ReasonCheckRequestClosed:  train.ReportNeedsJudgement,
			core.ReasonTargetMissing:       train.ReportNeedsJudgement,
		} {
			if got := reportKind(reason); got != want {
				t.Errorf("reportKind(%q) = %q, want %q", reason, got, want)
			}
		}
	})
}
