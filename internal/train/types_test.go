package train

import "testing"

func TestEnumsMatchDesign(t *testing.T) {
	check := func(name string, got []string, want ...string) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: %d values, want %d", name, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("%s[%d] = %q, want %q", name, i, got[i], want[i])
			}
		}
	}
	check("Priority", []string{string(PriorityHigh), string(PriorityNormal)}, "high", "normal")
	check("Step", []string{string(StepBoarded), string(StepLanded)}, "boarded", "landed")
	check("EntryState", []string{
		string(EntryQueued), string(EntryBuilding), string(EntryOnTrain),
		string(EntryAwaitingAnswer), string(EntryLanded), string(EntryAlighted),
	}, "queued", "building", "on-train", "awaiting-answer", "landed", "alighted")
	check("SegmentState", []string{
		string(SegmentAwaitingCheck), string(SegmentChecking), string(SegmentPassed),
		string(SegmentFailed), string(SegmentLanded), string(SegmentVoided),
	}, "awaiting-check", "checking", "passed", "failed", "landed", "voided")
	check("Outcome", []string{
		string(OutcomeApplied), string(OutcomeUnchanged), string(OutcomeLanded),
		string(OutcomeAlighted), string(OutcomeAsRebuild),
	}, "applied", "unchanged", "landed", "alighted", "as-rebuild")
	check("ReportKind", []string{string(ReportNeedsAuthor), string(ReportNeedsJudgement)},
		"needs-author", "needs-judgement")
	check("ReportReason", []string{
		string(ReasonReplayConflict), string(ReasonBasicCheckFailed), string(ReasonCheckFailedRelated),
		string(ReasonCheckFailedUnrelated), string(ReasonCheckNotRetryable), string(ReasonRetryLimit),
		string(ReasonLandingRejected), string(ReasonContentOnBase), string(ReasonLocalStepFailures),
		string(ReasonCheckRequestClosed), string(ReasonTargetMissing),
	}, "replay-conflict", "basic-check-failed", "check-failed-related",
		"check-failed-unrelated", "check-not-retryable", "retry-limit",
		"landing-rejected", "content-on-base", "local-step-failures",
		"check-request-closed", "target-missing")
	check("VoidReason", []string{
		string(VoidCascaded), string(VoidDisplacedByUrgent), string(VoidYieldedToPriority),
		string(VoidTargetChanged), string(VoidBranchChanged), string(VoidWaivedLandingRejected),
		string(VoidDependencyUnmet), string(VoidUrgentRebuild), string(VoidAnswered),
		string(VoidFailureDeadline), string(VoidCheckRequestClosed), string(VoidTargetMissing),
		string(VoidAlighted),
	}, "cascaded", "displaced-by-urgent", "yielded-to-priority", "target-changed",
		"branch-changed", "waived-landing-rejected", "dependency-unmet", "urgent-rebuild",
		"answered", "failure-deadline", "check-request-closed", "target-missing", "alighted")
	check("FailureClass", []string{
		string(FailureTestOrCode), string(FailureCancelled), string(FailureTimeout), string(FailureNotStarted),
	}, "test-or-code", "cancelled", "timeout", "not-started")
	check("AnswerKind", []string{
		string(AnswerFix), string(AnswerRetry), string(AnswerWaive),
		string(AnswerWaitAhead), string(AnswerRebuild), string(AnswerLandAsLanded),
	}, "fix", "retry", "waive", "wait-ahead", "rebuild", "land-as-landed")
}
